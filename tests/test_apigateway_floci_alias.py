import base64
import json
import os

import boto3
import requests
from botocore.config import Config

from test_apigateway import setup, deploy
from test_apigatewayv2 import setup as setup_http
from test_apigatewayv2_runtime import backend, send
from test_sns import client


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_GATEWAY_ALIAS_BINARY'))


def test_floci_rest_alias_preserves_encoded_paths_snapshots_restart_and_endpoint_disabling(emulator, backend):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    aid, _, resource = setup(api, backend + '/rest/{proxy}')
    deploy(api, aid)
    alias = endpoint + f'/execute-api/{aid}/prod'
    native = endpoint + f'/_aws/apigateway-rest/{aid}/prod'
    for url in [alias, native]:
        status, _, body = send(url + '/a%2Fb?dup=one&dup=two', method='POST', body=b'\x00\xff')
        value = json.loads(body)
        assert status == 201 and value['path'] == '/rest/a%2Fb?dup=one&dup=two'
        assert value['method'] == 'POST' and base64.b64decode(value['body']) == b'\x00\xff'
    for query in ['AWSAccessKeyId=application&Expires=ordinary', 'X-Amz-Credential=application%2Fdate%2Fus-east-1%2Fs3%2Faws4_request']:
        assert requests.get(alias + '/item?' + query, timeout=5).status_code == 201
    assert requests.get(endpoint + f'/execute-api/{aid}/absent/item', timeout=5).status_code == 403
    api.update_integration(restApiId=aid, resourceId=resource, httpMethod='ANY',
                           patchOperations=[{'op': 'replace', 'path': '/uri', 'value': backend + '/updated/{proxy}'}])
    assert requests.get(alias + '/item', timeout=5).json()['path'] == '/rest/item'
    deploy(api, aid)
    process.kill(); process.wait(timeout=10); start(emulator)
    assert requests.get(alias + '/item', timeout=5).json()['path'] == '/updated/item'
    api.update_rest_api(restApiId=aid, patchOperations=[{'op': 'replace', 'path': '/disableExecuteApiEndpoint', 'value': 'true'}])
    deploy(api, aid)
    for url in [alias, native]:
        assert requests.get(url + '/item', timeout=5).status_code == 403


def test_floci_http_alias_uses_explicit_stages_including_default(emulator, backend):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigatewayv2')
    created, _, _ = setup_http(api, backend + '/http/{proxy}')
    aid = created['ApiId']
    deployment = api.create_deployment(ApiId=aid)['DeploymentId']
    for stage in ['$default', 'prod']:
        api.create_stage(ApiId=aid, StageName=stage, DeploymentId=deployment)
    for path in [f'/execute-api/{aid}/$default', f'/execute-api/{aid}/%24default',
                 f'/execute-api/{aid}/prod', f'/_aws/apigateway/{aid}', f'/_aws/apigateway/{aid}/prod']:
        status, _, body = send(endpoint + path + '/a%2Fb?dup=one&dup=two', method='POST', body=b'\x00\xff')
        value = json.loads(body)
        assert status == 201 and value['path'] == '/http/a/b?dup=one&dup=two'
        assert base64.b64decode(value['body']) == b'\x00\xff'
    assert requests.get(endpoint + f'/execute-api/{aid}/absent/item', timeout=5).status_code == 404
    process.kill(); process.wait(timeout=10); start(emulator)
    assert requests.get(endpoint + f'/execute-api/{aid}/$default/item', timeout=5).json()['path'] == '/http/item'
    api.update_api(ApiId=aid, DisableExecuteApiEndpoint=True)
    assert requests.get(endpoint + f'/execute-api/{aid}/prod/item', timeout=5).status_code == 403


def test_floci_alias_does_not_steal_signed_s3_object_requests(emulator, backend):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    aid, _, _ = setup(api, backend + '/rest/{proxy}')
    deploy(api, aid)
    key = f'{aid}/prod/item'
    s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket='execute-api')
    s3.put_object(Bucket='execute-api', Key=key, Body=b'S3 data')
    for version in ['s3v4', 's3']:
        signed = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1',
            aws_access_key_id='test', aws_secret_access_key='test',
            config=Config(signature_version=version, retries={'max_attempts': 0}, s3={'addressing_style': 'path'}))
        assert signed.get_object(Bucket='execute-api', Key=key)['Body'].read() == b'S3 data'
        url = signed.generate_presigned_url('get_object', Params={'Bucket': 'execute-api', 'Key': key}, ExpiresIn=60)
        result = requests.get(url, timeout=5)
        assert result.status_code == 200 and result.content == b'S3 data'
    assert requests.get(endpoint + f'/execute-api/{aid}/prod/item', timeout=5).json()['path'] == '/rest/item'
