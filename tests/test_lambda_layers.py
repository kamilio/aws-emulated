import base64
import hashlib
import io
import json
import os
import zipfile

import pytest
import requests
from botocore.exceptions import ClientError
from test_lambda_runtime import create, deployment, invoke
from test_sns import client

RUNTIME = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires official Lambda runtimes and Docker')


def archive(files):
    output = io.BytesIO()
    with zipfile.ZipFile(output, 'w', zipfile.ZIP_DEFLATED) as package:
        for path, contents in files.items():
            info = zipfile.ZipInfo(path)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = (0o100755 if path.startswith('bin/') else 0o100644) << 16
            package.writestr(info, contents)
    return output.getvalue()


def publish(api, name='dependencies', files=None, **kwargs):
    return api.publish_layer_version(LayerName=name, Content={'ZipFile':archive(files or {'python/shared.py':'VALUE = "first"\n'})}, **kwargs)


def error(code, operation, **kwargs):
    with pytest.raises(ClientError) as caught: operation(**kwargs)
    assert caught.value.response['Error']['Code'] == code, caught.value


def test_layer_versions_download_filters_scope_permissions_and_restart(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint,'lambda')
    first = publish(api, CompatibleRuntimes=['python3.11'], CompatibleArchitectures=['x86_64'], LicenseInfo='MIT')
    second = publish(api, CompatibleRuntimes=['nodejs18.x'], CompatibleArchitectures=['arm64'], Description='second')
    assert first['Version'] == 1 and second['Version'] == 2
    payload = requests.get(first['Content']['Location'],timeout=5).content
    assert len(payload) == first['Content']['CodeSize']
    assert base64.b64encode(hashlib.sha256(payload).digest()).decode() == first['Content']['CodeSha256']
    assert api.get_layer_version_by_arn(Arn=first['LayerVersionArn'])['Content']['CodeSha256'] == first['Content']['CodeSha256']
    listed = api.list_layers(CompatibleRuntime='python3.11')['Layers']
    assert listed[0]['LatestMatchingVersion']['Version'] == 1
    assert listed[0]['LayerName'] == 'dependencies'
    assert api.list_layers(CompatibleArchitecture='arm64')['Layers'][0]['LatestMatchingVersion']['Version'] == 2
    pages = api.get_paginator('list_layer_versions').paginate(LayerName=first['LayerArn'], PaginationConfig={'PageSize':1})
    assert [v['Version'] for p in pages for v in p['LayerVersions']] == [2,1]
    publish(api, 'another')
    pages = api.get_paginator('list_layers').paginate(PaginationConfig={'PageSize':1})
    assert [v['LayerName'] for p in pages for v in p['Layers']] == ['another','dependencies']
    foreign = client(endpoint,'lambda',account='111111111111')
    assert foreign.list_layers()['Layers'] == []
    assert client(endpoint,'lambda',region='eu-west-1').list_layers()['Layers'] == []
    error('AccessDeniedException',foreign.get_layer_version_by_arn,Arn=first['LayerVersionArn'])
    permission = api.add_layer_version_permission(LayerName='dependencies',VersionNumber=1,StatementId='consumer',Action='lambda:GetLayerVersion',Principal='111111111111')
    assert permission['RevisionId']
    assert json.loads(permission['Statement'])['Resource'] == first['LayerVersionArn']
    doc = api.get_layer_version_policy(LayerName='dependencies',VersionNumber=1)
    assert doc['RevisionId'] == permission['RevisionId']
    error('PreconditionFailedException',api.remove_layer_version_permission,LayerName='dependencies',VersionNumber=1,StatementId='consumer',RevisionId='old')
    shared = foreign.get_layer_version_by_arn(Arn=first['LayerVersionArn'])
    assert requests.get(shared['Content']['Location'], timeout=5).content == payload
    process.kill(); process.wait(timeout=10); emulator()
    assert foreign.get_layer_version_by_arn(Arn=first['LayerVersionArn'])['Version'] == 1
    api.remove_layer_version_permission(LayerName='dependencies',VersionNumber=1,StatementId='consumer',RevisionId=doc['RevisionId'])
    error('AccessDeniedException',foreign.get_layer_version_by_arn,Arn=first['LayerVersionArn'])
    api.add_layer_version_permission(LayerName='dependencies',VersionNumber=1,StatementId='organization',Action='lambda:GetLayerVersion',Principal='*',OrganizationId='o-1234567890')
    error('AccessDeniedException',foreign.get_layer_version_by_arn,Arn=first['LayerVersionArn'])
    public = api.add_layer_version_permission(LayerName='dependencies',VersionNumber=1,StatementId='public',Action='lambda:GetLayerVersion',Principal='*')
    error('ResourceConflictException',api.add_layer_version_permission,LayerName='dependencies',VersionNumber=1,StatementId='public',Action='lambda:GetLayerVersion',Principal='*')
    error('InvalidParameterValueException',api.add_layer_version_permission,LayerName='dependencies',VersionNumber=1,StatementId='invalid',Action='lambda:InvokeFunction',Principal='*')
    assert api.get_layer_version_policy(LayerName='dependencies',VersionNumber=1)['RevisionId'] == public['RevisionId']
    assert foreign.get_layer_version_by_arn(Arn=first['LayerVersionArn'])['Version'] == 1
    api.delete_layer_version(LayerName='dependencies',VersionNumber=2)
    error('ResourceNotFoundException',api.get_layer_version,LayerName='dependencies',VersionNumber=2)
    assert requests.get(second['Content']['Location'],timeout=5).status_code == 404
    assert api.list_layers()['Layers'][1]['LatestMatchingVersion']['Version'] == 1
    api.delete_layer_version(LayerName='dependencies',VersionNumber=1)
    assert publish(api)['Version'] == 3


def test_layer_s3_versions_validation_and_function_config_atomicity(emulator):
    _, endpoint, _ = emulator(); api, s3 = client(endpoint,'lambda'), client(endpoint,'s3')
    s3.create_bucket(Bucket='layer-code'); s3.put_bucket_versioning(Bucket='layer-code',VersioningConfiguration={'Status':'Enabled'})
    code = archive({'python/shared.py':'VALUE = "from s3"'})
    version = s3.put_object(Bucket='layer-code',Key='layer.zip',Body=code)['VersionId']
    s3.put_object(Bucket='layer-code',Key='layer.zip',Body=b'not a ZIP')
    layer = api.publish_layer_version(LayerName='dependencies',Content={'S3Bucket':'layer-code','S3Key':'layer.zip','S3ObjectVersion':version})
    assert requests.get(layer['Content']['Location'],timeout=5).content == code
    error('InvalidParameterValueException',api.publish_layer_version,LayerName='dependencies',Content={'S3Bucket':'layer-code','S3Key':'layer.zip'})
    for content in [b'not a ZIP', archive({'../outside':'bad'}), archive({'/absolute':'bad'})]:
        error('InvalidParameterValueException',api.publish_layer_version,LayerName='invalid',Content={'ZipFile':content})
    for options in [dict(CompatibleRuntimes=['unknown-runtime']),dict(CompatibleArchitectures=['unknown']),dict(CompatibleRuntimes=['python3.11','python3.11'])]:
        error('InvalidParameterValueException',api.publish_layer_version,LayerName='invalid',Content={'ZipFile':code},**options)
    original = create(api,'layer-function',Layers=[layer['LayerVersionArn']])
    for layers in [[layer['LayerVersionArn']]*6, [layer['LayerVersionArn']]*2, [layer['LayerArn']], [layer['LayerVersionArn'].rsplit(':',1)[0]+':999']]:
        with pytest.raises(ClientError): api.update_function_configuration(FunctionName='layer-function',Layers=layers)
        assert api.get_function_configuration(FunctionName='layer-function')['RevisionId'] == original['RevisionId']
    api.delete_layer_version(LayerName='dependencies',VersionNumber=1)
    error('ResourceNotFoundException',api.update_function_configuration,FunctionName='layer-function',Layers=[layer['LayerVersionArn']])
    updated = api.update_function_configuration(FunctionName='layer-function',Description='attached artifact retained')
    assert updated['Layers'][0]['Arn'] == layer['LayerVersionArn']
    assert api.update_function_configuration(FunctionName='layer-function',Layers=[])['Layers'] == []


@RUNTIME
def test_python_layers_order_versions_deleted_artifacts_and_cold_restart(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint,'lambda')
    first = publish(api,files={'python/shared.py':'VALUE = "first"','bin/layer-command':'#!/bin/sh\necho executable-layer\n'})
    overlay = publish(api,'overlay',{'python/shared.py':'VALUE = "overlay"'})
    source = 'import shared, subprocess\ndef handler(event,context):\n return {"value":shared.VALUE,"file":shared.__file__,"command":subprocess.check_output(["/opt/bin/layer-command"],text=True).strip()}\n'
    created = create(api,'layer-function',source,Layers=[first['LayerVersionArn'],overlay['LayerVersionArn']],Publish=True)
    assert created['Layers'] == [{'Arn':first['LayerVersionArn'],'CodeSize':first['Content']['CodeSize']},{'Arn':overlay['LayerVersionArn'],'CodeSize':overlay['Content']['CodeSize']}]
    response, value = invoke(api,'layer-function')
    assert 'FunctionError' not in response, value
    assert value == {'value':'overlay','file':'/opt/python/shared.py','command':'executable-layer'}
    second = publish(api,files={'python/shared.py':'VALUE = "second"','bin/layer-command':'#!/bin/sh\necho new-layer\n'})
    api.update_function_configuration(FunctionName='layer-function',Layers=[second['LayerVersionArn']])
    assert invoke(api,'layer-function')[1]['value'] == 'second'
    assert invoke(api,'layer-function',Qualifier='1')[1]['value'] == 'overlay'
    api.delete_layer_version(LayerName='dependencies',VersionNumber=1)
    api.delete_layer_version(LayerName='overlay',VersionNumber=1)
    process.kill(); process.wait(timeout=10); emulator()
    assert invoke(api,'layer-function',Qualifier='1')[1]['value'] == 'overlay'
    assert invoke(api,'layer-function')[1]['value'] == 'second'
    api.update_function_configuration(FunctionName='layer-function',Layers=[])
    response, failure = invoke(api,'layer-function')
    assert response['FunctionError'] == 'Unhandled' and failure['errorType'] == 'Runtime.ImportModuleError'
    # Old published function still has the original attachment after the current one is removed.
    assert invoke(api,'layer-function',Qualifier='1')[1]['value'] == 'overlay'


@RUNTIME
def test_node_layer_and_shared_artifact_survive_permission_removal(emulator):
    process, endpoint, _ = emulator(); owner = client(endpoint,'lambda')
    layer = publish(owner,files={'nodejs/node_modules/shared/index.js':'exports.value = "node-layer";'},CompatibleRuntimes=['nodejs18.x'])
    owner.add_layer_version_permission(LayerName='dependencies',VersionNumber=1,StatementId='consumer',Action='lambda:GetLayerVersion',Principal='111111111111')
    consumer = client(endpoint,'lambda',account='111111111111')
    source = 'exports.handler = async () => ({value:require("shared").value, path:require.resolve("shared")});'
    consumer.create_function(FunctionName='node-layer',Runtime='nodejs18.x',Handler='app.handler',Role='arn:aws:iam::111111111111:role/local',MemorySize=256,Timeout=3,Code={'ZipFile':deployment(source,'app.js')},Layers=[layer['LayerVersionArn']])
    response,value = invoke(consumer,'node-layer')
    assert 'FunctionError' not in response, value
    assert value == {'value':'node-layer','path':'/opt/nodejs/node_modules/shared/index.js'}
    owner.remove_layer_version_permission(LayerName='dependencies',VersionNumber=1,StatementId='consumer')
    owner.delete_layer_version(LayerName='dependencies',VersionNumber=1)
    process.kill(); process.wait(timeout=10); emulator()
    assert invoke(consumer,'node-layer')[1]['value'] == 'node-layer'


def test_layer_aggregate_size_limit_keeps_previous_configuration(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint,'lambda')
    # Each compressed ZIP is small and valid; together their expanded size exceeds AWS's limit.
    first = publish(api,'large-one',{'python/large.dat':b'0'*(126*1024*1024)})
    second = publish(api,'large-two',{'python/another.dat':b'1'*(126*1024*1024)})
    original = create(api,'size-limited',Layers=[first['LayerVersionArn']])
    error('InvalidParameterValueException',api.update_function_configuration,FunctionName='size-limited',Layers=[first['LayerVersionArn'],second['LayerVersionArn']])
    assert api.get_function_configuration(FunctionName='size-limited')['RevisionId'] == original['RevisionId']
    error('InvalidParameterValueException',api.update_function_code,FunctionName='size-limited',ZipFile=archive({'large.dat':b'2'*(126*1024*1024)}))
    assert api.get_function_configuration(FunctionName='size-limited')['RevisionId'] == original['RevisionId']


@pytest.mark.skipif(not os.environ.get('AWS_MOCK_TEST_LAMBDA_ONLY_BINARY'), reason='Requires Lambda-only build')
def test_layer_with_standalone_lambda_has_no_s3_or_logs_dependency(emulator):
    _, endpoint, _ = emulator(executable=os.environ['AWS_MOCK_TEST_LAMBDA_ONLY_BINARY'])
    api = client(endpoint,'lambda'); layer = publish(api)
    create(api,'standalone-layer','import shared\ndef handler(event,context):\n return shared.VALUE\n',Layers=[layer['LayerVersionArn']])
    if os.environ.get('AWS_MOCK_TEST_LAMBDA') == '1':
        assert invoke(api,'standalone-layer')[1] == 'first'
    assert api.get_function_configuration(FunctionName='standalone-layer')['Layers'][0]['Arn'] == layer['LayerVersionArn']
    error('NotImplemented',api.publish_layer_version,LayerName='s3-source',Content={'S3Bucket':'bucket','S3Key':'layer.zip'})
