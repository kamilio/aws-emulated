"""CloudFront key-value-store control/data APIs, independent owners and atomic versions."""
import concurrent.futures
import json
import os
import sqlite3
from urllib.parse import quote

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError

from test_cloudfront import client as cloudfront
from test_discovered_logs import services
from test_logs_cli import cli
from test_service_discovery import publish


def client(endpoint, account='test', region='us-east-1'):
    # Endpoint rules unconditionally add '<account>.' even with host injection disabled.
    endpoint = endpoint.replace('127.0.0.1', 'localhost.floci.io')
    return boto3.client('cloudfront-keyvaluestore', endpoint_url=endpoint, region_name=region,
                       aws_access_key_id=account, aws_secret_access_key='test',
                       config=Config(signature_version='v4', retries={'max_attempts': 0}))


def describe(kvs, arn):
    result = kvs.describe_key_value_store(KvsARN=arn)
    result.pop('ResponseMetadata')
    return result


def failure(code, call, **arguments):
    with pytest.raises(ClientError) as caught: call(**arguments)
    assert caught.value.response['Error']['Code'] == code, caught.value.response
    return caught.value.response


@pytest.fixture(params=['combined', 'independent'])
def catalogs(request, emulator, services):
    if request.param == 'combined':
        binary = os.environ.get('AWS_MOCK_KVS_FULL_BINARY')
        if not binary: pytest.skip('Set AWS_MOCK_KVS_FULL_BINARY')
        process, endpoint, database = emulator(executable=binary)
        def restart():
            process.kill(); process.wait(timeout=10); emulator(executable=binary)
        return cloudfront(endpoint), client(endpoint), database, database, restart
    owner, destination, database = services('cloudfront-keyvaluestore')
    process, endpoint, front_db = services('cloudfront')
    def restart():
        process.kill(); process.wait(timeout=10); owner.kill(); owner.wait(timeout=10)
        services('cloudfront-keyvaluestore'); services('cloudfront')
    return cloudfront(endpoint), client(destination), database, front_db, restart


def create(cf, kvs, name='application'):
    created = cf.create_key_value_store(Name=name, Comment='local 🦀', Tags={'Items': [{'Key': 'Environment', 'Value': 'local'}]})
    arn = created['KeyValueStore']['ARN']
    return arn, created['ETag'], describe(kvs, arn)['ETag']


def test_control_data_versions_tags_restart_and_delete(catalogs):
    cf, kvs, database, front_db, restart = catalogs
    arn, control, data = create(cf, kvs)
    initial = describe(kvs, arn)
    assert initial['Status'] == 'READY' and initial['ItemCount'] == initial['TotalSizeInBytes'] == 0
    assert control != data and initial['Created'] == initial['LastModified']
    failure('ValidationException', kvs.put_key, KvsARN=arn, Key='app', Value='one', IfMatch=control)
    result = kvs.put_key(KvsARN=arn, Key='path/with space+?%🦀', Value='hello\x00🦀', IfMatch=data)
    assert result['TotalSizeInBytes'] == len('path/with space+?%🦀hello\x00🦀'.encode())
    data = result['ETag']; assert result['ItemCount'] == 1
    assert kvs.get_key(KvsARN=arn, Key='path/with space+?%🦀')['Value'] == 'hello\x00🦀'
    assert cf.describe_key_value_store(Name='application')['ETag'] == control
    changed = cf.update_key_value_store(Name='application', Comment='changed', IfMatch=control)
    assert changed['ETag'] != control and describe(kvs, arn)['ETag'] == data
    failure('PreconditionFailed', cf.delete_key_value_store, Name='application', IfMatch=control)
    control = changed['ETag']
    failure('InvalidIfMatchVersion', cf.update_key_value_store, Name='application', Comment='bad', IfMatch='stale')
    failure('ValidationException', kvs.delete_key, KvsARN=arn, Key='path/with space+?%🦀', IfMatch=control)
    cf.tag_resource(Resource=arn, Tags={'Items': [{'Key': 'Version', 'Value': 'two'}]})
    cf.untag_resource(Resource=arn, TagKeys={'Items': ['Environment']})
    assert cf.list_tags_for_resource(Resource=arn)['Tags']['Items'] == [{'Key': 'Version', 'Value': 'two'}]
    assert cf.describe_key_value_store(Name='application')['ETag'] == control
    assert describe(kvs, arn)['ETag'] == data
    batch = kvs.update_keys(KvsARN=arn, IfMatch=data, Puts=[{'Key': 'x', 'Value': 'x' * 1025}, {'Key': 'x', 'Value': 'two'}, {'Key': 'gone', 'Value': ''}], Deletes=[{'Key': 'gone'}, {'Key': 'absent'}])
    assert batch['ItemCount'] == 2 and kvs.get_key(KvsARN=arn, Key='x')['Value'] == 'two'
    before = describe(kvs, arn)
    restart()
    assert describe(kvs, arn) == before
    assert cf.describe_key_value_store(Name='application')['ETag'] == control
    assert client(kvs.meta.endpoint_url, region='eu-west-1').get_key(KvsARN=arn, Key='x')['Value'] == 'two'
    data = kvs.delete_key(KvsARN=arn, Key='x', IfMatch=batch['ETag'])['ETag']
    failure('ResourceNotFoundException', kvs.get_key, KvsARN=arn, Key='x')
    failure('ResourceNotFoundException', kvs.delete_key, KvsARN=arn, Key='x', IfMatch=data)
    assert describe(kvs, arn)['ETag'] == data
    if database != front_db:
        with sqlite3.connect(front_db) as db:
            assert not db.execute("SELECT name FROM sqlite_master WHERE name='cloudfront_kvs_stores'").fetchall()
            assert 'hello' not in '\n'.join(db.iterdump())
    cf.delete_key_value_store(Name='application', IfMatch=control)
    failure('ResourceNotFoundException', kvs.describe_key_value_store, KvsARN=arn)
    failure('EntityNotFound', cf.describe_key_value_store, Name='application')
    assert cf.list_key_value_stores()['KeyValueStoreList']['Quantity'] == 0


def test_scope_pagination_and_failed_batches(catalogs):
    cf, kvs, _, _, _ = catalogs
    stores = [create(cf, kvs, name='app-' + str(i))[0] for i in range(4)]
    pages = list(cf.get_paginator('list_key_value_stores').paginate(PaginationConfig={'PageSize': '2'}))
    assert [x['Name'] for p in pages for x in p['KeyValueStoreList']['Items']] == ['app-0', 'app-1', 'app-2', 'app-3']
    assert cf.list_key_value_stores(Status='PROVISIONING')['KeyValueStoreList']['Quantity'] == 0
    for max_items in ['0', '-1', '1001', '2147483647']:
        assert cf.list_key_value_stores(MaxItems=max_items)['KeyValueStoreList']['Quantity'] == 4

    arn = stores[0]; etag = describe(kvs, arn)['ETag']
    keys = ['a', 'b', 'c', 'd', 'e', 'f', 'x/y', '🦀', '\ue000']
    etag = kvs.update_keys(KvsARN=arn, IfMatch=etag, Puts=[{'Key': k, 'Value': k} for k in keys])['ETag']
    rows = [r for p in kvs.get_paginator('list_keys').paginate(KvsARN=arn, PaginationConfig={'PageSize': 2}) for r in p['Items']]
    assert [r['Key'] for r in rows] == sorted(keys, key=lambda k: k.encode('utf-16-be'))
    page = kvs.list_keys(KvsARN=arn, MaxResults=1)
    assert kvs.list_keys(KvsARN=arn, MaxResults=1, NextToken='')['Items'] == page['Items']
    failure('ValidationException', kvs.list_keys, KvsARN=stores[1], NextToken=page['NextToken'])
    etag = kvs.delete_key(KvsARN=arn, Key='a', IfMatch=etag)['ETag']
    assert kvs.list_keys(KvsARN=arn, NextToken=page['NextToken'], MaxResults=1)['Items'][0]['Key'] == 'b'
    failure('ResourceNotFoundException', client(kvs.meta.endpoint_url, account='111122223333').get_key, KvsARN=arn, Key='b')
    failure('EntityNotFound', cloudfront(cf.meta.endpoint_url, key='111122223333').describe_key_value_store, Name='app-0')
    before = describe(kvs, arn)
    for puts in [[{'Key': 'b', 'Value': 'overwritten'}, {'Key': '🦀' * 129, 'Value': 'too long'}], [{'Key': 'oversized', 'Value': '🦀' * 257}], [{'Key': str(i), 'Value': ''} for i in range(51)]]:
        failure('ValidationException', kvs.update_keys, KvsARN=arn, IfMatch=etag, Puts=puts)
        assert describe(kvs, arn) == before
        assert kvs.get_key(KvsARN=arn, Key='b')['Value'] == 'b'
    etag = kvs.put_key(KvsARN=arn, IfMatch=etag, Key='🦀' * 128, Value='🦀' * 256)['ETag']
    etag = kvs.update_keys(KvsARN=arn, IfMatch=etag)['ETag']
    assert etag != before['ETag']


def test_concurrent_writes_and_database_failure_are_atomic(catalogs):
    cf, kvs, database, _, _ = catalogs
    arn, control, etag = create(cf, kvs)
    def write(value):
        try: return kvs.put_key(KvsARN=arn, Key='race', Value=value, IfMatch=etag)['ETag']
        except ClientError as e:
            assert e.response['Error']['Code'] == 'ValidationException'; return None
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool: results = list(pool.map(write, ['one', 'two']))
    assert len([r for r in results if r]) == 1
    before = describe(kvs, arn); value = kvs.get_key(KvsARN=arn, Key='race')['Value']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_kvs BEFORE UPDATE ON cloudfront_kvs_stores BEGIN SELECT RAISE(ABORT,'injected'); END")
    try:
        failure('InternalServerException', kvs.update_keys, KvsARN=arn, IfMatch=before['ETag'], Puts=[{'Key': 'new', 'Value': 'lost'}], Deletes=[{'Key': 'race'}])
        failure('InternalError', cf.update_key_value_store, Name='application', IfMatch=control, Comment='lost')
        assert describe(kvs, arn) == before
        assert kvs.get_key(KvsARN=arn, Key='race')['Value'] == value
        assert cf.describe_key_value_store(Name='application')['ETag'] == control
    finally:
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_kvs')


def test_cli_sigv4a_and_wire_validation(catalogs):
    cf, kvs, _, _, _ = catalogs
    arn, _, etag = create(cf, kvs)
    # AWS CLI uses its ordinary SigV4a signer; no signature override is necessary.
    cli(kvs.meta.endpoint_url, 'cloudfront-keyvaluestore', 'put-key', '--kvs-arn', arn, '--key', 'cli/path', '--value', 'AWS CLI', '--if-match', etag)
    assert json.loads(cli(kvs.meta.endpoint_url, 'cloudfront-keyvaluestore', 'get-key', '--kvs-arn', arn, '--key', 'cli/path'))['Value'] == 'AWS CLI'
    current = describe(kvs, arn)
    path = kvs.meta.endpoint_url + '/key-value-stores/' + quote(arn, safe='') + '/keys/path'
    for body in ['[]', '{', '{"Value":null}', '{"Value":2}', json.dumps({'Value': 'value', 'IfMatch': current['ETag']})]:
        response = requests.put(path, data=body, timeout=5)
        assert response.status_code == 400, response.text
    response = requests.put(path, headers={'If-Match': current['ETag'], 'X-Amz-Target': 'unrelated'}, json={'Value': 'actual', 'KvsARN': 'wrong', 'Key': 'wrong', 'IfMatch': 'wrong'}, timeout=5)
    assert response.status_code == 200 and 'ETag' in response.headers
    assert kvs.get_key(KvsARN=arn, Key='path')['Value'] == 'actual'
    for args in ['MaxResults=0', 'MaxResults=51', 'MaxResults=abc', 'NextToken=bad']:
        response = requests.get(path.rsplit('/', 1)[0] + '?' + args, timeout=5)
        assert response.status_code == 400
    failure('InvalidArgument', cf.create_key_value_store, Name='imported', ImportSource={'SourceType': 'S3', 'SourceARN': 'arn:aws:s3:::local/import.json'})
    # Read/delete operations do not consume a JSON body; optional null lists are absent.
    response = requests.get(path, data='not JSON', timeout=5)
    assert response.status_code == 200 and response.json()['Value'] == 'actual'
    for body in ['{"Puts":null,"Deletes":null}', ' \t\r\n']:
        current = describe(kvs, arn)
        response = requests.post(path.rsplit('/', 1)[0], data=body, headers={'If-Match': current['ETag']}, timeout=5)
        assert response.status_code == 200 and response.headers['ETag'] != current['ETag'], response.text
    current = describe(kvs, arn)
    response = requests.post(path.rsplit('/', 1)[0], data=' ' * (3 * 1024 * 1024 + 1), headers={'If-Match': current['ETag']}, timeout=5)
    assert response.status_code == 400 and response.json()['__type'] == 'ValidationException'
    assert describe(kvs, arn) == current
    response = requests.delete(path, data='not JSON', headers={'If-Match': current['ETag']}, timeout=5)
    assert response.status_code == 200, response.text
    failure('ResourceNotFoundException', kvs.get_key, KvsARN=arn, Key='path')



def test_independent_catalog_outages_and_replacement(services, tmp_path):
    owner, endpoint, database = services('cloudfront-keyvaluestore')
    front, front_endpoint, front_db = services('cloudfront'); cf = cloudfront(front_endpoint); kvs = client(endpoint)
    arn, control, etag = create(cf, kvs)
    kvs.put_key(KvsARN=arn, Key='stable', Value='persistent', IfMatch=etag)
    owner.kill(); owner.wait(timeout=10)
    with pytest.raises(ClientError): cf.update_key_value_store(Name='application', Comment='outage', IfMatch=control)
    assert cf.meta.endpoint_url == front_endpoint
    services('cloudfront-keyvaluestore')
    assert cf.describe_key_value_store(Name='application')['KeyValueStore']['Comment'] == 'local 🦀'
    front.kill(); front.wait(timeout=10)
    assert kvs.get_key(KvsARN=arn, Key='stable')['Value'] == 'persistent'
    services('cloudfront')
    # Discovery must not redirect the saved catalog to another database with same-named stores.
    binary = os.environ['AWS_MOCK_CLOUDFRONT_KEYVALUESTORE_BINARY']
    import subprocess
    replacement = tmp_path / 'replacement'; replacement.mkdir()
    with (replacement / 'server.log').open('w') as log:
        process = subprocess.Popen([binary, '--bind', '127.0.0.1:0', '--data', str(replacement / 'state.sqlite'), '--endpoint-file', str(replacement / 'endpoint.json')], stdout=log, stderr=log)
    try:
        from test_discovered_logs import until
        published = until(lambda: json.loads((replacement / 'endpoint.json').read_text()) if (replacement / 'endpoint.json').exists() else None)
        publish(tmp_path, {**services.endpoints, 'cloudfront-keyvaluestore': published['services']['cloudfront-keyvaluestore']})
        failure('ServiceUnavailable', cf.create_key_value_store, Name='wrong-owner')
        with sqlite3.connect(replacement / 'state.sqlite') as db: assert db.execute('SELECT count(*) FROM cloudfront_kvs_stores').fetchone()[0] == 0
        publish(tmp_path, services.endpoints)
        assert kvs.get_key(KvsARN=arn, Key='stable')['Value'] == 'persistent'
        assert cf.describe_key_value_store(Name='application')['ETag'] == control
    finally: process.terminate(); process.wait(timeout=10)


def test_s3_signed_and_presigned_paths_keep_their_owner(emulator):
    binary = os.environ.get('AWS_MOCK_KVS_FULL_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_KVS_FULL_BINARY with S3 enabled')
    _, endpoint, _ = emulator(executable=binary)
    cf = cloudfront(endpoint); kvs = client(endpoint)
    arn, _, etag = create(cf, kvs)
    kvs.put_key(KvsARN=arn, Key='same', Value='key-value-store', IfMatch=etag)
    for signature in ['s3v4', 's3']:
        s3 = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1',
                          aws_access_key_id='test', aws_secret_access_key='test',
                          config=Config(signature_version=signature, s3={'addressing_style': 'path'}, retries={'max_attempts': 0}))
        s3.create_bucket(Bucket='key-value-stores')
        key = arn + '/keys/same'
        s3.put_object(Bucket='key-value-stores', Key=key, Body=b's3 object')
        assert s3.get_object(Bucket='key-value-stores', Key=key)['Body'].read() == b's3 object'
        url = s3.generate_presigned_url('get_object', Params={'Bucket': 'key-value-stores', 'Key': key})
        response = requests.get(url, timeout=5)
        assert response.status_code == 200 and response.content == b's3 object', response.text
    assert kvs.get_key(KvsARN=arn, Key='same')['Value'] == 'key-value-store'


def test_shape_validation_precedes_resource_lookup(catalogs):
    cf, kvs, _, _, _ = catalogs
    arn, _, _ = create(cf, kvs)
    missing = arn.rsplit('/', 1)[0] + '/00000000-0000-0000-0000-000000000000'
    path = kvs.meta.endpoint_url + '/key-value-stores/' + quote(missing, safe='') + '/keys'
    for suffix, body, headers in [('/key', {'Value': None}, {'If-Match': 'version'}),
                                 ('/key', {'Value': 'valid'}, {}),
                                 ('', {'Puts': [{'Key': 'valid'}]}, {'If-Match': 'version'}),
                                 ('', {'Deletes': [{'Key': ''}]}, {'If-Match': 'version'}),
                                 ('', {'Puts': [{'Key': str(i), 'Value': ''} for i in range(51)]}, {'If-Match': 'version'})]:
        response = requests.request('PUT' if suffix else 'POST', path + suffix, json=body, headers=headers, timeout=5)
        assert response.status_code == 400 and response.json()['__type'] == 'ValidationException', response.text
    response = requests.get(path + '?MaxResults=51', timeout=5)
    assert response.status_code == 400 and response.json()['__type'] == 'ValidationException'
    response = requests.put(path + '/valid', json={'Value': 'valid'}, headers={'If-Match': 'version'}, timeout=5)
    assert response.status_code == 404


def test_store_quota_is_atomic_at_exact_byte_boundary(catalogs):
    cf, kvs, _, _, _ = catalogs
    arn, _, etag = create(cf, kvs)
    # 3413 full-size pairs plus one 512-byte pair exactly fill 5 MiB.
    for start in range(0, 3413, 50):
        result = kvs.update_keys(KvsARN=arn, IfMatch=etag,
            Puts=[{'Key': str(i).zfill(512), 'Value': 'v' * 1024} for i in range(start, min(start + 50, 3413))])
        etag = result['ETag']
    result = kvs.put_key(KvsARN=arn, IfMatch=etag, Key='last', Value='v' * 508)
    assert result['TotalSizeInBytes'] == 5 * 1024 * 1024 and result['ItemCount'] == 3414
    before = describe(kvs, arn)
    failed = failure('ServiceQuotaExceededException', kvs.update_keys, KvsARN=arn, IfMatch=before['ETag'],
                     Puts=[{'Key': 'last', 'Value': 'changed'}, {'Key': 'overflow', 'Value': 'v' * 1024}])
    assert failed['ResponseMetadata']['HTTPStatusCode'] == 402
    assert describe(kvs, arn) == before
    assert kvs.get_key(KvsARN=arn, Key='last')['Value'] == 'v' * 508
    result = kvs.update_keys(KvsARN=arn, IfMatch=before['ETag'], Puts=[{'Key': 'next', 'Value': 'v' * 508}], Deletes=[{'Key': 'last'}])
    assert result['TotalSizeInBytes'] == 5 * 1024 * 1024


@pytest.mark.parametrize('remote', [False, True])
def test_catalog_ownership_survives_module_changes(emulator, services, tmp_path, remote):
    _, owner_endpoint, remote_database = services('cloudfront-keyvaluestore')
    combined = os.environ.get('AWS_MOCK_KVS_FULL_BINARY')
    front_only = os.environ.get('AWS_MOCK_CLOUDFRONT_BINARY')
    if not combined or not front_only: pytest.skip('Set combined and standalone CloudFront binaries')
    process, endpoint, database = emulator('--service-endpoints', str(tmp_path / 'endpoints.json'), executable=front_only if remote else combined)
    cf = cloudfront(endpoint); kvs = client(owner_endpoint if remote else endpoint)
    arn, control, etag = create(cf, kvs)
    kvs.put_key(KvsARN=arn, Key='original', Value='owned', IfMatch=etag)
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=combined if remote else front_only)
    if remote:
        assert cf.describe_key_value_store(Name='application')['ETag'] == control
        cf.create_key_value_store(Name='also-remote')
        with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM cloudfront_kvs_stores').fetchone()[0] == 0
        with sqlite3.connect(remote_database) as db: assert db.execute('SELECT count(*) FROM cloudfront_kvs_stores').fetchone()[0] == 2
    else:
        failure('ServiceUnavailable', cf.describe_key_value_store, Name='application')
        failure('ServiceUnavailable', cf.create_key_value_store, Name='must-not-move')
        with sqlite3.connect(remote_database) as db: assert db.execute('SELECT count(*) FROM cloudfront_kvs_stores').fetchone()[0] == 0
        process.kill(); process.wait(timeout=10); emulator(executable=combined)
        assert cf.describe_key_value_store(Name='application')['ETag'] == control
    assert kvs.get_key(KvsARN=arn, Key='original')['Value'] == 'owned'


def test_independent_stack_restart_without_docker(tmp_path):
    import subprocess
    from test_discovered_logs import until
    front = os.environ.get('AWS_MOCK_CLOUDFRONT_BINARY'); owner = os.environ.get('AWS_MOCK_CLOUDFRONT_KEYVALUESTORE_BINARY')
    if not front or not owner: pytest.skip('Set standalone CloudFront and KeyValueStore binaries')
    command = [front, 'stack', '--data-dir', str(tmp_path / 'stack'), '--service', 'cloudfront=' + front,
               '--service', 'cloudfront-keyvaluestore=' + owner]
    previous = None
    for restart in [False, True]:
        with (tmp_path / 'stack.log').open('a') as log:
            process = subprocess.Popen(command, stdout=log, stderr=log, env={**os.environ, 'AWS_MOCK_DOCKER': '/nonexistent/docker'})
        try:
            path = tmp_path / 'stack' / 'endpoints.json'
            def ready():
                assert process.poll() is None, (tmp_path / 'stack.log').read_text()
                if path.exists():
                    value = json.loads(path.read_text())
                    if value['pid'] == process.pid: return value['services']
            endpoints = until(ready)
            assert set(endpoints) == {'cloudfront', 'cloudfront-keyvaluestore'}
            cf = cloudfront(endpoints['cloudfront']); kvs = client(endpoints['cloudfront-keyvaluestore'])
            if restart:
                assert endpoints == previous
                assert cf.describe_key_value_store(Name='application')['KeyValueStore']['ARN'] == arn
                assert kvs.get_key(KvsARN=arn, Key='launcher')['Value'] == 'persistent'
            else:
                previous = endpoints; arn, _, etag = create(cf, kvs)
                kvs.put_key(KvsARN=arn, Key='launcher', Value='persistent', IfMatch=etag)
        finally:
            process.terminate(); process.wait(timeout=20)


def test_native_lambda_discovers_keyvaluestore_sdk_endpoint(services):
    from test_lambda_native import native_create
    from test_lambda_runtime import invoke
    from test_sns import client as aws_client
    owner, owner_endpoint, _ = services('cloudfront-keyvaluestore')
    _, endpoint, _ = services('cloudfront')
    cf = cloudfront(endpoint); kvs = client(owner_endpoint)
    arn, _, etag = create(cf, kvs)
    kvs.put_key(KvsARN=arn, Key='function', Value='discovered', IfMatch=etag)
    process, endpoint, _ = services('lambda', '--docker', '/nonexistent/docker')
    api = aws_client(endpoint, 'lambda')
    source = '''import boto3,os
from botocore.config import Config
client=boto3.client('cloudfront-keyvaluestore',config=Config(signature_version='v4',retries={'max_attempts':0}))
def handler(event,context):
 return {'value':client.get_key(KvsARN=event['arn'],Key='function')['Value'], 'endpoint':client.meta.endpoint_url}
'''
    native_create(api, 'keyvaluestore-discovery', source)
    for restart in [False, True]:
        if restart:
            owner.kill(); owner.wait(timeout=10); services('cloudfront-keyvaluestore')
            process.kill(); process.wait(timeout=10); services('lambda', '--docker', '/nonexistent/docker')
        response, result = invoke(api, 'keyvaluestore-discovery', {'arn': arn})
        assert 'FunctionError' not in response, result
        assert result == {'value': 'discovered', 'endpoint': owner_endpoint.replace('127.0.0.1', 'localhost.floci.io')}
    assert 'Environment' not in api.get_function_configuration(FunctionName='keyvaluestore-discovery')


def test_catalog_limit_and_invalid_tags_do_not_leave_partial_writes(catalogs):
    cf, kvs, _, _, _ = catalogs
    failure('InvalidTagging', cf.create_key_value_store, Name='bad-tags', Tags={'Items': [{'Key': 'aws:reserved', 'Value': 'bad'}]})
    assert cf.list_key_value_stores()['KeyValueStoreList']['Quantity'] == 0
    arn, control, etag = create(cf, kvs, name='slot-000')
    for index in range(1, 200): cf.create_key_value_store(Name=f'slot-{index:03}')
    failure('EntityLimitExceeded', cf.create_key_value_store, Name='over-limit')
    failure('InvalidTagging', cf.tag_resource, Resource=arn, Tags={'Items': [{'Key': 'valid', 'Value': 'discarded'}, {'Key': 'aws:reserved', 'Value': 'bad'}]})
    assert cf.list_tags_for_resource(Resource=arn)['Tags']['Items'] == [{'Key': 'Environment', 'Value': 'local'}]
    assert cf.describe_key_value_store(Name='slot-000')['ETag'] == control
    assert describe(kvs, arn)['ETag'] == etag
    other = cloudfront(cf.meta.endpoint_url, key='111122223333')
    other.create_key_value_store(Name='another-account')
    assert other.list_key_value_stores()['KeyValueStoreList']['Quantity'] == 1
    cf.delete_key_value_store(Name='slot-000', IfMatch=control)
    cf.create_key_value_store(Name='freed-slot')
    assert cf.list_key_value_stores(MaxItems='1000')['KeyValueStoreList']['Quantity'] == 200
