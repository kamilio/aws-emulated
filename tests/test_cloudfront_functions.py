"""CloudFront function versions and durable associations across independent catalogs."""
import concurrent.futures
import json
import os
import sqlite3
import uuid

import pytest
import requests
from botocore.exceptions import ClientError

from test_cloudfront import client as cloudfront
from test_cloudfront_keyvaluestore import catalogs, create, failure, client as kvs_client
from test_discovered_logs import services, until


CODE = b'function handler(event) { return event.request; }\n// unicode: \xe7\x95\x8c\x00'


def config(arn=None, comment='development', runtime='cloudfront-js-2.0'):
    value = {'Comment': comment, 'Runtime': runtime}
    if arn: value['KeyValueStoreAssociations'] = {'Quantity': 1, 'Items': [{'KeyValueStoreARN': arn}]}
    return value


def function(cf, name='application', arn=None):
    return cf.create_function(Name=name, FunctionConfig=config(arn), FunctionCode=CODE,
                              Tags={'Items': [{'Key': 'environment', 'Value': 'local'}]})


def code(cf, name='application', stage='DEVELOPMENT'):
    result = cf.get_function(Name=name, Stage=stage)
    payload = result['FunctionCode']
    return payload.read() if hasattr(payload, 'read') else payload


def test_development_live_code_tags_and_restart(catalogs):
    cf, kvs, _, _, restart = catalogs
    arn, control, _ = create(cf, kvs)
    created = function(cf, arn=arn); dev = created['ETag']
    summary = created['FunctionSummary']; identity = summary['FunctionMetadata']['FunctionARN']
    assert summary['Status'] == 'UNPUBLISHED' and summary['FunctionMetadata']['Stage'] == 'DEVELOPMENT'
    assert cf.get_function(Name='application')['ContentType'] == 'application/octet-stream'
    assert code(cf) == CODE
    failure('NoSuchFunctionExists', cf.describe_function, Name='application', Stage='LIVE')
    failure('FunctionAlreadyExists', function, cf=cf, arn=arn)
    failure('CannotDeleteEntityWhileInUse', cf.delete_key_value_store, Name='application', IfMatch=control)
    failure('CannotDeleteEntityWhileInUse', cf.delete_key_value_store, Name='application', IfMatch='invalid')
    live = cf.publish_function(Name='application', IfMatch=dev)
    assert live['ResponseMetadata']['HTTPHeaders']['etag'] != dev and live['FunctionSummary']['Status'] == 'DEPLOYED'
    assert cf.describe_function(Name='application')['ETag'] == dev
    assert code(cf, stage='LIVE') == CODE
    updated = cf.update_function(Name='application', IfMatch=dev, FunctionCode=b'updated', FunctionConfig=config(comment='changed'))
    failure('InvalidIfMatchVersion', cf.publish_function, Name='application', IfMatch=dev)
    assert code(cf) == b'updated' and code(cf, stage='LIVE') == CODE
    # Removing DEVELOPMENT's association cannot release LIVE's copy.
    failure('CannotDeleteEntityWhileInUse', cf.delete_key_value_store, Name='application', IfMatch=control)
    cf.tag_resource(Resource=identity, Tags={'Items': [{'Key': 'revision', 'Value': 'two'}]})
    cf.untag_resource(Resource=identity, TagKeys={'Items': ['environment']})
    assert cf.list_tags_for_resource(Resource=identity)['Tags']['Items'] == [{'Key': 'revision', 'Value': 'two'}]
    assert cf.describe_function(Name='application')['ETag'] == updated['ETag']
    before = cf.describe_function(Name='application', Stage='LIVE')['FunctionSummary']
    restart()
    assert cf.describe_function(Name='application', Stage='LIVE')['FunctionSummary'] == before
    assert code(cf) == b'updated' and code(cf, stage='LIVE') == CODE
    cf.publish_function(Name='application', IfMatch=updated['ETag'])
    cf.delete_key_value_store(Name='application', IfMatch=control)
    assert code(cf, stage='LIVE') == b'updated'
    cf.delete_function(Name='application', IfMatch=updated['ETag'])
    failure('NoSuchFunctionExists', cf.get_function, Name='application', Stage='LIVE')
    failure('NoSuchResource', cf.list_tags_for_resource, Resource=identity)
    function(cf)
    assert cf.list_tags_for_resource(Resource=identity)['Tags']['Items'] == [{'Key': 'environment', 'Value': 'local'}]


def test_function_scope_pagination_validation_and_concurrent_updates(catalogs):
    cf, kvs, _, _, _ = catalogs
    arn, _, _ = create(cf, kvs)
    for name in ['alpha', 'beta', 'gamma']:
        value = function(cf, name=name, arn=arn)
        cf.publish_function(Name=name, IfMatch=value['ETag'])
    for stage in ['DEVELOPMENT', 'LIVE']:
        names = []; marker = ''
        while True:
            page = cf.list_functions(Stage=stage, MaxItems='2', Marker=marker)['FunctionList']
            names.extend(v['Name'] for v in page['Items'])
            marker = page.get('NextMarker')
            if not marker: break
        assert names == ['alpha', 'beta', 'gamma']
    assert cf.list_functions()['FunctionList']['Quantity'] == 6
    pairs = []; marker = ''
    while True:
        page = cf.list_functions(MaxItems='1', Marker=marker)['FunctionList']
        pairs.extend((v['Name'], v['FunctionMetadata']['Stage']) for v in page['Items'])
        marker = page.get('NextMarker')
        if not marker: break
    assert pairs == [(name, stage) for name in ['alpha', 'beta', 'gamma'] for stage in ['DEVELOPMENT', 'LIVE']]

    failure('NoSuchFunctionExists', cloudfront(cf.meta.endpoint_url, key='111122223333').describe_function, Name='alpha')
    assert cloudfront(cf.meta.endpoint_url, region='eu-west-1').describe_function(Name='alpha')['FunctionSummary']['Name'] == 'alpha'
    failure('InvalidArgument', cf.describe_function, Name='alpha', Stage='WRONG')
    failure('InvalidArgument', cf.create_function, Name='bad-runtime', FunctionConfig=config(arn, runtime='cloudfront-js-1.0'), FunctionCode=CODE)
    failure('EntityNotFound', cf.create_function, Name='missing-store', FunctionConfig=config(arn.rsplit('/', 1)[0] + '/' + str(uuid.uuid4())), FunctionCode=CODE)
    failure('InvalidTagging', cf.create_function, Name='bad-tags', FunctionConfig=config(), FunctionCode=CODE, Tags={'Items': [{'Key': 'aws:reserved', 'Value': 'bad'}]})
    assert cf.list_functions()['FunctionList']['Quantity'] == 6
    current = cf.describe_function(Name='alpha')['ETag']
    def update(value):
        try: return cf.update_function(Name='alpha', IfMatch=current, FunctionCode=value.encode(), FunctionConfig=config(arn))['ETag']
        except ClientError as error:
            assert error.response['Error']['Code'] == 'InvalidIfMatchVersion', error.response
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool: results = list(pool.map(update, ['one', 'two']))
    assert sum(value is not None for value in results) == 1
    assert code(cf, name='alpha') in [b'one', b'two']
    assert code(cf, name='alpha', stage='LIVE') == CODE


def test_store_limit_counts_function_identity_once_across_stages(catalogs):
    cf, kvs, _, _, _ = catalogs
    arn, control, _ = create(cf, kvs)
    versions = {}
    for index in range(10):
        name = f'function-{index}'
        versions[name] = function(cf, name=name, arn=arn)['ETag']
        cf.publish_function(Name=name, IfMatch=versions[name])
    failure('TooManyFunctionsAssociatedToKeyValueStore', function, cf=cf, name='eleventh', arn=arn)
    failure('NoSuchFunctionExists', cf.describe_function, Name='eleventh')
    versions['function-0'] = cf.update_function(Name='function-0', IfMatch=versions['function-0'], FunctionCode=b'new', FunctionConfig=config(arn))['ETag']
    cf.publish_function(Name='function-0', IfMatch=versions['function-0'])
    cf.delete_function(Name='function-0', IfMatch=versions.pop('function-0'))
    versions['eleventh'] = function(cf, name='eleventh', arn=arn)['ETag']
    for name, version in versions.items(): cf.delete_function(Name=name, IfMatch=version)
    cf.delete_key_value_store(Name='application', IfMatch=control)


def test_failed_function_writes_preserve_associations_and_versions(catalogs):
    cf, kvs, owner_db, front_db, _ = catalogs
    arn, control, _ = create(cf, kvs)
    with sqlite3.connect(front_db) as db:
        db.execute("CREATE TRIGGER fail_function BEFORE INSERT ON cloudfront_functions BEGIN SELECT RAISE(ABORT,'injected'); END")
    try:
        failure('InternalError', function, cf=cf, arn=arn)
        failure('NoSuchFunctionExists', cf.describe_function, Name='application')
        with sqlite3.connect(owner_db) as db: assert db.execute('SELECT count(*) FROM cloudfront_kvs_functions WHERE released=0').fetchone()[0] == 0
    finally:
        with sqlite3.connect(front_db) as db: db.execute('DROP TRIGGER fail_function')
    created = function(cf, arn=arn)
    with sqlite3.connect(front_db) as db:
        db.execute("CREATE TRIGGER fail_function BEFORE UPDATE ON cloudfront_functions BEGIN SELECT RAISE(ABORT,'injected'); END")
    try:
        failure('InternalError', cf.update_function, Name='application', IfMatch=created['ETag'], FunctionConfig=config(), FunctionCode=b'lost')
        assert cf.describe_function(Name='application')['ETag'] == created['ETag']
        assert code(cf) == CODE
        failure('CannotDeleteEntityWhileInUse', cf.delete_key_value_store, Name='application', IfMatch=control)
    finally:
        with sqlite3.connect(front_db) as db: db.execute('DROP TRIGGER fail_function')
    cf.delete_function(Name='application', IfMatch=created['ETag'])
    cf.delete_key_value_store(Name='application', IfMatch=control)


def test_outage_preserves_cleanup_and_data(services):
    owner, endpoint, owner_db = services('cloudfront-keyvaluestore')
    front, endpoint, front_db = services('cloudfront'); cf = cloudfront(endpoint)
    kvs = kvs_client(services.endpoints['cloudfront-keyvaluestore'])
    arn, control, data_etag = create(cf, kvs)
    kvs.put_key(KvsARN=arn, Key='persistent', Value='data', IfMatch=data_etag)
    created = function(cf, arn=arn)
    owner.kill(); owner.wait(timeout=10)
    with pytest.raises(ClientError): cf.update_function(Name='application', IfMatch=created['ETag'], FunctionConfig=config(arn), FunctionCode=b'lost')
    assert code(cf) == CODE
    cf.delete_function(Name='application', IfMatch=created['ETag'])
    with sqlite3.connect(front_db) as db: assert db.execute("SELECT count(*) FROM cloudfront_function_stores WHERE state='release'").fetchone()[0] >= 1
    front.kill(); front.wait(timeout=10); services('cloudfront'); services('cloudfront-keyvaluestore')
    def released():
        with sqlite3.connect(owner_db) as db: return db.execute('SELECT count(*) FROM cloudfront_kvs_functions WHERE released=0').fetchone()[0] == 0
    until(released)
    assert kvs.get_key(KvsARN=arn, Key='persistent')['Value'] == 'data'
    cf.delete_key_value_store(Name='application', IfMatch=control)


def test_cloudfront_only_functions_need_no_catalog(emulator):
    binary = os.environ.get('AWS_MOCK_CLOUDFRONT_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_CLOUDFRONT_BINARY')
    process, endpoint, database = emulator(executable=binary)
    cf = cloudfront(endpoint); created = function(cf)
    cf.publish_function(Name='application', IfMatch=created['ETag'])
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert code(cf) == code(cf, stage='LIVE') == CODE
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM cloudfront_kvs_catalog').fetchone()[0] == 0
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='cloudfront_kvs_stores'").fetchone()
    cf.delete_function(Name='application', IfMatch=created['ETag'])


def control_call(endpoint, owner, action, value):
    return requests.post(endpoint, headers={'X-Amz-Target': 'AwsEmulatedCloudFrontKeyValueStore.Control'},
                         json={'Owner': owner, 'Action': action, 'Input': value}, timeout=5)


def test_interrupted_admission_releases_after_restart_and_fences_late_acquire(services):
    _, endpoint, owner_db = services('cloudfront-keyvaluestore')
    front, front_endpoint, front_db = services('cloudfront'); cf = cloudfront(front_endpoint)
    kvs = kvs_client(endpoint); arn, version, _ = create(cf, kvs)
    front.kill(); front.wait(timeout=10)
    token = str(uuid.uuid4()); identity = str(uuid.uuid4())
    value = {'Token': token, 'Identity': identity, 'Function': 'arn:aws:cloudfront::000000000000:function/interrupted', 'KeyValueStoreARN': arn}
    with sqlite3.connect(front_db) as db:
        db.execute("INSERT INTO cloudfront_function_stores VALUES(?, 'aws', '000000000000', 'us-east-1', 'interrupted', 'DEVELOPMENT', ?, ?, 'preparing', 0)", (token, identity, arn))
    with sqlite3.connect(owner_db) as db: owner = db.execute('SELECT owner FROM cloudfront_kvs_meta').fetchone()[0]
    response = control_call(endpoint, owner, 'AcquireFunction', value)
    assert response.status_code == 200 and response.json() == value
    response = control_call(endpoint, owner, 'Delete', {'Name': 'application', 'IfMatch': version})
    assert response.status_code == 409
    services('cloudfront')
    def released():
        with sqlite3.connect(owner_db) as db: return db.execute('SELECT released FROM cloudfront_kvs_functions WHERE token=?', (token,)).fetchone()[0] == 1
    until(released)
    response = control_call(endpoint, owner, 'AcquireFunction', value)
    assert response.status_code == 409 and response.json()['__type'] == 'OperationAborted'
    assert control_call(endpoint, owner, 'ReleaseFunction', value).json() == value
    response = control_call(endpoint, owner, 'ReleaseFunction', dict(value, Identity=str(uuid.uuid4())))
    assert response.status_code == 400 and response.json()['__type'] == 'InvalidArgument'
    # A release arriving before its acquisition creates the same durable fence.
    late = dict(value, Token=str(uuid.uuid4()))
    assert control_call(endpoint, owner, 'ReleaseFunction', late).status_code == 200
    assert control_call(endpoint, owner, 'AcquireFunction', late).status_code == 409
    cf.delete_key_value_store(Name='application', IfMatch=version)


def test_mismatched_receipts_cannot_commit_or_forget_cleanup(services, tmp_path):
    import http.server
    import threading
    from test_service_discovery import publish
    _, endpoint, owner_db = services('cloudfront-keyvaluestore')
    _, front_endpoint, front_db = services('cloudfront'); cf = cloudfront(front_endpoint)
    arn, control, _ = create(cf, kvs_client(endpoint))
    repaired = threading.Event(); acquired = []
    class Proxy(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers['Content-Length']))
            document = json.loads(body)
            response = requests.post(endpoint, data=body, headers={'X-Amz-Target': self.headers['X-Amz-Target']}, timeout=5)
            payload = response.json()
            if document.get('Action') == 'AcquireFunction':
                acquired.append(document['Input']); payload['Token'] = 'wrong-receipt'
            if document.get('Action') == 'ReleaseFunction' and not repaired.is_set(): payload['Token'] = 'wrong-release'
            encoded = json.dumps(payload).encode()
            self.send_response(response.status_code); self.send_header('Content-Type', 'application/json'); self.send_header('Content-Length', str(len(encoded))); self.end_headers(); self.wfile.write(encoded)
        def log_message(self, *_): pass
    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Proxy)
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    try:
        publish(tmp_path, {**services.endpoints, 'cloudfront-keyvaluestore': f'http://127.0.0.1:{server.server_port}'})
        failure('InternalError', function, cf=cf, arn=arn)
        failure('NoSuchFunctionExists', cf.describe_function, Name='application')
        with sqlite3.connect(front_db) as db: assert db.execute("SELECT count(*) FROM cloudfront_function_stores WHERE state='release'").fetchone()[0] == 1
        with sqlite3.connect(owner_db) as db: assert db.execute('SELECT released FROM cloudfront_kvs_functions WHERE token=?', (acquired[0]['Token'],)).fetchone()[0] == 1
        repaired.set()
        def forgotten():
            with sqlite3.connect(front_db) as db: return db.execute('SELECT count(*) FROM cloudfront_function_stores').fetchone()[0] == 0
        until(forgotten)
        cf.delete_key_value_store(Name='application', IfMatch=control)
    finally:
        publish(tmp_path, services.endpoints); server.shutdown(); server.server_close(); thread.join(timeout=5)


@pytest.mark.parametrize('remote', [False, True])
def test_function_ownership_survives_catalog_module_changes(emulator, services, tmp_path, remote):
    _, remote_endpoint, remote_db = services('cloudfront-keyvaluestore')
    combined = os.environ.get('AWS_MOCK_KVS_FULL_BINARY'); standalone = os.environ.get('AWS_MOCK_CLOUDFRONT_BINARY')
    if not combined or not standalone: pytest.skip('Set combined and standalone CloudFront binaries')
    process, endpoint, database = emulator('--service-endpoints', str(tmp_path / 'endpoints.json'), executable=standalone if remote else combined)
    cf = cloudfront(endpoint); kvs = kvs_client(remote_endpoint if remote else endpoint)
    arn, control, data_etag = create(cf, kvs)
    kvs.put_key(KvsARN=arn, Key='owned', Value='original', IfMatch=data_etag)
    created = function(cf, arn=arn)
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=combined if remote else standalone)
    assert code(cf) == CODE
    if remote:
        updated = cf.update_function(Name='application', IfMatch=created['ETag'], FunctionConfig=config(arn), FunctionCode=b'remote')
        cf.publish_function(Name='application', IfMatch=updated['ETag'])
        with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM cloudfront_kvs_functions').fetchone()[0] == 0
        with sqlite3.connect(remote_db) as db: assert db.execute('SELECT count(*) FROM cloudfront_kvs_functions WHERE released=0').fetchone()[0] == 2
        cf.delete_function(Name='application', IfMatch=updated['ETag'])
    else:
        failure('ServiceUnavailable', cf.publish_function, Name='application', IfMatch=created['ETag'])
        cf.delete_function(Name='application', IfMatch=created['ETag'])
        with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM cloudfront_kvs_functions WHERE released=0').fetchone()[0] == 1
        with sqlite3.connect(remote_db) as db: assert db.execute('SELECT count(*) FROM cloudfront_kvs_functions').fetchone()[0] == 0
        process.kill(); process.wait(timeout=10); emulator(executable=combined)
    assert kvs.get_key(KvsARN=arn, Key='owned')['Value'] == 'original'
    def released():
        with sqlite3.connect(remote_db if remote else database) as db: return db.execute('SELECT count(*) FROM cloudfront_kvs_functions WHERE released=0').fetchone()[0] == 0
    until(released)
    cf.delete_key_value_store(Name='application', IfMatch=control)


def test_remote_admission_blocks_store_deletion_without_holding_source_lock(services, tmp_path):
    import http.server
    import threading
    from test_service_discovery import publish
    _, endpoint, owner_db = services('cloudfront-keyvaluestore')
    _, front_endpoint, _ = services('cloudfront'); cf = cloudfront(front_endpoint)
    arn, control, _ = create(cf, kvs_client(endpoint))
    admitted = threading.Event(); release = threading.Event()
    class Proxy(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers['Content-Length']))
            document = json.loads(body)
            result = requests.post(endpoint, data=body, headers={'X-Amz-Target': self.headers['X-Amz-Target']}, timeout=5)
            if document.get('Action') == 'AcquireFunction':
                admitted.set(); release.wait(timeout=4)
            self.send_response(result.status_code); self.send_header('Content-Type', 'application/json'); self.send_header('Content-Length', str(len(result.content))); self.end_headers(); self.wfile.write(result.content)
        def log_message(self, *_): pass
    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Proxy)
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=2)
    try:
        publish(tmp_path, {**services.endpoints, 'cloudfront-keyvaluestore': f'http://127.0.0.1:{server.server_port}'})
        pending = pool.submit(function, cf, arn=arn)
        assert admitted.wait(timeout=3)
        # Reads can complete while the remote acquisition response is still pending.
        listing = pool.submit(cf.list_functions).result(timeout=2)
        assert listing['FunctionList']['Quantity'] == 0
        failure('CannotDeleteEntityWhileInUse', cf.delete_key_value_store, Name='application', IfMatch=control)
        release.set(); created = pending.result(timeout=5)
        assert code(cf) == CODE
        cf.delete_function(Name='application', IfMatch=created['ETag'])
        cf.delete_key_value_store(Name='application', IfMatch=control)
    finally:
        release.set(); pool.shutdown(); publish(tmp_path, services.endpoints)
        server.shutdown(); server.server_close(); thread.join(timeout=5)


def test_aws_cli_function_code_and_version_headers(catalogs, tmp_path):
    from test_logs_cli import cli
    cf, _, _, _, _ = catalogs
    source = tmp_path / 'function.js'; source.write_bytes(CODE)
    created = json.loads(cli(cf.meta.endpoint_url, 'cloudfront', 'create-function', '--name', 'cli-function',
                             '--function-config', json.dumps(config()), '--function-code', 'fileb://' + str(source)))
    source.write_bytes(b'updated through AWS CLI\x00\xff')
    updated = json.loads(cli(cf.meta.endpoint_url, 'cloudfront', 'update-function', '--name', 'cli-function',
                             '--if-match', created['ETag'], '--function-config', json.dumps(config()), '--function-code', 'fileb://' + str(source)))
    assert updated['ETag'] != created['ETag']
    cli(cf.meta.endpoint_url, 'cloudfront', 'publish-function', '--name', 'cli-function', '--if-match', updated['ETag'])
    download = tmp_path / 'download.js'
    cli(cf.meta.endpoint_url, 'cloudfront', 'get-function', '--name', 'cli-function', '--stage', 'LIVE', str(download))
    assert download.read_bytes() == source.read_bytes() == code(cf, name='cli-function', stage='LIVE')
    cli(cf.meta.endpoint_url, 'cloudfront', 'delete-function', '--name', 'cli-function', '--if-match', updated['ETag'])
    failure('NoSuchFunctionExists', cf.describe_function, Name='cli-function')
