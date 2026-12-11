"""Encrypted values remain readable when Secrets Manager and KMS use separate stores."""
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import sqlite3
import threading
import time

import pytest
import requests

from test_discovered_logs import services
from test_rds import client, error
from test_service_discovery import publish


@pytest.fixture
def encrypted(emulator, services, tmp_path):
    baseline = os.environ.get('AWS_MOCK_SECRETS_KMS_BASELINE')
    if not baseline: pytest.skip('Set AWS_MOCK_SECRETS_KMS_BASELINE to a combined Secrets Manager/KMS executable')
    donor, endpoint, database = emulator(executable=baseline)
    saved = {}
    for region in ['us-east-1', 'eu-west-1', 'us-gov-west-1']:
        account = '000000000000' if region == 'us-east-1' else '111122223333'
        secrets = client(endpoint, 'secretsmanager', account=account, region=region)
        kms = client(endpoint, 'kms', account=account, region=region)
        key = kms.create_key()['KeyMetadata']['Arn']
        first = secrets.create_secret(Name='encrypted', KmsKeyId=key, SecretString='historical-private-value')
        second = secrets.put_secret_value(SecretId=first['ARN'], SecretString='current-private-value')
        saved[region] = (account, key, first, second)
    local = client(endpoint, 'secretsmanager')
    for name, value in [('large','z'*65536), ('escaped','\x01'*65536)]:
        local.create_secret(Name=name, KmsKeyId=saved['us-east-1'][1], SecretString=value)
    local.create_secret(Name='binary', KmsKeyId=saved['us-east-1'][1], SecretBinary=b'\x00\xff'*32768)
    donor.terminate(); assert donor.wait(timeout=20) == 0
    # Preserve old combined state in KMS. Import only encrypted secret records
    # into a fresh Secrets Manager store, with no key material or KMS tables.
    target = tmp_path/'kms'; target.mkdir()
    with sqlite3.connect(database) as source, sqlite3.connect(target/'state.sqlite') as dest:
        source.backup(dest)
    key_process, key_endpoint, key_database = services('kms')
    secret_process, secret_endpoint, secret_database = services('secretsmanager')
    with sqlite3.connect(database) as source, sqlite3.connect(secret_database) as dest:
        for table in ['secrets', 'secret_versions']:
            for row in source.execute('SELECT * FROM '+table):
                dest.execute('INSERT INTO '+table+' VALUES ('+','.join('?' for _ in row)+')', row)
        assert not dest.execute("SELECT 1 FROM sqlite_master WHERE name='kms_keys'").fetchone()
    return client(secret_endpoint,'secretsmanager'), client(key_endpoint,'kms'), secret_process, key_process, secret_database, saved


def test_existing_ciphertext_full_sizes_scope_and_independent_restarts(encrypted, services):
    api, kms, source, target, database, saved = encrypted
    assert api.get_secret_value(SecretId='encrypted')['SecretString'] == 'current-private-value'
    assert api.get_secret_value(SecretId='encrypted', VersionStage='AWSPREVIOUS')['SecretString'] == 'historical-private-value'
    for name, value in [('large','z'*65536), ('escaped','\x01'*65536)]:
        assert api.get_secret_value(SecretId=name)['SecretString'] == value
    assert api.get_secret_value(SecretId='binary')['SecretBinary'] == b'\x00\xff'*32768
    for region, (account, key, first, second) in saved.items():
        scoped = client(api.meta.endpoint_url, 'secretsmanager', account=account, region=region)
        assert scoped.get_secret_value(SecretId=first['ARN'])['VersionId'] == second['VersionId']
        if region != 'us-east-1': error('ResourceNotFoundException', api.get_secret_value, SecretId=first['ARN'])
    source.kill(); source.wait(timeout=10)
    target.kill(); target.wait(timeout=10)
    services('secretsmanager')
    error('DecryptionFailure', api.get_secret_value, SecretId='encrypted')
    error('EncryptionFailure', api.create_secret, Name='unavailable', SecretString='must not persist')
    assert 'unavailable' not in [s['Name'] for s in api.list_secrets()['SecretList']]
    services('kms')
    assert api.get_secret_value(SecretId='large')['SecretString'] == 'z'*65536
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='kms_keys'").fetchone()
        ciphertext = json.loads(db.execute("SELECT document FROM secret_versions WHERE arn=(SELECT arn FROM secrets WHERE name='large')").fetchone()[0])
    # The public KMS API retains its AWS-size validation.
    import base64
    error('ValidationException', kms.decrypt, KeyId=ciphertext['KmsKeyId'], CiphertextBlob=base64.b64decode(ciphertext['KmsCiphertext']))
    for path in [database, database.with_name(database.name+'-wal'), database.parent/'server.log']:
        if path.exists(): assert b'current-private-value' not in path.read_bytes()


def test_remote_batch_partial_failures_metadata_rollback_and_recovery(encrypted):
    api, kms, _, _, database, saved = encrypted
    api.create_secret(Name='plaintext', SecretString='public-test-value')
    key = saved['us-east-1'][1]
    kms.disable_key(KeyId=key)
    before = api.list_secret_version_ids(SecretId='encrypted')['Versions']
    batch = api.batch_get_secret_value(SecretIdList=['encrypted','plaintext','missing'])
    assert [v['Name'] for v in batch['SecretValues']] == ['plaintext']
    assert {e['SecretId']:e['ErrorCode'] for e in batch['Errors']} == {'encrypted':'DecryptionFailure','missing':'ResourceNotFoundException'}
    assert api.list_secret_version_ids(SecretId='encrypted')['Versions'] == before
    kms.enable_key(KeyId=key)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_access BEFORE UPDATE ON secrets WHEN OLD.name='encrypted' BEGIN SELECT RAISE(FAIL,'access metadata failure'); END")
    batch = api.batch_get_secret_value(SecretIdList=['encrypted','plaintext'])
    assert [v['Name'] for v in batch['SecretValues']] == ['plaintext']
    assert batch['Errors'][0]['ErrorCode'] == 'InternalServiceError'
    assert api.list_secret_version_ids(SecretId='encrypted')['Versions'] == before
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_access')
    result = api.batch_get_secret_value(Filters=[{'Key':'name','Values':['encrypted']}],MaxResults=1)
    assert result['Errors'] == [] and result['SecretValues'][0]['SecretString'] == 'current-private-value'
    assert any('LastAccessedDate' in v for v in api.list_secret_version_ids(SecretId='encrypted')['Versions'])


@pytest.mark.parametrize('change', ['stage','delete','metadata'])
def test_delayed_decryption_revalidates_without_holding_source_database(encrypted, services, tmp_path, change):
    api, kms, _, _, database, saved = encrypted
    first, second = saved['us-east-1'][2:]
    accepted, release = threading.Event(), threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_POST(self):
            body = self.rfile.read(int(self.headers['content-length']))
            with requests.Session() as http:
                http.trust_env = False
                response = http.post(kms.meta.endpoint_url, data=body, headers={k:v for k,v in self.headers.items() if k.lower()!='host'}, timeout=5)
            accepted.set(); release.wait(10)
            try:
                self.send_response(response.status_code)
                self.send_header('content-length',str(len(response.content)))
                self.end_headers(); self.wfile.write(response.content)
            except (BrokenPipeError, ConnectionResetError): pass

    server = ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread = threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(tmp_path, dict(services.endpoints, kms=f'http://127.0.0.1:{server.server_port}'))
    try:
        with ThreadPoolExecutor(1) as pool:
            pending = pool.submit(api.get_secret_value, SecretId=first['ARN'])
            assert accepted.wait(10)
            began = time.monotonic()
            if change == 'stage':
                api.update_secret_version_stage(SecretId=first['ARN'], VersionStage='AWSCURRENT', MoveToVersionId=first['VersionId'], RemoveFromVersionId=second['VersionId'])
            elif change == 'delete': api.delete_secret(SecretId=first['ARN'], ForceDeleteWithoutRecovery=True)
            else: api.update_secret(SecretId=first['ARN'],Description='preserved while decrypting')
            assert time.monotonic()-began < 2
            release.set()
            if change == 'delete':
                from botocore.exceptions import ClientError
                with pytest.raises(ClientError, match='ResourceNotFoundException'): pending.result(timeout=10)
            else:
                value = pending.result(timeout=10)
                assert value['SecretString'] == ('historical-private-value' if change == 'stage' else 'current-private-value')
                if change == 'metadata': assert api.describe_secret(SecretId=first['ARN'])['Description'] == 'preserved while decrypting'
    finally:
        release.set(); server.shutdown(); server.server_close(); thread.join(timeout=5)


def test_internal_large_decryption_preserves_context_binding_and_scope(encrypted):
    api, kms, _, _, database, saved = encrypted
    with sqlite3.connect(database) as db:
        arn, token, document = db.execute("SELECT arn,id,document FROM secret_versions WHERE arn=(SELECT arn FROM secrets WHERE name='escaped')").fetchone()
    version = json.loads(document)
    import base64
    payload = {'KeyId':version['KmsKeyId'],'CiphertextBlob':version['KmsCiphertext'],'EncryptionContext':{'SecretARN':arn,'SecretVersionId':token}}
    with requests.Session() as http:
        http.trust_env = False
        headers={'x-amz-target':'AwsEmulatedKms.DecryptSecretValue','Authorization':'AWS4-HMAC-SHA256 Credential=test/19700101/us-east-1/kms/aws4_request, SignedHeaders=host, Signature=local'}
        result=http.post(kms.meta.endpoint_url,json=payload,headers=headers,timeout=5)
        assert result.status_code==200
        assert json.loads(base64.b64decode(result.json()['Plaintext']))['SecretString']=='\x01'*65536
        for context in [{'SecretARN':arn.replace(':000000000000:',':111122223333:'),'SecretVersionId':token}, {'SecretARN':arn.replace(':us-east-1:',':eu-west-1:'),'SecretVersionId':token}, {'SecretARN':arn,'SecretVersionId':'wrong-token'}, {'SecretARN':arn,'SecretVersionId':'x'*32}]:
            response=http.post(kms.meta.endpoint_url,json=dict(payload,EncryptionContext=context),headers=headers,timeout=5)
            assert response.status_code==400
    assert api.get_secret_value(SecretId='escaped')['SecretString']=='\x01'*65536
