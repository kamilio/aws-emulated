"""Kafka reads encrypted SCRAM credentials from a separate Secrets Manager/KMS."""
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import subprocess
import sqlite3
import threading
import time

import pytest
import requests

from test_discovered_logs import services, until
from test_msk_discovered_logs import start
from test_msk_scram import create, create_secret, authenticated, wait_access
from test_msk_tls import active, kafka_roundtrip
from test_rds import client
from test_service_discovery import publish


@pytest.fixture
def secret_service(emulator, services, tmp_path):
    if os.environ.get('AWS_MOCK_SECRETSMANAGER_BINARY'):
        def launch():
            if 'kms' not in services.endpoints: services('kms')
            return services('secretsmanager')
        return launch
    binary = os.environ.get('AWS_MOCK_SECRETS_KMS_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_SECRETS_KMS_BINARY to cli,secretsmanager,kms')
    announcement = tmp_path / 'secrets-endpoint.json'

    def launch():
        result = emulator('--endpoint-file', str(announcement), executable=binary)
        found = json.loads(announcement.read_text())['services']
        assert set(found) == {'secretsmanager', 'kms'}
        services.endpoints.update(found)
        publish(tmp_path, services.endpoints)
        return result
    return launch


def record(database):
    with sqlite3.connect(database) as db:
        row = db.execute('SELECT info FROM msk_scram').fetchone()
    return json.loads(row[0]) if row else None


def test_remote_rotations_revocation_and_independent_restarts(services, secret_service):
    target, endpoint, secrets_database = secret_service()
    source, kafka_endpoint, database = start(services)
    api, arn = create(kafka_endpoint, ec2_endpoint=services.endpoints['ec2'])
    endpoints, _ = active(api, arn)
    secret = create_secret(endpoint, kms_endpoint=services.endpoints['kms'])
    secrets, kms = client(endpoint, 'secretsmanager'), client(services.endpoints['kms'], 'kms')
    key = secrets.describe_secret(SecretId=secret)['KmsKeyId']
    assert api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[secret])['UnprocessedScramSecrets'] == []
    original = authenticated(endpoints, database)
    kafka_roundtrip(original, 'separate-credentials', b'Kafka uses remote encrypted secrets')
    with sqlite3.connect(database) as db:
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert 'secrets' not in tables and 'kms_keys' not in tables and 'ec2_resources' not in tables
    with sqlite3.connect(secrets_database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='msk_clusters'").fetchone()
    current = secrets.get_secret_value(SecretId=secret)['VersionId']
    pending = secrets.put_secret_value(SecretId=secret, SecretString=json.dumps({'username':'developer','password':'remote-pending-password'}), VersionStages=['AWSPENDING'])['VersionId']
    rotated = authenticated(endpoints, database, password='remote-pending-password')
    wait_access(original); wait_access(rotated, False)
    kms.disable_key(KeyId=key)
    secrets.update_secret_version_stage(SecretId=secret, VersionStage='AWSCURRENT', MoveToVersionId=pending, RemoveFromVersionId=current)
    time.sleep(1.3)
    wait_access(original); wait_access(rotated, False)
    kms.enable_key(KeyId=key)
    wait_access(rotated); wait_access(original, False)
    # Transport failure is not secret deletion. Brokers and saved credentials survive it.
    target.kill(); target.wait(timeout=10)
    source.kill(); source.wait(timeout=10)
    source, restored_endpoint, _ = start(services)
    assert restored_endpoint == kafka_endpoint
    assert active(api, arn)[0]['BootstrapBrokerStringSaslScram'] == endpoints['BootstrapBrokerStringSaslScram']
    kafka_roundtrip(rotated, 'without-secrets', b'Restart while credentials service is offline')
    assert record(database)['revoked'] is False
    target, restored_endpoint, _ = secret_service(); assert restored_endpoint == endpoint
    secrets.put_secret_value(SecretId=secret, SecretString=json.dumps({'username':'remote renamed / user','password':'remote-renamed-password'}))
    renamed = authenticated(endpoints, database, username='remote renamed / user', password='remote-renamed-password')
    wait_access(renamed); wait_access(rotated, False)
    secrets.put_secret_value(SecretId=secret, SecretString='{"username":"broken"}')
    time.sleep(1.3)
    wait_access(renamed)
    secrets.put_secret_value(SecretId=secret, SecretString=json.dumps({'username':'remote renamed / user','password':'remote-renamed-password'}))
    secrets.delete_secret(SecretId=secret, RecoveryWindowInDays=7)
    wait_access(renamed, False)
    assert api.list_scram_secrets(ClusterArn=arn)['SecretArnList'] == [secret]
    secrets.restore_secret(SecretId=secret); wait_access(renamed)
    # Revocation does not require either Secrets Manager or KMS to be online.
    target.kill(); target.wait(timeout=10)
    assert api.batch_disassociate_scram_secret(ClusterArn=arn, SecretArnList=[secret])['UnprocessedScramSecrets'] == []
    wait_access(renamed, False)
    assert record(database) is None
    for path in [database, database.with_name(database.name+'-wal'), database.parent/'server.log']:
        if path.exists():
            for password in [b'local-scram-password', b'remote-pending-password', b'remote-renamed-password']:
                assert password not in path.read_bytes(), path
    api.delete_cluster(ClusterArn=arn)


def test_remote_admission_scope_validation_and_partial_batches(services, secret_service):
    _, endpoint, _ = secret_service()
    _, kafka_endpoint, database = start(services)
    api, arn = create(kafka_endpoint, ec2_endpoint=services.endpoints['ec2'])
    endpoints, _ = active(api, arn)
    valid = create_secret(endpoint, kms_endpoint=services.endpoints['kms'])
    invalid = [create_secret(endpoint, encrypted=False, kms_endpoint=services.endpoints['kms']), create_secret(endpoint, name='ordinary-secret', kms_endpoint=services.endpoints['kms']), valid+'missing']
    for account, region in [('111122223333','us-east-1'), ('000000000000','eu-west-1')]:
        keys = client(services.endpoints['kms'], 'kms', account=account, region=region)
        secrets = client(endpoint, 'secretsmanager', account=account, region=region)
        invalid.append(secrets.create_secret(Name='AmazonMSK_foreign', KmsKeyId=keys.create_key()['KeyMetadata']['Arn'], SecretString='{"username":"foreign","password":"foreign-password"}')['ARN'])
    result = api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[valid, *invalid])
    assert {e['SecretArn'] for e in result['UnprocessedScramSecrets']} == set(invalid)
    assert all(e['ErrorCode'] == 'InvalidSecretArn' for e in result['UnprocessedScramSecrets'])
    assert api.list_scram_secrets(ClusterArn=arn)['SecretArnList'] == [valid]
    assert api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[valid,valid])['UnprocessedScramSecrets'] == []
    wait_access(authenticated(endpoints, database))
    api.delete_cluster(ClusterArn=arn)


def test_remote_association_recovers_after_failed_checkpoint_and_source_crash(services, secret_service):
    _, endpoint, _ = secret_service()
    source, kafka_endpoint, database = start(services)
    api, arn = create(kafka_endpoint, ec2_endpoint=services.endpoints['ec2'])
    endpoints, _ = active(api, arn)
    secret = create_secret(endpoint, kms_endpoint=services.endpoints['kms'])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_scram_checkpoint BEFORE UPDATE ON msk_scram BEGIN SELECT RAISE(FAIL,'checkpoint failed'); END")
    result = api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[secret])
    assert result['UnprocessedScramSecrets'][0]['ErrorCode'] == 'InternalError'
    assert record(database)['state'] == 'ASSOCIATING'
    config = authenticated(endpoints, database)
    wait_access(config)
    source.kill(); source.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_scram_checkpoint')
    start(services); active(api, arn)
    until(lambda: record(database)['state'] == 'ACTIVE')
    kafka_roundtrip(config, 'recovered-secret-intent', b'No plaintext credential checkpoint')
    api.delete_cluster(ClusterArn=arn)


@pytest.mark.parametrize('phase', ['admission', 'rotation'])
def test_cluster_deletion_during_remote_secret_read(services, secret_service, tmp_path, phase):
    _, endpoint, _ = secret_service()
    _, kafka_endpoint, database = start(services)
    api, arn = create(kafka_endpoint, ec2_endpoint=services.endpoints['ec2'])
    active(api, arn)
    secret = create_secret(endpoint, kms_endpoint=services.endpoints['kms'])
    if phase == 'rotation':
        assert api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[secret])['UnprocessedScramSecrets'] == []
    accepted, release = threading.Event(), threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_POST(self):
            body = self.rfile.read(int(self.headers['content-length']))
            with requests.Session() as http:
                http.trust_env = False
                response = http.post(endpoint, data=body, headers={k:v for k,v in self.headers.items() if k.lower() != 'host'}, timeout=5)
            if self.headers.get('x-amz-target','').endswith('.GetSecretValue'):
                accepted.set(); release.wait(10)
            try:
                self.send_response(response.status_code)
                self.send_header('content-length', str(len(response.content)))
                self.end_headers(); self.wfile.write(response.content)
            except (BrokenPipeError, ConnectionResetError): pass

    server = ThreadingHTTPServer(('127.0.0.1',0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    publish(tmp_path, dict(services.endpoints, secretsmanager=f'http://127.0.0.1:{server.server_port}'))
    try:
        with ThreadPoolExecutor(2) as pool:
            if phase == 'admission':
                associate = pool.submit(api.batch_associate_scram_secret, ClusterArn=arn, SecretArnList=[secret])
            else:
                client(endpoint, 'secretsmanager').put_secret_value(SecretId=secret, SecretString='{"username":"new-user","password":"new-password"}')
            assert accepted.wait(10)
            deleting = pool.submit(api.delete_cluster, ClusterArn=arn)
            until(lambda: api.describe_cluster(ClusterArn=arn)['ClusterInfo']['State'] == 'DELETING', timeout=3)
            # The response must be rejected before saving new association/rename intent.
            with sqlite3.connect(database) as db:
                db.execute("CREATE TRIGGER reject_admission BEFORE INSERT ON msk_scram BEGIN SELECT RAISE(FAIL,'admission after deletion'); END")
                db.execute("CREATE TRIGGER reject_rotation BEFORE UPDATE ON msk_scram BEGIN SELECT RAISE(FAIL,'rotation after deletion'); END")
            release.set()
            if phase == 'admission':
                result = associate.result(timeout=10)
                assert result['UnprocessedScramSecrets'][0]['ErrorCode'] == 'InvalidSecretArn'
                assert 'active brokers' in result['UnprocessedScramSecrets'][0]['ErrorMessage']
            deleting.result(timeout=20)
        assert api.list_clusters()['ClusterInfoList'] == []
        assert record(database) is None
    finally:
        release.set(); server.shutdown(); server.server_close(); thread.join(timeout=5)


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_terraform_remote_scram_rotation_import_restart_and_destroy(services, secret_service, tmp_path, version):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    target, secret_endpoint, _ = secret_service()
    services('sts')
    source, endpoint, database = start(services)
    api = client(endpoint, 'kafka')
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/msk-scram', work)
    path = work / 'main.tf'; path.write_text(path.read_text().replace('= 6.70.0', '= '+version))
    shutil.copyfile(f'tests/terraform/provider-compatibility/{version}.lock.hcl', work/'.terraform.lock.hcl')
    (work/'local.auto.tfvars.json').write_text(json.dumps({'endpoint':endpoint, 'service_endpoints':services.endpoints}))

    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout+result.stderr

    run('init', '-lockfile=readonly')
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    outputs = {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    arn = outputs['cluster_arn']; endpoints = active(api, arn)[0]
    config = authenticated(endpoints, database, username='terraform-user', password='terraform-scram-password')
    kafka_roundtrip(config, 'remote-terraform-scram', b'Independent Terraform authentication')
    subprocess.run([terraform,'state','rm','aws_msk_scram_secret_association.app'], cwd=work, check=True, capture_output=True, timeout=30)
    result = subprocess.run([terraform,'import','-input=false','-no-color','aws_msk_scram_secret_association.app',arn], cwd=work, text=True, capture_output=True, timeout=120)
    assert result.returncode == 0, result.stdout+result.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables = ['-var=password=rotated-remote-terraform-password','-var=username=remote-terraform-user']
    run('apply', '-auto-approve', *variables)
    rotated = authenticated(endpoints, database, username='remote-terraform-user', password='rotated-remote-terraform-password')
    wait_access(rotated); wait_access(config, False)
    target.kill(); target.wait(timeout=10)
    source.kill(); source.wait(timeout=10)
    start(services); active(api, arn)
    kafka_roundtrip(rotated, 'remote-terraform-outage', b'Native credentials survive remote outage')
    secret_service()
    assert active(api, arn)[0]['BootstrapBrokerStringSaslScram'] == endpoints['BootstrapBrokerStringSaslScram']
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    run('destroy', '-auto-approve', *variables)
    assert api.list_clusters()['ClusterInfoList'] == []
    assert client(secret_endpoint, 'secretsmanager').list_secrets(IncludePlannedDeletion=True)['SecretList'] == []


def test_missing_kms_and_secret_discovery_preserves_credentials(services, secret_service, tmp_path):
    _, endpoint, _ = secret_service()
    source, kafka_endpoint, database = start(services)
    api, arn = create(kafka_endpoint, ec2_endpoint=services.endpoints['ec2'])
    endpoints, _ = active(api, arn)
    secret = create_secret(endpoint, kms_endpoint=services.endpoints['kms'])
    assert api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[secret])['UnprocessedScramSecrets'] == []
    original = authenticated(endpoints, database)
    secrets = client(endpoint, 'secretsmanager')
    publish(tmp_path, {k:v for k,v in services.endpoints.items() if k != 'kms'})
    secrets.put_secret_value(SecretId=secret, SecretString='{"username":"developer","password":"after-kms-discovery"}')
    rotated = authenticated(endpoints, database, password='after-kms-discovery')
    time.sleep(1.3)
    wait_access(original); wait_access(rotated, False)
    result = api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[secret])
    assert result['UnprocessedScramSecrets']
    assert record(database)['revoked'] is False
    publish(tmp_path, services.endpoints)
    wait_access(rotated); wait_access(original, False)
    # Losing discovery must not be confused with a deleted secret.
    publish(tmp_path, {k:v for k,v in services.endpoints.items() if k != 'secretsmanager'})
    time.sleep(1.3)
    wait_access(rotated)
    source.kill(); source.wait(timeout=10)
    source, _, _ = start(services, discovery=False)
    active(api, arn); wait_access(rotated)
    secrets.delete_secret(SecretId=secret, ForceDeleteWithoutRecovery=True)
    wait_access(rotated)
    source.kill(); source.wait(timeout=10)
    start(services); active(api, arn)
    wait_access(rotated, False)
    assert record(database)['revoked'] is True
    api.delete_cluster(ClusterArn=arn)


def test_combined_secret_modules_remain_local_with_logs_discovery(emulator, services, tmp_path):
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_MSK_BINARY to a full executable')
    services('logs')
    _, endpoint, database = emulator('--service-endpoints', str(tmp_path/'endpoints.json'), executable=binary)
    api, arn = create(endpoint)
    endpoints, _ = active(api, arn)
    secret = create_secret(endpoint)
    assert api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[secret])['UnprocessedScramSecrets'] == []
    config = authenticated(endpoints, database)
    kafka_roundtrip(config, 'local-credentials-remote-logs', b'Explicit local modules stay authoritative')
    api.delete_cluster(ClusterArn=arn)


@pytest.mark.parametrize('region', ['eu-west-1', 'us-gov-west-1'])
def test_remote_credentials_use_cluster_account_region_and_partition(services, secret_service, region):
    _, secret_endpoint, _ = secret_service()
    _, endpoint, database = start(services)
    account = '111122223333'
    ec2 = client(services.endpoints['ec2'], 'ec2', account=account, region=region)
    api = client(endpoint, 'kafka', account=account, region=region)
    secrets = client(secret_endpoint, 'secretsmanager', account=account, region=region)
    kms = client(services.endpoints['kms'], 'kms', account=account, region=region)
    vpc = ec2.create_vpc(CidrBlock='10.102.0.0/16')['Vpc']['VpcId']
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.102.{i}.0/24', AvailabilityZone=region+zone)['Subnet']['SubnetId'] for i,zone in enumerate(['a','b'])]
    arn = api.create_cluster(ClusterName='scoped-scram', KafkaVersion='3.9.x', NumberOfBrokerNodes=2,
        BrokerNodeGroupInfo={'ClientSubnets':subnets, 'InstanceType':'kafka.t3.small'},
        ClientAuthentication={'Sasl':{'Scram':{'Enabled':True}}})['ClusterArn']
    endpoints, _ = active(api, arn)
    key = kms.create_key()['KeyMetadata']['Arn']
    secret = secrets.create_secret(Name='AmazonMSK_scoped', KmsKeyId=key, SecretString='{"username":"scoped-user","password":"scoped-password"}')['ARN']
    assert api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[secret])['UnprocessedScramSecrets'] == []
    kafka_roundtrip(authenticated(endpoints, database, username='scoped-user', password='scoped-password'), 'scoped-credentials', b'Separate accounts and regions')
    assert client(secret_endpoint, 'secretsmanager').list_secrets()['SecretList'] == []
    assert client(endpoint, 'kafka').list_clusters()['ClusterInfoList'] == []
    api.delete_cluster(ClusterArn=arn)
