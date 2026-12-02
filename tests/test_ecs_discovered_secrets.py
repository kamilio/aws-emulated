"""ECS resolves startup secrets through independently owned service processes."""
import hashlib
import json
import os
import sqlite3
import time
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError

from test_autoscaling_discovered_tracking import cw_delay
from test_discovered_logs import until
from test_ecs import client, definition
from test_ecs_runtime import docker, empty, wait
from test_ecs_secrets import container, environment
from test_service_discovery import publish
from test_sns import client as service
from test_stepfunctions_discovered_events import status_services as services

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires the local ECS container test runtime')


@pytest.fixture
def independent(services, tmp_path):
    peers = {}
    for name in ['kms', 'secretsmanager', 'ssm']:
        peers[name] = services(name)
    process, endpoint, database = services('ecs')
    owner = hashlib.sha256(str(database.resolve()).encode()).hexdigest()
    s = SimpleNamespace(process=process, endpoint=endpoint, database=database, owner=owner,
        root=tmp_path, api=client(endpoint), peers=peers,
        kms=service(peers['kms'][1], 'kms'), sm=service(peers['secretsmanager'][1], 'secretsmanager'),
        ssm=service(peers['ssm'][1], 'ssm'))
    def restart(binary=None, discovery=True):
        if s.process.poll() is None:
            s.process.kill(); s.process.wait(timeout=15)
        s.process, _, _ = services('ecs', binary=binary, discovery=discovery)
    s.restart = restart
    s.api.create_cluster(clusterName='app')
    try:
        yield s
    finally:
        if s.process.poll() is None:
            s.process.terminate(); s.process.wait(timeout=20)
        ids = docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner='+owner).split()
        if ids:
            docker('rm', '-fv', *ids)


def run(s):
    return s.api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']


def stop(s, arn):
    s.api.stop_task(cluster='app', task=arn)
    wait(s.api, arn, 'STOPPED')


def test_encrypted_selectors_parameters_rotation_and_restart(independent):
    s = independent
    key = s.kms.create_key()['KeyMetadata']['Arn']
    first = s.sm.create_secret(Name='config', KmsKeyId=key, SecretString=json.dumps({'password':'original-private','count':7}))
    arn = first['ARN']
    s.sm.put_secret_value(SecretId=arn, SecretString=json.dumps({'password':'current-private','count':8}))
    s.ssm.put_parameter(Name='/application/config', Type='SecureString', Value='parameter-private', KeyId=key)
    remote = service(s.peers['secretsmanager'][1], 'secretsmanager', region='eu-west-1').create_secret(Name='remote', SecretString='regional-private')['ARN']
    refs = {'CURRENT':arn+':password::', 'OLD':arn+':password::'+first['VersionId'],
        'COUNT':arn+':count::', 'PARAMETER':'/application/config', 'REGIONAL':remote,
        'VIA_SSM':'/aws/reference/secretsmanager/config:'+first['VersionId']}
    definition(s.api, containerDefinitions=[container(refs, stopTimeout=2)])
    task = run(s)
    actual = wait(s.api, task, 'RUNNING')
    expected = {'CURRENT':'current-private','OLD':'original-private','COUNT':'8',
        'PARAMETER':'parameter-private','REGIONAL':'regional-private',
        'VIA_SSM':json.dumps({'password':'original-private','count':7})}
    assert environment(actual, refs) == expected
    with sqlite3.connect(s.database) as db:
        assert json.loads(db.execute('SELECT secret_sources FROM ecs_task_definitions').fetchone()[0]) == {'secretsmanager':True,'ssm':True}
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('kms_keys','secrets','ssm_parameters','ssm_versions')").fetchall()
    assert b'current-private' not in s.database.read_bytes()
    assert 'current-private' not in s.database.with_name('server.log').read_text()
    s.sm.put_secret_value(SecretId=arn, SecretString=json.dumps({'password':'rotated-private','count':9}))
    s.restart()
    assert environment(wait(s.api, task, 'RUNNING'), refs) == expected
    newer = run(s)
    assert environment(wait(s.api, newer, 'RUNNING'), ['CURRENT','COUNT']) == {'CURRENT':'rotated-private','COUNT':'9'}
    stop(s, task); stop(s, newer); empty(s.owner)


@pytest.mark.parametrize('dependency', ['secretsmanager', 'ssm', 'discovery'])
def test_dependency_outage_keeps_task_pending_then_recovers(independent, services, dependency):
    s = independent
    key = s.kms.create_key()['KeyMetadata']['Arn']
    secret = s.sm.create_secret(Name='config', KmsKeyId=key, SecretString='retained-private')['ARN']
    s.ssm.put_parameter(Name='/config', Type='SecureString', Value='parameter-private', KeyId=key)
    definition(s.api, containerDefinitions=[container({'PRIVATE':secret,'CONFIG':'/config'}, stopTimeout=2)])
    if dependency == 'discovery':
        publish(s.root, {'ecs':s.endpoint})
    else:
        peer = s.peers[dependency][0]; peer.kill(); peer.wait(timeout=10)
    arn = run(s)
    until(lambda: 'ECS secret' in s.database.with_name('server.log').read_text())
    task = s.api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]
    assert task['lastStatus'] == 'PENDING' and 'startedAt' not in task
    empty(s.owner)
    s.restart()
    if dependency == 'discovery':
        publish(s.root, services.endpoints)
    else:
        services(dependency)
    assert environment(wait(s.api, arn, 'RUNNING'), ['PRIVATE','CONFIG']) == {'PRIVATE':'retained-private','CONFIG':'parameter-private'}
    stop(s, arn); empty(s.owner)


@pytest.mark.parametrize('case', ['missing', 'wrong-account', 'wrong-partition', 'json-key', 'binary', 'nul', 'disabled-key'])
def test_invalid_secret_stops_before_any_container_starts(independent, case):
    s = independent
    key = s.kms.create_key()['KeyMetadata']['Arn']
    options = {'SecretString':'private-value-never-in-errors'}
    if case == 'binary': options = {'SecretBinary':b'private-value-never-in-errors'}
    if case == 'nul': options['SecretString'] += '\0'
    secret = s.sm.create_secret(Name='config', KmsKeyId=key, **options)['ARN']
    if case == 'missing': secret = '/missing'
    if case == 'wrong-account': secret = secret.replace(':000000000000:', ':111111111111:')
    if case == 'wrong-partition': secret = secret.replace('arn:aws:', 'arn:aws-cn:')
    if case == 'json-key': secret += ':missing::'
    if case == 'disabled-key': s.kms.disable_key(KeyId=key)
    definition(s.api, containerDefinitions=[container({}, name='first', stopTimeout=2), container({'PRIVATE':secret}, name='second', stopTimeout=2)])
    arn = run(s); task = wait(s.api, arn, 'STOPPED'); empty(s.owner)
    assert task['stopCode'] == 'TaskFailedToStart' and 'startedAt' not in task
    assert all('runtimeId' not in c for c in task['containers'])
    assert 'private-value-never-in-errors' not in str(task)
    assert 'private-value-never-in-errors' not in s.database.with_name('server.log').read_text()


def test_slow_secret_lookup_does_not_block_api_or_revive_cancelled_task(independent, services):
    s = independent
    secret = s.sm.create_secret(Name='config', SecretString='cancelled-private')['ARN']
    definition(s.api, containerDefinitions=[container({'PRIVATE':secret}, stopTimeout=2)])
    with cw_delay(s, services, 'GetSecretValue', service='secretsmanager', first_only=True) as (entered, release, calls):
        arn = run(s)
        assert entered.wait(15)
        start = time.monotonic()
        s.api.stop_task(cluster='app', task=arn, reason='cancel during secret lookup')
        s.api.tag_resource(resourceArn=arn, tags=[{'key':'concurrent','value':'preserved'}])
        assert time.monotonic()-start < 2
        release.set()
        task = wait(s.api, arn, 'STOPPED')
    assert 'startedAt' not in task and task['stoppedReason'] == 'cancel during secret lookup'
    assert s.api.list_tags_for_resource(resourceArn=arn)['tags'] == [{'key':'concurrent','value':'preserved'}]
    empty(s.owner)


def test_remote_definition_owner_survives_local_modules_and_missing_discovery(independent):
    s = independent
    full = os.environ.get('AWS_MOCK_ECS_FULL_BINARY')
    if not full: pytest.skip('Set AWS_MOCK_ECS_FULL_BINARY')
    secret = s.sm.create_secret(Name='config', SecretString='original-remote')['ARN']
    definition(s.api, containerDefinitions=[container({'PRIVATE':secret}, stopTimeout=2)])
    s.restart(binary=full)
    local = service(s.endpoint, 'secretsmanager')
    local.create_secret(Name='config', SecretString='local-must-not-be-used')
    arn = run(s)
    assert environment(wait(s.api, arn, 'RUNNING'), ['PRIVATE']) == {'PRIVATE':'original-remote'}
    stop(s, arn)
    request = dict(cluster='app', serviceName='workers', taskDefinition='app', desiredCount=0)
    created = s.api.create_service(**request)['service']
    s.restart(binary=full, discovery=False)
    with pytest.raises(ClientError, match='service discovery'):
        run(s)
    assert s.api.create_service(**request)['service']['serviceArn'] == created['serviceArn']
    with pytest.raises(ClientError, match='service discovery'):
        s.api.create_service(**dict(request, serviceName='rejected'))
    with pytest.raises(ClientError, match='service discovery'):
        s.api.update_service(cluster='app', service='workers', desiredCount=1)
    assert s.api.list_services(cluster='app')['serviceArns'] == [created['serviceArn']]
    assert s.api.describe_services(cluster='app', services=['workers'])['services'][0]['desiredCount'] == 0
    s.restart()
    arn = run(s)
    assert environment(wait(s.api, arn, 'RUNNING'), ['PRIVATE']) == {'PRIVATE':'original-remote'}
    stop(s, arn); empty(s.owner)


def test_legacy_definition_stays_local_after_upgrade_and_module_removal(services, tmp_path):
    legacy = os.environ.get('AWS_MOCK_ECS_LEGACY_BINARY')
    full = os.environ.get('AWS_MOCK_ECS_FULL_BINARY')
    if not legacy or not full:
        pytest.skip('Set AWS_MOCK_ECS_LEGACY_BINARY and AWS_MOCK_ECS_FULL_BINARY')
    _, se, _ = services('secretsmanager')
    remote = service(se, 'secretsmanager')
    remote.create_secret(Name='config', SecretString='remote-must-not-be-used')
    process, endpoint, database = services('ecs', binary=legacy)
    api = client(endpoint); api.create_cluster(clusterName='app')
    local = service(endpoint, 'secretsmanager')
    reference = local.create_secret(Name='config', SecretString='legacy-local-private')['ARN']
    definition(api, containerDefinitions=[container({'PRIVATE':reference}, stopTimeout=2)])
    with sqlite3.connect(database) as db:
        assert 'secret_sources' not in {row[1] for row in db.execute('PRAGMA table_info(ecs_task_definitions)')}
    process.kill(); process.wait(timeout=15)
    process, _, _ = services('ecs')
    with pytest.raises(ClientError, match='secretsmanager module'):
        api.run_task(cluster='app', taskDefinition='app')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT secret_sources FROM ecs_task_definitions').fetchone() == ('{}',)
        assert db.execute('SELECT count(*) FROM ecs_tasks').fetchone() == (0,)
    process.kill(); process.wait(timeout=15)
    process, _, _ = services('ecs', binary=full)
    owner = hashlib.sha256(str(database.resolve()).encode()).hexdigest()
    try:
        arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
        assert environment(wait(api, arn, 'RUNNING'), ['PRIVATE']) == {'PRIVATE':'legacy-local-private'}
        api.stop_task(cluster='app', task=arn)
        wait(api, arn, 'STOPPED'); empty(owner)
    finally:
        process.terminate(); process.wait(timeout=20)
        ids = docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner='+owner).split()
        if ids: docker('rm', '-fv', *ids)


def test_definition_binding_failure_does_not_consume_revision(independent):
    s = independent
    reference = s.sm.create_secret(Name='config', SecretString='private')['ARN']
    with sqlite3.connect(s.database) as db:
        db.execute("CREATE TRIGGER reject_owner BEFORE UPDATE OF secret_sources ON ecs_task_definitions BEGIN SELECT RAISE(ABORT,'owner failure'); END")
    with pytest.raises(ClientError):
        definition(s.api, containerDefinitions=[container({'PRIVATE':reference}, stopTimeout=2)])
    assert s.api.list_task_definitions()['taskDefinitionArns'] == []
    with sqlite3.connect(s.database) as db:
        db.execute('DROP TRIGGER reject_owner')
    assert definition(s.api, containerDefinitions=[container({'PRIVATE':reference}, stopTimeout=2)])['revision'] == 1


def test_kms_failure_starts_no_container_and_service_retries_after_recovery(independent, services):
    s = independent
    key = s.kms.create_key()['KeyMetadata']['Arn']
    secret = s.sm.create_secret(Name='config', KmsKeyId=key, SecretString='recovered-private')['ARN']
    definition(s.api, containerDefinitions=[container({'PRIVATE':secret}, stopTimeout=2)])
    process = s.peers['kms'][0]; process.kill(); process.wait(timeout=10)
    s.api.create_service(cluster='app', serviceName='workers', taskDefinition='app', desiredCount=1,
        deploymentConfiguration={'minimumHealthyPercent':0,'maximumPercent':100})
    def failed():
        arns = s.api.list_tasks(cluster='app', serviceName='workers', desiredStatus='STOPPED')['taskArns']
        return s.api.describe_tasks(cluster='app', tasks=arns)['tasks'] if arns else None
    task = until(failed)[0]
    assert task['stopCode'] == 'TaskFailedToStart' and 'startedAt' not in task
    assert 'DecryptionFailure' in task['stoppedReason']
    empty(s.owner)
    services('kms')
    def running():
        arns = s.api.list_tasks(cluster='app', serviceName='workers')['taskArns']
        tasks = s.api.describe_tasks(cluster='app', tasks=arns)['tasks'] if arns else []
        return next((task for task in tasks if task['lastStatus']=='RUNNING'), None)
    task = until(running, timeout=45)
    assert environment(task, ['PRIVATE']) == {'PRIVATE':'recovered-private'}
    s.api.delete_service(cluster='app', service='workers', force=True)
    wait(s.api, task['taskArn'], 'STOPPED'); empty(s.owner)
