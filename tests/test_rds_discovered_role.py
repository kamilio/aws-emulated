"""Independent IAM references protect service roles used by real PostgreSQL databases."""
import json
import os
import sqlite3
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
import requests

from test_discovered_logs import services, until
from test_iam_service_linked import client, delete, error
from test_rds_instances import postgres, create, sql
from test_rds_discovered_credentials import intercepted, document
from test_rds_discovered_network import count
from test_service_discovery import publish

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')
ROLE = 'AWSServiceRoleForRDS'


def owners(services, postgres, **scope):
    ip, ie, state = services('iam')
    rp, re, database = services('rds', '--postgres-bin', str(postgres))
    return (ip, client(ie, **scope), state), (rp, client(re, 'rds', **scope), database)


def remove(api, name='application'):
    api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)


def usage(iam, instances):
    result = delete(iam, ROLE)[1]
    assert result['Status'] == 'FAILED', result
    expected = {}
    for instance in instances:
        arn = instance['DBInstanceArn']
        expected.setdefault(arn.split(':')[3], []).append(arn)
    assert result['Reason']['RoleUsageList'] == [dict(Region=region, Resources=sorted(arns)) for region, arns in sorted(expected.items())]


@pytest.mark.parametrize('account,region', [('000000000000', 'us-east-1'), ('111122223333', 'cn-north-1'), ('444455556666', 'us-gov-west-1')])
def test_native_sql_scope_restart_and_deletion_guard(services, postgres, account, region):
    (ip, iam, state), (rp, api, database) = owners(services, postgres, account=account, region=region)
    instance = create(api)
    role = iam.get_role(RoleName=ROLE)['Role']
    assert document(database)['Local']['ServiceRoleId'] == role['RoleId']
    assert document(database)['Local']['ServiceRoleArn'] == role['Arn']
    assert sql(postgres, instance, database, "CREATE TABLE saved(value text); INSERT INTO saved VALUES ('kept');") == ''
    usage(iam, [instance])
    error('NoSuchEntity', client(iam.meta.endpoint_url, account='999999999999', region=region).get_role, RoleName=ROLE)
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='iam_resources'").fetchone()
    with sqlite3.connect(state) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='rds_resources'").fetchone()
    for process, service in [(ip, 'iam'), (rp, 'rds')]:
        process.kill(); process.wait(timeout=15)
        services(service, *(['--postgres-bin', str(postgres)] if service == 'rds' else []))
    assert iam.get_role(RoleName=ROLE)['Role']['RoleId'] == role['RoleId']
    assert sql(postgres, instance, database, 'SELECT value FROM saved;') == 'kept'
    usage(iam, [instance])
    remove(api)
    until(lambda: count(database, 'rds_roles') == 0)
    assert delete(iam, ROLE)[1]['Status'] == 'SUCCEEDED'


def test_explicit_role_shared_across_regions_and_snapshot_restores(services, postgres):
    (_, iam, state), (_, api, database) = owners(services, postgres)
    role = iam.create_service_linked_role(AWSServiceName='rds.amazonaws.com')['Role']
    first = create(api)
    sql(postgres, first, database, "CREATE TABLE saved(value text); INSERT INTO saved VALUES ('snapshot');")
    api.create_db_snapshot(DBSnapshotIdentifier='backup', DBInstanceIdentifier='application')
    restored = api.restore_db_instance_from_db_snapshot(DBInstanceIdentifier='restored', DBSnapshotIdentifier='backup')['DBInstance']
    until(lambda: api.describe_db_instances(DBInstanceIdentifier='restored')['DBInstances'][0]['DBInstanceStatus'] == 'available')
    assert sql(postgres, restored, database, 'SELECT value FROM saved;') == 'snapshot'
    other = client(api.meta.endpoint_url, 'rds', region='eu-west-1')
    second = create(other)
    assert iam.get_role(RoleName=ROLE)['Role']['RoleId'] == role['RoleId']
    usage(iam, [first, restored, second])
    remove(api); remove(other)
    until(lambda: count(database, 'rds_roles') == 1)
    usage(iam, [restored])
    remove(api, 'restored'); api.delete_db_snapshot(DBSnapshotIdentifier='backup')
    until(lambda: count(database, 'rds_roles') == 0)
    assert delete(iam, ROLE)[1]['Status'] == 'SUCCEEDED'


@pytest.mark.parametrize('failure', ['source', 'destination', 'collision'])
def test_rejected_admission_rolls_back_and_releases_reference(services, postgres, failure):
    (_, iam, state), (_, api, database) = owners(services, postgres)
    if failure == 'collision':
        trust = json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'Service':'rds.amazonaws.com'},'Action':'sts:AssumeRole'}]})
        ordinary = iam.create_role(RoleName=ROLE, Path='/aws-service-role/rds.amazonaws.com/', AssumeRolePolicyDocument=trust)['Role']
    else:
        path = database if failure == 'source' else state
        trigger = "ON rds_resources WHEN NEW.kind='db'" if failure == 'source' else 'ON iam_rds_roles WHEN NEW.released=0'
        with sqlite3.connect(path) as db:
            db.execute(f"CREATE TRIGGER reject_admission BEFORE INSERT {trigger} BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InvalidInput' if failure == 'collision' else 'InternalError', create, api=api)
    assert not api.describe_db_instances()['DBInstances']
    until(lambda: count(database, 'rds_roles') == 0)
    assert count(state, 'iam_rds_roles', 'released=0') == 0
    if failure == 'destination':
        assert iam.list_roles()['Roles'] == []
    elif failure == 'collision':
        assert iam.get_role(RoleName=ROLE)['Role']['RoleId'] == ordinary['RoleId']
        iam.delete_role(RoleName=ROLE)
    else:
        assert delete(iam, ROLE)[1]['Status'] == 'SUCCEEDED'
    if failure != 'collision':
        with sqlite3.connect(path) as db: db.execute('DROP TRIGGER reject_admission')
    instance = create(api)
    assert sql(postgres, instance, database, 'SELECT 42;') == '42'
    remove(api)


def test_owner_outage_preserves_sql_and_defers_cleanup(services, postgres):
    (ip, iam, state), (rp, api, database) = owners(services, postgres)
    instance = create(api)
    ip.kill(); ip.wait(timeout=15)
    rp.kill(); rp.wait(timeout=15); services('rds', '--postgres-bin', str(postgres))
    assert sql(postgres, instance, database, 'SELECT 42;') == '42'
    remove(api)
    assert api.describe_db_instances()['DBInstances'] == []
    assert count(database, 'rds_roles') == 1
    services('iam')
    until(lambda: count(database, 'rds_roles') == 0)
    assert delete(iam, ROLE)[1]['Status'] == 'SUCCEEDED'


@pytest.mark.parametrize('action', ['AcquireRdsServiceRole', 'ReleaseRdsServiceRole'])
def test_wrong_acknowledgement_keeps_cleanup_intent(services, postgres, tmp_path, action):
    (_, iam, state), (_, api, database) = owners(services, postgres)
    if action.startswith('Release'): create(api)
    with intercepted(services, tmp_path, action, service='iam'):
        if action.startswith('Acquire'):
            error('InternalError', create, api=api)
            assert not api.describe_db_instances()['DBInstances']
        else:
            remove(api)
            until(lambda: count(state, 'iam_rds_roles', 'released=1') == 1)
            assert count(database, 'rds_roles') == 1
    until(lambda: count(database, 'rds_roles') == 0)
    assert delete(iam, ROLE)[1]['Status'] == 'SUCCEEDED'


@pytest.mark.parametrize('mode', ['before', 'delay'])
def test_crash_fences_delayed_acquisition(services, postgres, tmp_path, mode):
    (_, iam, state), (rp, api, database) = owners(services, postgres)
    with intercepted(services, tmp_path, 'AcquireRdsServiceRole', mode, 'iam') as (accepted, release), ThreadPoolExecutor() as pool:
        pending = pool.submit(create, api)
        assert accepted.wait(10)
        rp.kill(); rp.wait(timeout=15)
        publish(tmp_path, services.endpoints)
        services('rds', '--postgres-bin', str(postgres))
        until(lambda: count(database, 'rds_roles') == 0)
        release.set()
        with pytest.raises(Exception): pending.result(timeout=15)
    assert api.describe_db_instances()['DBInstances'] == []
    assert count(state, 'iam_rds_roles', 'released=0') == 0
    if mode == 'before': assert iam.list_roles()['Roles'] == []
    else: assert delete(iam, ROLE)[1]['Status'] == 'SUCCEEDED'


def test_introducing_independent_iam_adopts_existing_database(services, postgres):
    rp, endpoint, database = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint, 'rds'); instance = create(api)
    assert 'ServiceRoleToken' not in document(database)['Local']
    _, endpoint, state = services('iam'); iam = client(endpoint)
    until(lambda: 'ServiceRoleId' in document(database)['Local'])
    assert api.describe_db_instances()['DBInstances'][0]['Endpoint'] == instance['Endpoint']
    assert sql(postgres, instance, database, 'SELECT 42;') == '42'
    usage(iam, [instance]); remove(api)
    until(lambda: count(database, 'rds_roles') == 0)
    assert delete(iam, ROLE)[1]['Status'] == 'SUCCEEDED'


def ipc(endpoint, action, body, account='000000000000', region='us-east-1'):
    return requests.post(endpoint, json=body, headers={'x-amz-target':'AwsEmulatedIam.' + action, 'authorization':f'AWS4-HMAC-SHA256 Credential={account}/20261203/{region}/iam/aws4_request, SignedHeaders=host;x-amz-date, Signature=local'}, timeout=10)


def test_receipt_replay_scope_and_release_fencing(services):
    _, endpoint, state = services('iam'); iam = client(endpoint)
    token = str(uuid.uuid4()); request = dict(Token=token, Owner='arn:aws:rds:us-east-1:000000000000:db:app')
    first = ipc(endpoint, 'AcquireRdsServiceRole', request)
    assert first.status_code == 200, first.text
    assert ipc(endpoint, 'AcquireRdsServiceRole', request).json() == first.json()
    assert ipc(endpoint, 'AcquireRdsServiceRole', dict(request, Owner=request['Owner']+'-other')).status_code == 400
    for scope in [dict(account='111111111111'), dict(region='eu-west-1')]:
        assert ipc(endpoint, 'AcquireRdsServiceRole', request, **scope).status_code == 400
        assert ipc(endpoint, 'ReleaseRdsServiceRole', dict(Token=token), **scope).status_code == 200
    assert delete(iam, ROLE)[1]['Status'] == 'FAILED'
    assert ipc(endpoint, 'ReleaseRdsServiceRole', dict(Token=token)).status_code == 200
    assert ipc(endpoint, 'AcquireRdsServiceRole', request).status_code == 400
    assert delete(iam, ROLE)[1]['Status'] == 'SUCCEEDED'
    replacement = iam.create_service_linked_role(AWSServiceName='rds.amazonaws.com')['Role']
    assert replacement['RoleId'] != first.json()['RoleId']
    assert ipc(endpoint, 'ReleaseRdsServiceRole', dict(Token=token)).status_code == 200
    assert iam.get_role(RoleName=ROLE)['Role']['RoleId'] == replacement['RoleId']
    late = dict(request, Token=str(uuid.uuid4()))
    assert ipc(endpoint, 'ReleaseRdsServiceRole', dict(Token=late['Token'])).status_code == 200
    assert ipc(endpoint, 'AcquireRdsServiceRole', late).status_code == 400
    assert delete(iam, ROLE)[1]['Status'] == 'SUCCEEDED'


@pytest.mark.parametrize('initial_local', [False, True])
def test_module_changes_preserve_role_owner(emulator, services, postgres, tmp_path, initial_local):
    _, endpoint, state = services('iam'); remote = client(endpoint)
    full = os.environ['AWS_MOCK_RDS_ROLE_COMBINED_BINARY']
    only = os.environ['AWS_MOCK_RDS_BINARY']
    process, endpoint, database = emulator('--postgres-bin', str(postgres), '--service-endpoints', str(tmp_path/'endpoints.json'), executable=full if initial_local else only)
    api = client(endpoint, 'rds'); instance = create(api)
    local = client(endpoint)
    owner = local if initial_local else remote
    role = owner.get_role(RoleName=ROLE)['Role']
    if initial_local:
        assert remote.list_roles()['Roles'] == []
    else:
        assert document(database)['Local']['ServiceRoleId'] == role['RoleId']
    process.kill(); process.wait(timeout=15)
    emulator(executable=only if initial_local else full)
    assert sql(postgres, instance, database, 'SELECT 42;') == '42'
    if initial_local:
        second = create(api, name='second')
        assert 'ServiceRoleToken' not in document(database)['Local']
        assert remote.list_roles()['Roles'] == []
        emulator.stop(); emulator(executable=full)
        usage(local, [instance, second])
        remove(api, 'second')
    else:
        assert local.list_roles()['Roles'] == []
        unrelated = local.create_service_linked_role(AWSServiceName='rds.amazonaws.com')['Role']
        assert unrelated['RoleId'] != role['RoleId']
        assert delete(local, ROLE)[1]['Status'] == 'SUCCEEDED'
        usage(remote, [instance])
    remove(api)
    until(lambda: count(database, 'rds_roles') == 0)
    assert delete(owner, ROLE)[1]['Status'] == 'SUCCEEDED'


@pytest.mark.parametrize('failure', ['collision', 'source'])
def test_local_managed_credentials_commit_only_after_remote_iam_admission(emulator, services, postgres, tmp_path, failure):
    from test_rds_managed_password import create as managed
    from test_rds_rotation import credentials
    _, endpoint, state = services('iam'); iam = client(endpoint)
    process, endpoint, database = emulator('--postgres-bin', str(postgres), '--service-endpoints', str(tmp_path/'endpoints.json'), executable=os.environ['AWS_MOCK_RDS_LOCAL_CREDENTIALS_BINARY'])
    api = client(endpoint, 'rds'); secrets = client(endpoint, 'secretsmanager')
    if failure == 'collision':
        iam.create_role(RoleName=ROLE, AssumeRolePolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'Service':'rds.amazonaws.com'},'Action':'sts:AssumeRole'}]}))
    else:
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER reject_db BEFORE INSERT ON rds_resources WHEN NEW.kind='db' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InvalidInput' if failure == 'collision' else 'InternalError', managed, api=api)
    assert secrets.list_secrets()['SecretList'] == []
    assert count(database, 'secret_versions') == 0
    assert api.describe_db_instances()['DBInstances'] == []
    until(lambda: count(database, 'rds_roles') == 0)
    if failure == 'collision': iam.delete_role(RoleName=ROLE)
    else:
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_db')
    instance = managed(api)
    _, password = credentials(secrets, instance['MasterUserSecret']['SecretArn'])
    assert sql(postgres, instance, database, 'SELECT 42;', password=password) == '42'
    usage(iam, [instance])
    remove(api, 'managed')
    until(lambda: count(database, 'rds_roles') == 0)
    assert secrets.list_secrets()['SecretList'] == []
    assert delete(iam, ROLE)[1]['Status'] == 'SUCCEEDED'


def test_interrupted_adoption_retries_same_reference_after_restart(emulator, services, postgres, tmp_path):
    publish(tmp_path, {})
    rp, endpoint, database = emulator('--postgres-bin', str(postgres), '--service-endpoints', str(tmp_path/'endpoints.json'), executable=os.environ['AWS_MOCK_RDS_BINARY'])
    api = client(endpoint, 'rds'); instance = create(api)
    rp.kill(); rp.wait(timeout=15)
    _, endpoint, state = services('iam'); iam = client(endpoint)
    with intercepted(services, tmp_path, 'AcquireRdsServiceRole', service='iam') as (accepted, release):
        rp, _, _ = emulator(executable=os.environ['AWS_MOCK_RDS_BINARY'])
        assert accepted.wait(10)
        until(lambda: 'ServiceRoleToken' in document(database)['Local'])
        token = document(database)['Local']['ServiceRoleToken']
        assert 'ServiceRoleId' not in document(database)['Local']
        assert count(database, 'rds_roles') == 1
        assert sql(postgres, instance, database, 'SELECT 42;') == '42'
        rp.kill(); rp.wait(timeout=15)
    emulator(executable=os.environ['AWS_MOCK_RDS_BINARY'])
    until(lambda: 'ServiceRoleId' in document(database)['Local'])
    assert document(database)['Local']['ServiceRoleToken'] == token
    assert count(state, 'iam_rds_roles', 'released=0') == 1
    usage(iam, [instance]); remove(api)
    until(lambda: count(database, 'rds_roles') == 0)
    assert delete(iam, ROLE)[1]['Status'] == 'SUCCEEDED'


def test_account_role_collision_does_not_starve_other_adoptions(services,postgres):
    rp,re,database=services('rds','--postgres-bin',str(postgres))
    apis=[client(re,'rds',account=a) for a in ['111111111111','222222222222']]
    instances=[create(api) for api in apis]
    for instance in instances:sql(postgres,instance,database,"CREATE TABLE saved(value text); INSERT INTO saved VALUES ('isolated');")
    rp.kill();rp.wait(timeout=15);_,ie,state=services('iam')
    bad=client(ie,account='111111111111');good=client(ie,account='222222222222')
    bad.create_role(RoleName=ROLE,AssumeRolePolicyDocument='{"Version":"2012-10-17","Statement":[]}')
    services('rds','--postgres-bin',str(postgres))
    until(lambda:count(state,'iam_rds_roles',"account='222222222222' AND released=0")==1,timeout=4)
    usage(good,[instances[1]])
    assert count(state,'iam_rds_roles',"account='111111111111' AND released=0")==0
    for api,instance in zip(apis,instances):
        assert sql(postgres,instance,database,'SELECT value FROM saved;')=='isolated';remove(api)
    until(lambda:count(database,'rds_roles')==0)
    assert delete(good,ROLE)[1]['Status']=='SUCCEEDED';bad.delete_role(RoleName=ROLE)
