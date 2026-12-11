import json
import os
import sqlite3
import time
from test_rds_rotation import credentials, wait_rotation
from test_rds_cluster_credentials import rotate

import pytest
from test_rds import client, error
from test_rds_instances import postgres
from test_discovered_logs import services, until
from test_rds_clusters import sql

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


from test_rds_cluster_credentials import create

@pytest.mark.parametrize('custom_key', [False, True])
def test_managed_credentials_encrypt_real_sql_preserve_ownership_restart_and_delete(emulator, postgres, custom_key):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager'); kms = client(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['Arn'] if custom_key else None
    instance = create(api, **({'MasterUserSecretKmsKeyId': key} if key else {}))
    secret = instance['MasterUserSecret']; arn = secret['SecretArn']
    assert secret['SecretStatus'] == 'active'
    description = secrets.describe_secret(SecretId=arn)
    assert description['OwningService'] == 'rds' and description['Name'].startswith('rds!cluster-')
    if custom_key: assert description['KmsKeyId'] == secret['KmsKeyId']
    else: assert 'KmsKeyId' not in description
    metadata = kms.describe_key(KeyId=secret['KmsKeyId'])['KeyMetadata']
    assert metadata['KeyManager'] == ('CUSTOMER' if custom_key else 'AWS')
    if custom_key: assert metadata['Arn'] == key
    else: assert kms.describe_key(KeyId='alias/aws/secretsmanager')['KeyMetadata']['Arn'] == metadata['Arn']
    value = secrets.get_secret_value(SecretId=arn); credentials = json.loads(value['SecretString'])
    assert credentials['username'] == 'developer'
    password = credentials['password']
    assert len(password) >= 28
    assert sql(postgres, instance, state, "CREATE TABLE items(name text); INSERT INTO items VALUES ('managed data'); SELECT name FROM items;", password=password) == 'managed data'
    assert password not in json.dumps(instance, default=str)
    with sqlite3.connect(state) as db:
        stored = db.execute('SELECT document FROM secret_versions WHERE arn=?', (arn,)).fetchone()[0]
        assert 'KmsCiphertext' in stored and password not in stored and 'SecretString' not in stored
        assert password not in db.execute("SELECT document FROM rds_resources WHERE kind='cluster'").fetchone()[0]
    assert not list(state.with_suffix('.rds').glob('*/bootstrap.sql'))
    assert [s['ARN'] for s in secrets.list_secrets(Filters=[{'Key':'owning-service','Values':['rds']}])['SecretList']] == [arn]
    for operation, arguments in [
        (secrets.put_secret_value, {'SecretString':'wrong'}),
        (secrets.update_secret, {'SecretString':'wrong'}),
        (secrets.delete_secret, {'ForceDeleteWithoutRecovery':True}),
        (secrets.update_secret_version_stage, {'VersionStage':'AWSCURRENT','RemoveFromVersionId':value['VersionId']}),
    ]:
        error('InvalidRequestException', operation, SecretId=arn, **arguments)
    error('InvalidParameterValue', api.modify_db_cluster, DBClusterIdentifier='managed', MasterUserPassword='must-not-apply', ApplyImmediately=True)
    assert api.modify_db_cluster(DBClusterIdentifier='managed', ManageMasterUserPassword=True, ApplyImmediately=True)['DBCluster']['MasterUserSecret'] == secret
    # Existing cluster credentials keep their original key even when the creation-only field is resent.
    for key_reference in [secret['KmsKeyId'], 'ignored-key']:
        assert api.modify_db_cluster(DBClusterIdentifier='managed', ManageMasterUserPassword=True,
            MasterUserSecretKmsKeyId=key_reference, ApplyImmediately=True)['DBCluster']['MasterUserSecret'] == secret
    assert secrets.get_secret_value(SecretId=arn)['SecretString'] == value['SecretString']
    for isolated in [client(endpoint, 'secretsmanager', account='111222333444'), client(endpoint, 'secretsmanager', region='eu-west-1')]:
        error('ResourceNotFoundException', isolated.get_secret_value, SecretId=arn)
    process.kill(); process.wait(timeout=15); emulator()
    assert api.describe_db_clusters()['DBClusters'][0]['MasterUserSecret'] == secret
    assert secrets.get_secret_value(SecretId=arn)['SecretString'] == value['SecretString']
    assert sql(postgres, instance, state, 'SELECT name FROM items;', password=password) == 'managed data'
    api.delete_db_cluster(DBClusterIdentifier='managed', SkipFinalSnapshot=True)
    error('ResourceNotFoundException', secrets.get_secret_value, SecretId=arn)
    assert not secrets.list_secrets()['SecretList']
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM secret_versions').fetchone()[0] == 0


def test_managed_credential_creation_rolls_back_with_instance(emulator, postgres):
    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager'); kms = client(endpoint, 'kms')
    error('InvalidParameterValue', create, api=api, MasterUserPassword='conflicting-password')
    key = kms.create_key()['KeyMetadata']['KeyId']; kms.disable_key(KeyId=key)
    aliases = kms.list_aliases()['Aliases']
    error('EncryptionFailure', create, api=api, MasterUserSecretKmsKeyId=key)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_rds_creation BEFORE INSERT ON rds_resources WHEN NEW.kind='cluster' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', create, api=api)
    assert not api.describe_db_clusters()['DBClusters']
    assert not secrets.list_secrets()['SecretList']
    assert kms.list_aliases()['Aliases'] == aliases
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM secret_versions').fetchone()[0] == 0
        db.execute('DROP TRIGGER fail_rds_creation')
    instance = create(api)
    assert instance['MasterUserSecret']['SecretStatus'] == 'active'
    api.delete_db_cluster(DBClusterIdentifier='managed', SkipFinalSnapshot=True)


def test_managed_credentials_survive_removing_secret_modules_and_cleanup(emulator, postgres):
    reduced = os.environ.get('AWS_MOCK_RDS_ONLY_BINARY')
    if not reduced: pytest.skip('Set AWS_MOCK_RDS_ONLY_BINARY for service-removal coverage')
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager')
    instance = create(api); arn = instance['MasterUserSecret']['SecretArn']
    password = json.loads(secrets.get_secret_value(SecretId=arn)['SecretString'])['password']
    sql(postgres, instance, state, 'CREATE TABLE items(id integer); INSERT INTO items VALUES (1);', password=password)
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator(executable=reduced)
    assert sql(postgres, instance, state, 'SELECT id FROM items;', password=password) == '1'
    error('NotImplemented', create, api=api, name='second')
    api.delete_db_cluster(DBClusterIdentifier='managed', SkipFinalSnapshot=True)
    process.kill(); process.wait(timeout=15); emulator()
    assert not secrets.list_secrets()['SecretList']
    assert not api.describe_db_clusters()['DBClusters']


def test_managed_credential_deletion_recovers_after_failed_commit(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager')
    instance = create(api); arn = instance['MasterUserSecret']['SecretArn']
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_secret_deletion BEFORE DELETE ON secrets BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', api.delete_db_cluster, DBClusterIdentifier='managed', SkipFinalSnapshot=True)
    assert api.describe_db_clusters()['DBClusters'][0]['Status'] == 'deleting'
    assert secrets.describe_secret(SecretId=arn)['OwningService'] == 'rds'
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER fail_secret_deletion')
    process.kill(); process.wait(timeout=15); emulator()
    assert not api.describe_db_clusters()['DBClusters']
    assert not secrets.list_secrets()['SecretList']
    assert not list(state.with_suffix('.rds').glob('*/pgdata'))

@pytest.mark.parametrize('disabled_during_restart', [False, True])
def test_rotation_commit_failure_recovers_same_pending_credential_after_crash(emulator, postgres, disabled_during_restart):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager')
    kms = client(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['Arn']
    instance = create(api, MasterUserSecretKmsKeyId=key); arn = instance['MasterUserSecret']['SecretArn']
    first, old = credentials(secrets, arn)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_finish BEFORE UPDATE ON rds_resources WHEN json_extract(OLD.document,'$.Local.PendingSecretVersion') IS NOT NULL AND json_extract(NEW.document,'$.Local.PendingSecretVersion') IS NULL BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', rotate, api=api)
    pending, password = credentials(secrets, arn, VersionStage='AWSPENDING')
    assert credentials(secrets, arn) == (first, old)
    assert api.describe_db_clusters()['DBClusters'][0]['MasterUserSecret']['SecretStatus'] == 'rotating'
    assert sql(postgres, instance, state, 'SELECT 1;', password=password) == '1'
    if disabled_during_restart: kms.disable_key(KeyId=key)
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER fail_finish')
        stored = db.execute('SELECT document FROM secret_versions WHERE arn=?',(arn,)).fetchall()
        assert all(password not in row[0] and old not in row[0] for row in stored)
    emulator()
    if disabled_during_restart:
        assert api.describe_db_clusters()['DBClusters'][0]['MasterUserSecret']['SecretStatus'] == 'rotating'
        kms.enable_key(KeyId=key)
        assert wait_rotation(secrets, arn, first) == (pending, password)
    assert credentials(secrets, arn) == (pending, password)
    assert credentials(secrets, arn, VersionStage='AWSPREVIOUS') == (first, old)
    assert api.describe_db_clusters()['DBClusters'][0]['MasterUserSecret']['SecretStatus'] == 'active'
    assert sql(postgres, instance, state, 'SELECT 1;', password=password) == '1'
    assert 'password authentication failed' in sql(postgres, instance, state, 'SELECT 1;', password=old, success=False)
    api.delete_db_cluster(DBClusterIdentifier='managed', SkipFinalSnapshot=True)



@pytest.mark.parametrize('independent',[False,True])
def test_managed_snapshot_restore_final_backup_and_member_passwords(emulator,services,postgres,independent):
    from test_rds_cluster_credentials import owners, released
    from test_rds_cluster_snapshots import snapshot, restore
    from test_rds_cluster_final_snapshot import wait_deleted
    from test_discovered_logs import until
    from test_rds_instances import sql as member_sql
    if independent:
        (_,api,state),(_,secrets,_),_=owners(services,postgres)
    else:
        _,endpoint,state=emulator('--postgres-bin',str(postgres));api=client(endpoint);secrets=client(endpoint,'secretsmanager')
    source=create(api);arn=source['MasterUserSecret']['SecretArn'];_,password=credentials(secrets,arn)
    member=api.create_db_instance(DBInstanceIdentifier='member',DBClusterIdentifier='managed',Engine='aurora-postgresql',DBInstanceClass='db.t3.medium')['DBInstance']
    assert member_sql(postgres,member,state,'SELECT 42',password=password)=='42'
    sql(postgres,source,state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES ('backup')",password=password)
    snapshot(api,source='managed')
    # These fields are absent from the SDK restore model; reject raw Query callers too.
    for field, value in [('ManageMasterUserPassword', 'true'), ('MasterUserSecretKmsKeyId', 'unused-key')]:
        def inject(params, **kwargs): params['body'][field] = value
        api.meta.events.register('before-call.rds.RestoreDBClusterFromSnapshot', inject)
        try:
            error('InvalidParameterValue', api.restore_db_cluster_from_snapshot,
                DBClusterIdentifier='invalid', SnapshotIdentifier='backup', Engine='aurora-postgresql')
        finally:
            api.meta.events.unregister('before-call.rds.RestoreDBClusterFromSnapshot', inject)
    restored=restore(api)
    assert 'MasterUserSecret' not in restored
    assert sql(postgres,restored,state,'SELECT value FROM saved',password=password)=='backup'
    restored=api.modify_db_cluster(DBClusterIdentifier='restored',ManageMasterUserPassword=True,ApplyImmediately=True)['DBCluster']
    new_arn=restored['MasterUserSecret']['SecretArn'];assert new_arn!=arn
    _,new_password=credentials(secrets,new_arn)
    assert new_password!=password and sql(postgres,restored,state,'SELECT value FROM saved',password=new_password)=='backup'
    api.delete_db_instance(DBInstanceIdentifier='member',SkipFinalSnapshot=True)
    api.delete_db_cluster(DBClusterIdentifier='managed',FinalDBSnapshotIdentifier='final')
    wait_deleted(api,'managed');until(lambda:len(secrets.list_secrets()['SecretList'])==1)
    assert credentials(secrets,new_arn)[1]==new_password
    final=restore(api,name='final-restored',source='final')
    assert 'MasterUserSecret' not in final
    assert sql(postgres,final,state,'SELECT value FROM saved',password=password)=='backup'
    for name in ['restored','final-restored']:api.delete_db_cluster(DBClusterIdentifier=name,SkipFinalSnapshot=True)
    for name in ['backup','final']:api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier=name)
    until(lambda:released(secrets))


def test_local_enable_disable_and_due_rotation_waits_for_start(emulator, postgres):
    from test_rds_clusters import create as unmanaged
    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager'); kms = client(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['Arn']
    cluster = unmanaged(api, name='managed')
    cluster = api.modify_db_cluster(DBClusterIdentifier='managed', ManageMasterUserPassword=True,
        MasterUserSecretKmsKeyId=key, ApplyImmediately=True)['DBCluster']
    arn = cluster['MasterUserSecret']['SecretArn']; first, password = credentials(secrets, arn)
    sql(postgres, cluster, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES ('preserved')", password=password)
    api.stop_db_cluster(DBClusterIdentifier='managed')
    with sqlite3.connect(state) as db:
        db.execute("UPDATE secrets SET document=json_set(document,'$.NextRotationDate',0) WHERE arn=?", (arn,))
    time.sleep(5.5)
    assert credentials(secrets, arn) == (first, password)
    error('InvalidDBClusterStateFault', rotate, api=api)
    kms.disable_key(KeyId=key)
    api.start_db_cluster(DBClusterIdentifier='managed')
    error('EncryptionFailure', rotate, api=api)
    assert sql(postgres, cluster, state, 'SELECT value FROM saved', password=password) == 'preserved'
    kms.enable_key(KeyId=key)
    version, rotated = wait_rotation(secrets, arn, first)
    assert version != first and rotated != password
    assert sql(postgres, cluster, state, 'SELECT value FROM saved', password=rotated) == 'preserved'
    changed = api.modify_db_cluster(DBClusterIdentifier='managed', ManageMasterUserPassword=False,
        MasterUserPassword='caller-managed-password', ApplyImmediately=True)['DBCluster']
    assert 'MasterUserSecret' not in changed
    assert not secrets.list_secrets()['SecretList']
    assert sql(postgres, cluster, state, 'SELECT value FROM saved', password='caller-managed-password') == 'preserved'
    assert 'password authentication failed' in sql(postgres, cluster, state, 'SELECT 1', password=rotated, success=False)
    api.delete_db_cluster(DBClusterIdentifier='managed', SkipFinalSnapshot=True)


@pytest.mark.parametrize('independent', [False, True])
def test_published_credentials_are_ready_on_aurora_readers(emulator, services, postgres, independent):
    from test_rds_cluster_credentials import owners
    from test_rds_members import create as member
    from test_rds_instances import sql as member_sql
    if independent:
        (_, api, state), (_, secrets, _), _ = owners(services, postgres)
    else:
        _, endpoint, state = emulator('--postgres-bin', str(postgres))
        api, secrets = client(endpoint), client(endpoint, 'secretsmanager')
    cluster = create(api)
    member(api, 'writer', cluster='managed')
    reader = member(api, 'reader', cluster='managed')
    observer = member(api, 'observer', cluster='managed')
    secret = cluster['MasterUserSecret']['SecretArn']
    # Pause native replay to prove AWSCURRENT is not published ahead of readers.
    from concurrent.futures import ThreadPoolExecutor
    import subprocess
    previous = credentials(secrets, secret)
    port = member_sql(postgres, reader, state, 'SELECT inet_server_port()', password=previous[1])
    reader_data = next(path for path in state.with_suffix('.rds').glob('*/reader-*/pgdata')
                       if (path/'postmaster.pid').read_text().splitlines()[3] == port)
    def admin(statement):
        subprocess.run([str(postgres / 'psql'), '-XqAt', '--set=ON_ERROR_STOP=1',
                        '--host=/proc/self/cwd', '--port='+port, '--username=rdsadmin',
                        '--dbname=postgres', '--command='+statement], cwd=reader_data,
                       check=True, capture_output=True, timeout=5)
    admin('SELECT pg_wal_replay_pause()')
    with ThreadPoolExecutor(max_workers=1) as pool:
        rotation = pool.submit(rotate, api)
        try:
            def pending():
                assert not rotation.done(), 'Rotation completed before reader replay'
                return any('AWSPENDING' in stages for stages in secrets.describe_secret(SecretId=secret)['VersionIdsToStages'].values())
            until(pending, timeout=5)
            assert credentials(secrets, secret) == previous
        finally:
            admin('SELECT pg_wal_replay_resume()')
        rotation.result(timeout=15)
    for _ in range(3):
        previous, old = credentials(secrets, secret)
        rotate(api)
        current, password = credentials(secrets, secret)
        assert current != previous and password != old
        for node in [reader, observer]:
            assert member_sql(postgres, node, state, 'SELECT pg_is_in_recovery()', password=password) == 't'
            assert 'password authentication failed' in member_sql(postgres, node, state, 'SELECT 1', password=old, success=False)
    api.failover_db_cluster(DBClusterIdentifier='managed', TargetDBInstanceIdentifier='reader')
    assert member_sql(postgres, reader, state, 'SELECT pg_is_in_recovery()', password=password) == 'f'
    rotate(api)
    _, password = credentials(secrets, secret)
    for node in [reader, observer]:
        assert member_sql(postgres, node, state, 'SELECT 42', password=password) == '42'
    api.modify_db_cluster(DBClusterIdentifier='managed', ManageMasterUserPassword=False,
                          MasterUserPassword='manually-managed-password', ApplyImmediately=True)
    for node in [reader, observer]:
        assert member_sql(postgres, node, state, 'SELECT 42', password='manually-managed-password') == '42'
    error('ResourceNotFoundException', secrets.get_secret_value, SecretId=secret)
    for name in ['observer', 'reader', 'writer']:
        api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='managed', SkipFinalSnapshot=True)
