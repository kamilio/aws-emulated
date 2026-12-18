"""Native MySQL SQL and TLS through ordinary RDS and proxy endpoints."""
import os
import json
import sqlite3
import select
import shutil
import subprocess
import time
from datetime import datetime, timedelta, timezone

import pytest
import boto3
import requests
from botocore.config import Config

from test_rds import error, client as aws_client
from test_discovered_logs import services, events
from test_discovered_logs import until

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL 8 and client tools')
PASSWORD = "local'pass\\word1"


def client(endpoint):
    return boto3.client('rds', endpoint_url=endpoint, region_name='us-east-1',
        aws_access_key_id='test', aws_secret_access_key='test',
        config=Config(retries={'max_attempts':0},read_timeout=60))


@pytest.fixture
def mysql():
    server = os.environ.get('AWS_MOCK_MYSQL_SERVER', shutil.which('mysqld'))
    client = os.environ.get('AWS_MOCK_MYSQL_CLIENT', shutil.which('mysql'))
    if not server or not client: pytest.skip('Install MySQL 8 and client tools manually')
    return server, client


def create(api, **kwargs):
    return api.create_db_instance(**(dict(DBInstanceIdentifier='application', Engine='mysql', DBInstanceClass='db.t3.micro',
        MasterUsername='developer', MasterUserPassword=PASSWORD, DBName='app', AllocatedStorage=20,
        BackupRetentionPeriod=0) | kwargs))['DBInstance']


def sql(mysql, state, address, query, *, password=PASSWORD, tls='VERIFY_IDENTITY', success=True, database='app'):
    result = subprocess.run([mysql[1], '--no-defaults', '--batch', '--raw', '--skip-column-names',
        '--protocol=TCP', '--host='+address['Address'], '--port='+str(address['Port']), '--user=developer',
        '--connect-timeout=3', '--get-server-public-key', '--ssl-mode='+tls, '--ssl-ca='+str(state.with_suffix('.rds')/'ca.crt'), *([database] if database else [])],
        input=query, text=True, capture_output=True, timeout=15,
        env={**os.environ, 'MYSQL_PWD':password, 'MYSQL_TEST_LOGIN_FILE':'/dev/null'})
    assert (result.returncode == 0) == success, result.stderr
    return result.stdout.strip() if success else result.stderr


def proxy_subnets(endpoint):
    if 'ec2' not in requests.get(endpoint + '/health', timeout=5).json()['services']:
        return ['subnet-one', 'subnet-two']
    ec2 = aws_client(endpoint, 'ec2')
    vpc = ec2.create_vpc(CidrBlock='10.93.0.0/16')['Vpc']['VpcId']
    return [ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.93.{index}.0/24',
        AvailabilityZone=f'us-east-1{zone}')['Subnet']['SubnetId'] for index, zone in enumerate(['a', 'b'])]


def test_instance_and_proxy_tls_sql_restart_and_removal(emulator, mysql):
    process, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = client(endpoint)
    subnets = proxy_subnets(endpoint)
    db = create(api)
    assert db['Engine'] == 'mysql' and db['Endpoint']['Port'] == 3306
    assert sql(mysql,state,db['Endpoint'],'SELECT current_user(),database()') == 'developer@%\tapp'
    sql(mysql,state,db['Endpoint'],'CREATE TABLE jobs(id INT PRIMARY KEY,body JSON); INSERT INTO jobs VALUES(1,JSON_OBJECT("done",false))')
    assert 'Access denied' in sql(mysql,state,db['Endpoint'],'SELECT 1',password='wrong-password',success=False)
    denied = sql(mysql,state,db['Endpoint'],"SELECT LOAD_FILE('/etc/passwd')")
    assert denied == 'NULL'
    assert 'denied' in sql(mysql,state,db['Endpoint'],'SELECT authentication_string FROM mysql.user',success=False)
    proxy = api.create_db_proxy(DBProxyName='application-proxy', EngineFamily='MYSQL',
        RoleArn='arn:aws:iam::000000000000:role/local-proxy', VpcSubnetIds=subnets, RequireTLS=True,
        Auth=[dict(AuthScheme='SECRETS',SecretArn='arn:aws:secretsmanager:us-east-1:000000000000:secret:local',IAMAuth='DISABLED',
                   ClientPasswordAuthType='MYSQL_CACHING_SHA2_PASSWORD')])['DBProxy']
    api.register_db_proxy_targets(DBProxyName='application-proxy', DBInstanceIdentifiers=['application'])
    address = dict(Address=proxy['Endpoint'],Port=3306)
    api.modify_db_proxy_target_group(DBProxyName='application-proxy',TargetGroupName='default',ConnectionPoolConfig=dict(InitQuery='SET @initialized=42; SELECT 123; SET @second=7'))
    assert sql(mysql,state,address,'SELECT @initialized,@second,@@wait_timeout') == '42\t7\t1800'
    api.modify_db_proxy(DBProxyName='application-proxy',IdleClientTimeout=1)
    assert sql(mysql,state,address,'SELECT SLEEP(2),@@wait_timeout') == '0\t1'
    idle = subprocess.Popen([mysql[1],'--no-defaults','--batch','--skip-column-names','--unbuffered','--skip-reconnect',
        '--protocol=TCP','--host='+address['Address'],'--port=3306','--user=developer','--ssl-mode=VERIFY_IDENTITY',
        '--ssl-ca='+str(state.with_suffix('.rds')/'ca.crt'),'app'],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,
        text=True,env={**os.environ,'MYSQL_PWD':PASSWORD,'MYSQL_TEST_LOGIN_FILE':'/dev/null'})
    try:
        idle.stdin.write('SELECT 1;\n'); idle.stdin.flush()
        assert select.select([idle.stdout],[],[],10)[0] and idle.stdout.readline().strip() == '1'
        time.sleep(2)
        _, failure = idle.communicate('SELECT 2;\n',timeout=10)
        assert idle.returncode != 0 and any(message in failure for message in ['inactivity','gone away','Lost connection'])
    finally:
        if idle.poll() is None: idle.kill(); idle.wait(timeout=5)

    api.modify_db_proxy_target_group(DBProxyName='application-proxy',TargetGroupName='default',ConnectionPoolConfig=dict(InitQuery='SELECT missing_init_table FROM absent_table'))
    assert 'exist' in sql(mysql,state,address,'SELECT 1',success=False)
    api.modify_db_proxy_target_group(DBProxyName='application-proxy',TargetGroupName='default',ConnectionPoolConfig=dict(InitQuery=''))
    assert sql(mysql,state,address,'SELECT COUNT(*) FROM jobs') == '1'
    assert 'requires TLS' in sql(mysql,state,address,'SELECT 1',tls='DISABLED',success=False)
    api.modify_db_proxy(DBProxyName='application-proxy',RequireTLS=False)
    assert sql(mysql,state,address,'SELECT 42',tls='DISABLED') == '42'
    api.modify_db_proxy(DBProxyName='application-proxy',RequireTLS=True)
    process.kill(); process.wait(timeout=15); emulator()
    assert api.describe_db_proxies()['DBProxies'][0]['Endpoint'] == address['Address']
    assert sql(mysql,state,address,'SELECT COUNT(*) FROM jobs') == '1'
    api.stop_db_instance(DBInstanceIdentifier='application')
    assert api.describe_db_proxy_targets(DBProxyName='application-proxy')['Targets'][0]['TargetHealth']['State'] == 'UNAVAILABLE'
    api.start_db_instance(DBInstanceIdentifier='application')
    until(lambda: api.describe_db_proxy_targets(DBProxyName='application-proxy')['Targets'][0]['TargetHealth']['State'] == 'AVAILABLE')
    assert sql(mysql,state,address,'SELECT COUNT(*) FROM jobs') == '1'
    api.delete_db_proxy(DBProxyName='application-proxy')
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)


def test_aurora_mysql_reader_replication_tls_and_snapshot(emulator, mysql):
    _, endpoint, state = emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1])
    api = client(endpoint)
    subnets = proxy_subnets(endpoint)
    cluster = api.create_db_cluster(DBClusterIdentifier='application',Engine='aurora-mysql',
        EngineVersion='8.0.mysql_aurora.3.08.2',MasterUsername='developer',MasterUserPassword=PASSWORD,
        DatabaseName='app',BackupRetentionPeriod=0)['DBCluster']
    assert cluster['EngineVersion'] == '8.0.mysql_aurora.3.08.2'
    for name in ['writer','reader']:
        api.create_db_instance(DBInstanceIdentifier=name,DBClusterIdentifier='application',Engine='aurora-mysql',EngineVersion='8.0',DBInstanceClass='db.r6g.large')
    writer = dict(Address=cluster['Endpoint'],Port=cluster['Port'])
    reader = dict(Address=cluster['ReaderEndpoint'],Port=cluster['Port'])
    sql(mysql,state,writer,'CREATE TABLE jobs(id INT PRIMARY KEY); INSERT INTO jobs VALUES(42)')
    until(lambda: sql(mysql,state,reader,'SELECT COUNT(*) FROM jobs') == '1')
    assert sql(mysql,state,reader,'SELECT @@read_only') == '1'
    assert 'read-only' in sql(mysql,state,reader,'INSERT INTO jobs VALUES(43)',success=False).lower()
    api.create_db_cluster_snapshot(DBClusterIdentifier='application',DBClusterSnapshotIdentifier='saved')
    until(lambda: api.describe_db_cluster_snapshots(DBClusterSnapshotIdentifier='saved')['DBClusterSnapshots'][0]['Status'] == 'available',timeout=60)
    proxy = api.create_db_proxy(DBProxyName='application-proxy',EngineFamily='MYSQL',
        RoleArn='arn:aws:iam::000000000000:role/local-proxy',VpcSubnetIds=subnets,RequireTLS=True,
        Auth=[dict(SecretArn='arn:aws:secretsmanager:us-east-1:000000000000:secret:local',IAMAuth='DISABLED')])['DBProxy']
    api.register_db_proxy_targets(DBProxyName='application-proxy',DBClusterIdentifiers=['application'])
    proxied = dict(Address=proxy['Endpoint'],Port=3306)
    assert sql(mysql,state,proxied,'SELECT id FROM jobs') == '42'

    def check_targets(writer):
        instances = {db['DBInstanceIdentifier']: db for db in api.describe_db_instances()['DBInstances']}
        targets = api.describe_db_proxy_targets(DBProxyName='application-proxy')['Targets']
        members = [target for target in targets if target['Type'] == 'RDS_INSTANCE']
        assert sorted(t['RdsResourceId'] for t in members) == ['reader', 'writer']
        for target in members:
            name = target['RdsResourceId']
            assert target['TrackedClusterId'] == 'application'
            assert target['Role'] == ('READ_WRITE' if name == writer else 'READ_ONLY')
            assert target['TargetArn'] == instances[name]['DBInstanceArn']
            assert target['Endpoint'] == instances[name]['Endpoint']['Address']
            assert target['Port'] == instances[name]['Endpoint']['Port']
            assert target['TargetHealth']['State'] == 'AVAILABLE'

    check_targets('writer')
    readonly = api.create_db_proxy_endpoint(DBProxyName='application-proxy',DBProxyEndpointName='read-only',VpcSubnetIds=subnets,TargetRole='READ_ONLY')['DBProxyEndpoint']
    readonly_address = dict(Address=readonly['Endpoint'],Port=3306)
    assert sql(mysql,state,readonly_address,'SELECT @@read_only,id FROM jobs') == '1\t42'
    api.failover_db_cluster(DBClusterIdentifier='application',TargetDBInstanceIdentifier='reader')
    until(lambda: api.describe_db_clusters(DBClusterIdentifier='application')['DBClusters'][0]['Status'] == 'available',timeout=90)
    check_targets('reader')
    assert sql(mysql,state,proxied,'SELECT id FROM jobs') == '42'
    sql(mysql,state,proxied,'INSERT INTO jobs VALUES(43)')
    until(lambda: sql(mysql,state,reader,'SELECT COUNT(*) FROM jobs') == '2')
    restored = api.restore_db_cluster_from_snapshot(DBClusterIdentifier='restored',SnapshotIdentifier='saved',Engine='aurora-mysql')['DBCluster']
    until(lambda: api.describe_db_clusters(DBClusterIdentifier='restored')['DBClusters'][0]['Status'] == 'available',timeout=60)
    restored_endpoint = dict(Address=restored['Endpoint'],Port=restored['Port'])
    assert sql(mysql,state,restored_endpoint,'SELECT id FROM jobs') == '42'
    api.delete_db_cluster(DBClusterIdentifier='restored',SkipFinalSnapshot=True)
    api.delete_db_proxy(DBProxyName='application-proxy')
    for name in ['reader','writer']: api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


def test_mysql_parameters_password_multiaz_and_point_in_time(emulator, mysql):
    process, endpoint, state = emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1])
    api = client(endpoint)
    api.create_db_parameter_group(DBParameterGroupName='mysql-settings',DBParameterGroupFamily='mysql8.0',Description='Native MySQL settings')
    api.modify_db_parameter_group(DBParameterGroupName='mysql-settings',Parameters=[dict(ParameterName='max_connections',ParameterValue='81',ApplyMethod='immediate')])
    db = create(api,MultiAZ=True,BackupRetentionPeriod=1,DBParameterGroupName='mysql-settings',LicenseModel='general-public-license')
    address = db['Endpoint']
    assert sql(mysql,state,address,'SELECT @@max_connections') == '81'
    sql(mysql,state,address,'CREATE TABLE checkpoints(id INT PRIMARY KEY); INSERT INTO checkpoints VALUES(1)')
    time.sleep(1.1)
    restore_time = datetime.now(timezone.utc).replace(microsecond=0)
    time.sleep(1.1)
    sql(mysql,state,address,'INSERT INTO checkpoints VALUES(2)')
    restored = api.restore_db_instance_to_point_in_time(SourceDBInstanceIdentifier='application',TargetDBInstanceIdentifier='earlier',RestoreTime=restore_time)['DBInstance']
    until(lambda: api.describe_db_instances(DBInstanceIdentifier='earlier')['DBInstances'][0]['DBInstanceStatus'] == 'available',timeout=90)
    assert sql(mysql,state,restored['Endpoint'],'SELECT id FROM checkpoints') == '1'
    api.delete_db_instance(DBInstanceIdentifier='earlier',SkipFinalSnapshot=True)
    api.reboot_db_instance(DBInstanceIdentifier='application',ForceFailover=True)
    until(lambda: api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0]['DBInstanceStatus'] == 'available',timeout=90)
    assert sql(mysql,state,address,'SELECT COUNT(*) FROM checkpoints') == '2'
    replacement = "replacement'password1"
    api.modify_db_instance(DBInstanceIdentifier='application',MasterUserPassword=replacement,ApplyImmediately=True)
    assert sql(mysql,state,address,'SELECT 1',password=replacement) == '1'
    assert 'denied' in sql(mysql,state,address,'SELECT 1',success=False)
    process.kill(); process.wait(timeout=15); emulator()
    assert sql(mysql,state,address,'SELECT COUNT(*) FROM checkpoints',password=replacement) == '2'
    resource_id = db['DbiResourceId']
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True,DeleteAutomatedBackups=False)
    until(lambda: not api.describe_db_instances()['DBInstances'],timeout=90)
    retained = api.describe_db_instance_automated_backups(DbiResourceId=resource_id)['DBInstanceAutomatedBackups'][0]
    assert retained['Status'] == 'retained' and retained['RestoreWindow']['LatestTime'] >= restore_time
    restored = api.restore_db_instance_to_point_in_time(SourceDbiResourceId=resource_id,TargetDBInstanceIdentifier='retained',UseLatestRestorableTime=True)['DBInstance']
    until(lambda: api.describe_db_instances(DBInstanceIdentifier='retained')['DBInstances'][0]['DBInstanceStatus'] == 'available',timeout=90)
    assert sql(mysql,state,restored['Endpoint'],'SELECT COUNT(*) FROM checkpoints',password=replacement) == '2'
    api.delete_db_instance(DBInstanceIdentifier='retained',SkipFinalSnapshot=True)
    api.delete_db_instance_automated_backup(DbiResourceId=resource_id)


def test_mysql_automated_snapshot_restore_and_retained_cleanup(emulator, mysql):
    _, endpoint, state = emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1])
    api = client(endpoint)
    start = datetime.now(timezone.utc) + timedelta(hours=6)
    maintenance = start.strftime('%a:%H:%M').lower()+'-'+(start+timedelta(minutes=30)).strftime('%a:%H:%M').lower()
    source = create(api,EngineVersion='8.0',PreferredMaintenanceWindow=maintenance)
    sql(mysql,state,source['Endpoint'],'CREATE TABLE saved(id INT PRIMARY KEY); INSERT INTO saved VALUES(42)')
    now = datetime.now(timezone.utc)
    window = (now-timedelta(minutes=1)).strftime('%H:%M')+'-'+(now+timedelta(minutes=59)).strftime('%H:%M')
    api.modify_db_instance(DBInstanceIdentifier='application',BackupRetentionPeriod=2,
        PreferredBackupWindow=window,ApplyImmediately=True)

    def snapshots():
        return api.describe_db_snapshots(DBInstanceIdentifier='application',SnapshotType='automated')['DBSnapshots']

    until(lambda: any(snapshot['Status'] == 'available' for snapshot in snapshots()),timeout=90)
    snapshot = next(snapshot for snapshot in snapshots() if snapshot['Status'] == 'available')
    assert snapshot['Engine'] == 'mysql'
    sql(mysql,state,source['Endpoint'],'INSERT INTO saved VALUES(43)')
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True,DeleteAutomatedBackups=False)
    until(lambda: not api.describe_db_instances()['DBInstances'],timeout=90)
    retained = api.describe_db_instance_automated_backups(DbiResourceId=source['DbiResourceId'])['DBInstanceAutomatedBackups'][0]
    assert retained['Status'] == 'retained' and retained['BackupRetentionPeriod'] == 2
    assert snapshot['DBSnapshotIdentifier'] in {row['DBSnapshotIdentifier'] for row in snapshots()}
    restored = api.restore_db_instance_from_db_snapshot(DBInstanceIdentifier='restored',
        DBSnapshotIdentifier=snapshot['DBSnapshotIdentifier'])['DBInstance']
    until(lambda: api.describe_db_instances(DBInstanceIdentifier='restored')['DBInstances'][0]['DBInstanceStatus'] == 'available',timeout=90)
    assert sql(mysql,state,restored['Endpoint'],'SELECT id FROM saved ORDER BY id') == '42'
    api.delete_db_instance(DBInstanceIdentifier='restored',SkipFinalSnapshot=True)
    api.delete_db_instance_automated_backup(DbiResourceId=source['DbiResourceId'])
    until(lambda: not snapshots(),timeout=90)


def test_mysql_managed_credentials_and_error_logs(emulator, mysql):
    _, endpoint, state = emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1])
    api = client(endpoint)
    secrets = aws_client(endpoint,'secretsmanager')
    logs = aws_client(endpoint,'logs')
    db = api.create_db_instance(DBInstanceIdentifier='managed',Engine='mysql',DBInstanceClass='db.t3.micro',
        MasterUsername='developer',ManageMasterUserPassword=True,DBName='app',AllocatedStorage=20,BackupRetentionPeriod=0)['DBInstance']
    arn = db['MasterUserSecret']['SecretArn']
    first = secrets.get_secret_value(SecretId=arn)
    old = json.loads(first['SecretString'])
    assert old['engine'] == 'mysql' and old['port'] == db['Endpoint']['Port']
    sql(mysql,state,db['Endpoint'],'CREATE TABLE saved(id INT); INSERT INTO saved VALUES(42)',password=old['password'])
    api.modify_db_instance(DBInstanceIdentifier='managed',RotateMasterUserPassword=True,ApplyImmediately=True)
    new = json.loads(secrets.get_secret_value(SecretId=arn)['SecretString'])
    assert new['password'] != old['password']
    assert sql(mysql,state,db['Endpoint'],'SELECT id FROM saved',password=new['password']) == '42'
    assert 'denied' in sql(mysql,state,db['Endpoint'],'SELECT 1',password=old['password'],success=False)
    until(lambda: any('ready for connections' in event['message'] for event in events(logs,'/aws/rds/instance/managed/error')))
    api.delete_db_instance(DBInstanceIdentifier='managed',SkipFinalSnapshot=True)
    error('ResourceNotFoundException',secrets.get_secret_value,SecretId=arn)


@pytest.mark.parametrize('stage',['promote','swap','rebuild','complete'])
def test_mysql_resumes_interrupted_aurora_failover(emulator, mysql, stage):
    process, endpoint, state = emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1])
    api = client(endpoint)
    cluster = api.create_db_cluster(DBClusterIdentifier='application',Engine='aurora-mysql',
        MasterUsername='developer',MasterUserPassword=PASSWORD,DatabaseName='app',BackupRetentionPeriod=0)['DBCluster']
    for name in ['writer','reader']:
        api.create_db_instance(DBInstanceIdentifier=name,DBClusterIdentifier='application',Engine='aurora-mysql',EngineVersion='8.0',DBInstanceClass='db.r6g.large')
    address = dict(Address=cluster['Endpoint'],Port=cluster['Port'])
    sql(mysql,state,address,'CREATE TABLE durable(id INT); INSERT INTO durable VALUES(42)')
    condition = "json_extract(NEW.document,'$.Local.Failover.Stage')='"+stage+"'" if stage != 'complete' else "json_extract(OLD.document,'$.Local.Failover.Stage')='rebuild' AND json_extract(NEW.document,'$.Local.Failover') IS NULL"
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_promotion BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster' AND "+condition+" BEGIN SELECT RAISE(ABORT,'injected checkpoint failure'); END")
    error('InternalError',api.failover_db_cluster,DBClusterIdentifier='application',TargetDBInstanceIdentifier='reader')
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_promotion')
    emulator()
    until(lambda: api.describe_db_clusters(DBClusterIdentifier='application')['DBClusters'][0]['Status'] == 'available',timeout=90)
    assert sql(mysql,state,address,'SELECT id FROM durable') == '42'
    sql(mysql,state,address,'INSERT INTO durable VALUES(43)')
    reader = dict(Address=cluster['ReaderEndpoint'],Port=cluster['Port'])
    until(lambda: sql(mysql,state,reader,'SELECT COUNT(*) FROM durable') == '2')
    for name in ['writer','reader']: api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


def test_mysql_credentials_across_independent_services(services, mysql):
    services('kms')
    _, endpoint, _ = services('secretsmanager')
    secrets = aws_client(endpoint,'secretsmanager')
    process, endpoint, state = services('rds','--mysql-server',mysql[0],'--mysql-client',mysql[1])
    api = client(endpoint)
    cluster = api.create_db_cluster(DBClusterIdentifier='application',Engine='aurora-mysql',
        MasterUsername='developer',ManageMasterUserPassword=True,DatabaseName='app',BackupRetentionPeriod=0)['DBCluster']
    for name in ['writer','reader']:
        api.create_db_instance(DBInstanceIdentifier=name,DBClusterIdentifier='application',Engine='aurora-mysql',EngineVersion='8.0',DBInstanceClass='db.r6g.large')
    arn = cluster['MasterUserSecret']['SecretArn']
    old = json.loads(secrets.get_secret_value(SecretId=arn)['SecretString'])
    assert old['engine'] == 'aurora-mysql'
    writer = dict(Address=cluster['Endpoint'],Port=cluster['Port'])
    reader = dict(Address=cluster['ReaderEndpoint'],Port=cluster['Port'])
    sql(mysql,state,writer,'CREATE TABLE managed(id INT); INSERT INTO managed VALUES(42)',password=old['password'])
    api.modify_db_cluster(DBClusterIdentifier='application',RotateMasterUserPassword=True,ApplyImmediately=True)
    new = json.loads(secrets.get_secret_value(SecretId=arn)['SecretString'])
    assert new['password'] != old['password']
    assert sql(mysql,state,reader,'SELECT id FROM managed',password=new['password']) == '42'
    assert 'denied' in sql(mysql,state,reader,'SELECT 1',password=old['password'],success=False)
    process.kill(); process.wait(timeout=15)
    services('rds','--mysql-server',mysql[0],'--mysql-client',mysql[1])
    assert sql(mysql,state,writer,'SELECT id FROM managed',password=new['password']) == '42'
    for name in ['reader','writer']: api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)
    until(lambda: not secrets.list_secrets()['SecretList'])


def test_mysql_catalog_default_database_custom_port_and_dependencies(emulator, mysql, tmp_path):
    tools = tmp_path / 'tools'
    tools.mkdir()
    for name, target in [('mysqld',mysql[0]),('mysql',mysql[1])]: (tools / name).symlink_to(target)
    _, endpoint, state = emulator('--mysql-server',os.path.relpath(tools/'mysqld'),'--mysql-client',os.path.relpath(tools/'mysql'))
    api = client(endpoint)
    engine = api.describe_db_engine_versions(Engine='mysql')['DBEngineVersions'][0]
    assert engine['DBParameterGroupFamily'] == 'mysql8.0'
    db = api.create_db_instance(DBInstanceIdentifier='application',Engine='mysql',DBInstanceClass='db.t3.micro',
        MasterUsername='developer',MasterUserPassword=PASSWORD,Port=3347,BackupRetentionPeriod=0)['DBInstance']
    assert db['Endpoint']['Port'] == 3347 and 'DBName' not in db
    assert api.modify_db_instance(DBInstanceIdentifier='application',EngineVersion='8.0',ApplyImmediately=True)['DBInstance']['EngineVersion'] == db['EngineVersion']
    assert sql(mysql,state,db['Endpoint'],'SELECT DATABASE()',database=None) == 'NULL'
    assert sql(mysql,state,db['Endpoint'],"SHOW DATABASES LIKE 'postgres'",database=None) == ''
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
    cluster = api.create_db_cluster(DBClusterIdentifier='data-api',Engine='aurora-mysql',
        MasterUsername='developer',MasterUserPassword=PASSWORD,EnableHttpEndpoint=True,BackupRetentionPeriod=0)['DBCluster']
    assert cluster['HttpEndpointEnabled'] is True
    api.delete_db_cluster(DBClusterIdentifier='data-api',SkipFinalSnapshot=True)


def test_mysql_snapshot_corruption_and_missing_data_fail_closed(emulator, mysql):
    _, endpoint, state = emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1])
    api = client(endpoint)
    original = create(api)
    sql(mysql,state,original['Endpoint'],'CREATE TABLE saved(id INT); INSERT INTO saved VALUES(42)')
    api.create_db_snapshot(DBInstanceIdentifier='application',DBSnapshotIdentifier='backup')
    until(lambda: api.describe_db_snapshots(DBSnapshotIdentifier='backup')['DBSnapshots'][0]['Status'] == 'available',timeout=60)
    with sqlite3.connect(state) as db:
        snapshot = json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='snapshot' AND name='backup'").fetchone()[0])
    archive = state.with_suffix('.rds')/snapshot['Local']['Id']/'backup'/'ibdata1'
    with archive.open('r+b') as file:
        original_header = file.read(16); file.seek(0); file.write(b'broken-checksum!')
    api.restore_db_instance_from_db_snapshot(DBInstanceIdentifier='broken',DBSnapshotIdentifier='backup')
    until(lambda: api.describe_db_instances(DBInstanceIdentifier='broken')['DBInstances'][0]['DBInstanceStatus'] == 'failed',timeout=60)
    assert sql(mysql,state,original['Endpoint'],'SELECT id FROM saved') == '42'
    api.delete_db_instance(DBInstanceIdentifier='broken',SkipFinalSnapshot=True)
    with archive.open('r+b') as file: file.write(original_header)
    restored = api.restore_db_instance_from_db_snapshot(DBInstanceIdentifier='restored',DBSnapshotIdentifier='backup')['DBInstance']
    until(lambda: api.describe_db_instances(DBInstanceIdentifier='restored')['DBInstances'][0]['DBInstanceStatus'] == 'available',timeout=60)
    assert sql(mysql,state,restored['Endpoint'],'SELECT id FROM saved') == '42'
    api.stop_db_instance(DBInstanceIdentifier='restored')
    with sqlite3.connect(state) as db:
        saved = json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='db' AND name='restored'").fetchone()[0])
    directory = state.with_suffix('.rds')/saved['Local']['Id']/'mysql-data'
    shutil.rmtree(directory)
    error('InternalError',api.start_db_instance,DBInstanceIdentifier='restored')
    assert not directory.exists()
    for name in ['restored','application']: api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)
    api.delete_db_snapshot(DBSnapshotIdentifier='backup')


def test_terraform_mysql_uses_existing_aws_configuration(services, mysql, tmp_path):
    from pathlib import Path
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Install Terraform to run the provider integration')
    for service in ['ec2','iam','sts']: services(service)
    _, endpoint, state = services('rds','--mysql-server',mysql[0],'--mysql-client',mysql[1])
    api = client(endpoint)
    directory = tmp_path/'terraform'
    shutil.copytree('tests/terraform/rds-instance',directory)
    path = directory/'main.tf'
    config = path.read_text().replace('postgres16','mysql8.0').replace('local-postgres','local-mysql').replace('PostgreSQL','MySQL')
    config = config.replace('"postgres"','"mysql"').replace('"16"','"8.0"').replace('log_statement','wait_timeout').replace('default = "none"','default = "28800"')
    path.write_text(config)
    def run(*arguments):
        result = subprocess.run([terraform,*arguments,'-input=false','-no-color'],cwd=directory,text=True,capture_output=True,timeout=180)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout
    run('init','-lockfile=readonly')
    variables = ['-var=endpoint='+endpoint,'-var=service_endpoints='+json.dumps(services.endpoints)]
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    db = api.describe_db_instances(DBInstanceIdentifier='local-mysql')['DBInstances'][0]
    assert db['DBSubnetGroup']['DBSubnetGroupName'] == 'local-database' and db['VpcSecurityGroups']
    sql(mysql,state,db['Endpoint'],'CREATE TABLE terraform_data(id INT); INSERT INTO terraform_data VALUES(42)',password='terraform-local-password')
    run('apply','-auto-approve',*variables,'-var=max_connections=81')
    api.reboot_db_instance(DBInstanceIdentifier='local-mysql')
    assert sql(mysql,state,db['Endpoint'],'SELECT @@max_connections,id FROM terraform_data',password='terraform-local-password') == '81\t42'
    run('destroy','-auto-approve',*variables)
    assert not api.describe_db_instances()['DBInstances']


def test_recommendations_follow_database_identity_across_replacement(emulator, mysql):
    _, endpoint, _ = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = client(endpoint)

    def findings(instance):
        return api.describe_db_recommendations(Filters=[
            {'Name': 'dbi-resource-id', 'Values': [instance['DbiResourceId']]},
        ])['DBRecommendations']

    original = create(api)
    initial = findings(original)
    assert len(initial) == 2
    for finding in initial:
        assert finding['ResourceArn'] == original['DBInstanceArn']
        api.modify_db_recommendation(RecommendationId=finding['RecommendationId'], Status='dismissed')
    assert {row['Status'] for row in findings(original)} == {'dismissed'}

    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    replacement = create(api, BackupRetentionPeriod=1)
    assert replacement['DBInstanceArn'] == original['DBInstanceArn']
    assert replacement['DbiResourceId'] != original['DbiResourceId']
    current, = findings(replacement)
    assert current['Status'] == 'active'
    assert current['RecommendationId'] not in {row['RecommendationId'] for row in initial}
    assert current['RecommendationId'] not in {row['RecommendationId'] for row in findings(original)}
