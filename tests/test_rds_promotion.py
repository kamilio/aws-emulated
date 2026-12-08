"""Native Aurora promotion preserves committed SQL through interrupted checkpoints."""
import json
import os
import sqlite3
import subprocess
from concurrent.futures import ThreadPoolExecutor

import pytest

from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_clusters import create as cluster
from test_rds_instances import postgres, sql
from test_rds_members import create as member
from test_rds_failover import writer

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def saved(state):
    with sqlite3.connect(state) as db:
        return json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='cluster' AND name='application'").fetchone()[0])


@pytest.mark.parametrize('stage',['synchronize','promote','swap','rebuild','complete'])
def test_aurora_resumes_interrupted_physical_promotion(services,postgres,stage):
    process,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    target=cluster(api);old=member(api);new=member(api,'reader')
    address={'Endpoint':{'Address':target['Endpoint'],'Port':target['Port']}}
    root=state.with_suffix('.rds')/saved(state)['Local']['Id']
    old_pid=(root/'pgdata'/'postmaster.pid').read_text().splitlines()[0]
    sql(postgres,old,state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('committed')")
    condition="json_extract(NEW.document,'$.Local.Failover.Stage')='"+stage+"'" if stage!='complete' else "json_extract(OLD.document,'$.Local.Failover.Stage')='rebuild' AND json_extract(NEW.document,'$.Local.Failover') IS NULL"
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_promotion BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster' AND "+condition+" BEGIN SELECT RAISE(ABORT,'injected checkpoint failure'); END")
    error('InternalError',api.failover_db_cluster,DBClusterIdentifier='application',TargetDBInstanceIdentifier='reader')
    assert saved(state)['Status']==('available' if stage=='synchronize' else 'failing-over')
    if stage!='synchronize':
        error('InvalidDBInstanceState',api.delete_db_instance,DBInstanceIdentifier='reader')
        error('InvalidDBClusterStateFault',api.delete_db_cluster,DBClusterIdentifier='application',SkipFinalSnapshot=True)
    if stage=='complete':sql(postgres,address,state,"INSERT INTO saved VALUES('after-promotion')")
    if stage=='synchronize':assert (root/'pgdata'/'postmaster.pid').read_text().splitlines()[0]==old_pid
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER fail_promotion')
    services('rds','--postgres-bin',str(postgres))
    until(lambda:api.describe_db_clusters()['DBClusters'][0]['Status']=='available' and
          writer(api)==('writer' if stage=='synchronize' else 'reader'))
    assert 'Failover' not in saved(state)['Local'] and not (root/'old-primary').exists()
    for original in [old,new]:
        current=api.describe_db_instances(DBInstanceIdentifier=original['DBInstanceIdentifier'])['DBInstances'][0]
        assert current['Endpoint']==original['Endpoint']
    assert sql(postgres,address,state,'SELECT count(*) FROM saved')==('2' if stage=='complete' else '1')
    assert sql(postgres,new if stage!='synchronize' else old,state,'SELECT pg_is_in_recovery()')=='f'
    assert sql(postgres,old if stage!='synchronize' else new,state,'SELECT pg_is_in_recovery()')=='t'
    for name in ['writer','reader']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


def test_concurrent_acknowledged_writes_survive_aurora_promotion(services,postgres):
    _,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    target=cluster(api);member(api);member(api,'reader')
    address={'Endpoint':{'Address':target['Endpoint'],'Port':target['Port']}}
    sql(postgres,address,state,'CREATE TABLE durable(id integer PRIMARY KEY)')
    env=dict(os.environ,PGPASSWORD="local'pass\\word1",PGSSLMODE='verify-full',
             PGSSLROOTCERT=str(state.with_suffix('.rds')/'ca.crt'),PGCONNECT_TIMEOUT='2')
    statements='\n'.join(f"INSERT INTO durable VALUES({i}) RETURNING 'ack-' || id; SELECT pg_sleep(0.01);" for i in range(1,201))
    with ThreadPoolExecutor(max_workers=1) as pool:
        writing=pool.submit(subprocess.run,[str(postgres/'psql'),'--no-psqlrc','-qAt','--set=ON_ERROR_STOP=1',
            '--host='+target['Endpoint'],'--port='+str(target['Port']),'--username=developer','--dbname=app'],
            input=statements,text=True,capture_output=True,env=env,timeout=20)
        until(lambda:int(sql(postgres,address,state,'SELECT count(*) FROM durable'))>=5)
        root=state.with_suffix('.rds')/saved(state)['Local']['Id']
        old_pid=(root/'pgdata'/'postmaster.pid').read_text().splitlines()[0]
        api.failover_db_cluster(DBClusterIdentifier='application',TargetDBInstanceIdentifier='reader')
        result=writing.result(timeout=20)
    assert result.returncode!=0 and ('terminat' in result.stderr or 'closed' in result.stderr),result.stderr
    acknowledged={int(line[4:]) for line in result.stdout.splitlines() if line.startswith('ack-')}
    assert 5<=len(acknowledged)<200
    assert (root/'pgdata'/'postmaster.pid').read_text().splitlines()[0]!=old_pid
    rows={int(line) for line in sql(postgres,address,state,'SELECT id FROM durable').splitlines()}
    assert acknowledged<=rows
    sql(postgres,address,state,'INSERT INTO durable VALUES(1000)')
    for name in ['writer','reader']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


@pytest.mark.parametrize('major,encrypted',[('16',False),('17',True)])
def test_primary_crash_recovers_lagging_reader_before_automatic_promotion(services,postgres,major,encrypted):
    import signal
    from pathlib import Path
    if major=='17':
        postgres=Path(os.environ.get('AWS_MOCK_POSTGRES17_BIN','.tools/postgres17/bin')).resolve()
        if not (postgres/'postgres').is_file():pytest.skip('Set AWS_MOCK_POSTGRES17_BIN')
    args=['--postgres-bin',str(postgres)]
    if encrypted:
        cryptfs=os.environ.get('AWS_MOCK_CACHE_CRYPTFS')
        if not cryptfs:pytest.skip('Install gocryptfs and FUSE; set AWS_MOCK_CACHE_CRYPTFS')
        args+=['--storage-cryptfs',cryptfs]
    process,url,state=services('rds',*args);api=client(url)
    api.create_db_cluster(DBClusterIdentifier='application',Engine='aurora-postgresql',EngineVersion=major,
        MasterUsername='developer',MasterUserPassword="local'pass\\word1",DatabaseName='app',
        BackupRetentionPeriod=0,StorageEncrypted=encrypted)
    old=member(api);member(api,'fallback',PromotionTier=15);preferred=member(api,'preferred',PromotionTier=0)
    root=state.with_suffix('.rds-secure' if encrypted else '.rds')/saved(state)['Local']['Id']
    sql(postgres,old,state,'CREATE TABLE saved(value integer)')
    until(lambda:sql(postgres,preferred,state,"SELECT to_regclass('saved') IS NOT NULL")=='t')
    standby=next(reader for reader in saved(state)['Local']['Readers'].values() if reader['Member']=='preferred')
    receiver=int(subprocess.check_output([str(postgres/'psql'),'--no-psqlrc','-At','--host=/proc/self/cwd',
        '--port='+str(standby['Port']),'--username=rdsadmin','--dbname=postgres',
        '-c','SELECT pid FROM pg_stat_wal_receiver'],cwd=root/('reader-'+standby['Id'])/'pgdata',text=True).strip())
    old_pid=int((root/'pgdata'/'postmaster.pid').read_text().splitlines()[0])
    os.kill(receiver,signal.SIGSTOP)
    try:
        sql(postgres,old,state,'INSERT INTO saved VALUES(42)')
        assert sql(postgres,preferred,state,'SELECT count(*) FROM saved')=='0'
        os.kill(old_pid,signal.SIGKILL)
        # Recovery must retain the old writer until its durable WAL reaches the reader.
        until(lambda:(root/'pgdata'/'postmaster.pid').exists() and
              int((root/'pgdata'/'postmaster.pid').read_text().splitlines()[0])!=old_pid)
        assert writer(api)=='writer'
    finally:os.kill(receiver,signal.SIGCONT)
    until(lambda:writer(api)=='preferred')
    # Membership changes before every independent standby and relay is ready.
    def ready(node, expected):
        try:return sql(postgres,node,state,'SELECT value,pg_is_in_recovery() FROM saved')==expected
        except AssertionError:return False
    until(lambda:ready(preferred,'42|f'))
    until(lambda:ready(old,'42|t'))
    process.kill();process.wait(timeout=15);services('rds',*args)
    assert writer(api)=='preferred' and sql(postgres,preferred,state,'SELECT value FROM saved')=='42'
    for name in ['writer','preferred','fallback']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


@pytest.mark.parametrize('stage',['synchronize','promote'])
def test_recovery_fences_an_old_primary_outside_the_child_map(services,postgres,stage):
    from pathlib import Path
    postgres=Path(os.environ.get('AWS_MOCK_POSTGRES17_BIN','.tools/postgres17/bin')).resolve()
    if not (postgres/'pg_ctl').is_file():pytest.skip('Requires complete PostgreSQL 17 server tools')
    process,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    api.create_db_cluster(DBClusterIdentifier='application',Engine='aurora-postgresql',EngineVersion='17',
        MasterUsername='developer',MasterUserPassword="local'pass\\word1",DatabaseName='app',BackupRetentionPeriod=0)
    old=member(api);new=member(api,'reader')
    sql(postgres,old,state,'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    until(lambda:sql(postgres,new,state,"SELECT to_regclass('saved') IS NOT NULL")=='t')
    until(lambda:sql(postgres,new,state,'SELECT count(*) FROM saved')=='1')
    root=state.with_suffix('.rds')/saved(state)['Local']['Id']
    process.terminate();process.wait(timeout=30)
    with sqlite3.connect(state) as db:
        db.execute("UPDATE rds_resources SET document=json_set(document,'$.Status','failing-over','$.Local.Failover',json(?)) WHERE kind='cluster' AND name='application'",
                   [json.dumps(dict(Stage=stage,Target='reader'))])
    # A previous owner's postmaster may outlive the emulator process. Recovery
    # must fence that same data directory before making the standby writable.
    with (root/'orphan.log').open('w') as log:
        orphan=subprocess.Popen([str(postgres/'postgres'),'-D',str(root/'pgdata')],cwd=root/'pgdata',stdout=log,stderr=log)
        try:
            def ready():
                assert orphan.poll() is None,(root/'orphan.log').read_text()
                return subprocess.run([str(postgres/'pg_isready'),'-h','127.0.0.1','-p',str(saved(state)['Port'])],
                                      stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode==0
            until(ready)
            services('rds','--postgres-bin',str(postgres))
            assert orphan.wait(timeout=10)==0
            assert writer(api)=='reader'
            assert sql(postgres,new,state,'SELECT value,pg_is_in_recovery() FROM saved')=='42|f'
        finally:
            if orphan.poll() is None:orphan.terminate();orphan.wait(timeout=15)
    for name in ['writer','reader']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)
