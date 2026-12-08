"""Every native RDS standby delivers and archives its own PostgreSQL output."""
import json
import os
import sqlite3

import pytest

from test_discovered_logs import services, events, until
from test_rds import client
from test_rds_clusters import create as cluster
from test_rds_instances import postgres, create as instance
from test_rds_members import create as member
from test_rds_logs import warning

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS')!='1',reason='Requires native PostgreSQL')


def stored(state,kind):
    with sqlite3.connect(state) as db:
        return json.loads(db.execute('SELECT document FROM rds_resources WHERE kind=? AND name=?',[kind,'application']).fetchone()[0])


def marked(logs,group,marker):
    return [event for event in events(logs,group) if marker in event['message']]


@pytest.mark.parametrize('independent',[False,True])
def test_aurora_native_logs_survive_reader_reboot_promotion_and_restart(emulator,services,postgres,independent):
    if independent:
        _,url,_=services('logs');logs=client(url,'logs')
        def start():return services('rds','--postgres-bin',str(postgres))
    else:
        def start():return emulator('--postgres-bin',str(postgres))
    process,url,state=start();api=client(url)
    if not independent:logs=client(url,'logs')
    cluster(api);writer=member(api);first=member(api,'first');second=member(api,'second')
    group='/aws/rds/cluster/application/postgresql'
    streams=set()
    original=[]
    for name,node in [('writer',writer),('first',first),('second',second)]:
        marker='native-warning-'+name
        warning(postgres,node,state,marker)
        output=until(lambda:marked(logs,group,marker));assert len(output)==1
        streams.add(output[0]['logStreamName']);original+=output
    assert len(streams)==3
    api.reboot_db_instance(DBInstanceIdentifier='first')
    warning(postgres,first,state,'reader-reboot-warning')
    assert until(lambda:marked(logs,group,'reader-reboot-warning'))[0]['logStreamName']==original[1]['logStreamName']
    api.failover_db_cluster(DBClusterIdentifier='application',TargetDBInstanceIdentifier='first')
    promoted=set()
    for name,node in [('writer',writer),('first',first),('second',second)]:
        marker='promoted-warning-'+name
        warning(postgres,node,state,marker)
        output=until(lambda:marked(logs,group,marker));assert len(output)==1
        promoted.add(output[0]['logStreamName'])
    assert promoted==streams
    process.kill();process.wait(timeout=15);start()
    for name,node in [('writer',writer),('first',first),('second',second)]:
        marker='restarted-warning-'+name
        warning(postgres,node,state,marker)
        assert len(until(lambda:marked(logs,group,marker)))==1
    assert marked(logs,group,'native-warning-')==original
    for name in ['writer','first','second']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


@pytest.mark.parametrize('kind',['cluster','instance'])
@pytest.mark.parametrize('encrypted',[False,True])
def test_retired_standby_logs_survive_capture_failure_outage_and_restart(services,postgres,kind,encrypted):
    args=['--postgres-bin',str(postgres)]
    if encrypted:
        cryptfs=os.environ.get('AWS_MOCK_CACHE_CRYPTFS')
        if not cryptfs:pytest.skip('Set AWS_MOCK_CACHE_CRYPTFS for encrypted storage')
        args+=['--storage-cryptfs',cryptfs]
    log_process,url,_=services('logs');logs=client(url,'logs')
    process,url,state=services('rds',*args);api=client(url)
    if kind=='cluster':
        cluster(api,StorageEncrypted=encrypted);member(api);reader=member(api,'reader')
        source=next(iter(stored(state,'cluster')['Local']['Readers'].values()))
    else:
        target=instance(api,MultiAZ=True,StorageEncrypted=encrypted)
        source=stored(state,'db')['Local']['Reader']
        reader={'Endpoint':{'Address':target['Endpoint']['Address'],'Port':source['Port']}}
    group=f'/aws/rds/{kind}/application/postgresql'
    warning(postgres,reader,state,'standby-before-retirement')
    original=until(lambda:marked(logs,group,'standby-before-retirement'))
    assert len(original)==1 and original[0]['logStreamName']==source['Id']
    with sqlite3.connect(state) as db:
        db.execute(f"CREATE TRIGGER fail_capture BEFORE UPDATE OF offset ON rds_log_sources WHEN NEW.instance='{source['Id']}' BEGIN SELECT RAISE(ABORT,'standby checkpoint'); END")
    log_process.kill();log_process.wait(timeout=15)
    warning(postgres,reader,state,'standby-pending-at-retirement')
    if kind=='cluster':
        api.stop_db_cluster(DBClusterIdentifier='application')
        api.delete_db_instance(DBInstanceIdentifier='reader')
    else:api.modify_db_instance(DBInstanceIdentifier='application',MultiAZ=False,ApplyImmediately=True)
    archive=(state.with_suffix('.rds-secure')/'logs' if encrypted else state.with_suffix('.rds-logs'))/(source['Id']+'.log')
    assert archive.exists()
    if encrypted:
        for root in [state.with_suffix('.rds'),state.with_suffix('.rds-logs'),state.with_suffix('.rds-cipher')]:
            for path in root.rglob('*'):
                if path.is_file():assert b'standby-pending-at-retirement' not in path.read_bytes()
    process.kill();process.wait(timeout=15);services('rds',*args)
    assert archive.exists()
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER fail_capture')
    # Capture is durable even before the independent Logs owner comes back.
    until(lambda:not archive.exists())
    services('logs')
    assert len(until(lambda:marked(logs,group,'standby-pending-at-retirement')))==1
    assert marked(logs,group,'standby-before-retirement')==original
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM rds_log_sources WHERE instance=?',[source['Id']]).fetchone()[0]==0
    if kind=='cluster':
        api.start_db_cluster(DBClusterIdentifier='application')
        api.delete_db_instance(DBInstanceIdentifier='writer')
        api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)
    else:api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)


def test_interrupted_standby_archive_marker_keeps_live_checkpoint(services,postgres):
    _,url,_=services('logs');logs=client(url,'logs')
    process,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    cluster(api);member(api);reader=member(api,'reader')
    source=next(iter(stored(state,'cluster')['Local']['Readers'].values()))
    group='/aws/rds/cluster/application/postgresql'
    warning(postgres,reader,state,'before-interrupted-archive')
    original=until(lambda:marked(logs,group,'before-interrupted-archive'))
    # This is the durable boundary between marking an archive and renaming its file.
    with sqlite3.connect(state) as db:db.execute('UPDATE rds_log_sources SET archived=1 WHERE instance=?',[source['Id']])
    process.kill();process.wait(timeout=15);services('rds','--postgres-bin',str(postgres))
    warning(postgres,reader,state,'after-interrupted-archive')
    assert len(until(lambda:marked(logs,group,'after-interrupted-archive')))==1
    assert marked(logs,group,'before-interrupted-archive')==original
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT offset FROM rds_log_sources WHERE instance=?',[source['Id']]).fetchone()[0]>0
    for name in ['reader','writer']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


def test_finished_standby_archive_cleanup_recovers_with_cluster_stopped(services,postgres):
    _,url,_=services('logs');logs=client(url,'logs')
    process,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    cluster(api);member(api);reader=member(api,'reader')
    document=stored(state,'cluster');source=next(iter(document['Local']['Readers'].values()))
    group='/aws/rds/cluster/application/postgresql'
    warning(postgres,reader,state,'before-finished-archive')
    original=until(lambda:marked(logs,group,'before-finished-archive'))
    api.stop_db_cluster(DBClusterIdentifier='application')
    current=state.with_suffix('.rds')/document['Local']['Id']/('reader-'+source['Id'])/'postgres.log'
    def captured():
        with sqlite3.connect(state) as db:
            return db.execute('SELECT offset FROM rds_log_sources WHERE instance=?',[source['Id']]).fetchone()[0]==current.stat().st_size
    until(captured)
    process.kill();process.wait(timeout=15)
    # Capture and archive removal committed; checkpoint-row removal did not.
    with sqlite3.connect(state) as db:db.execute('UPDATE rds_log_sources SET archived=1 WHERE instance=?',[source['Id']])
    current.unlink()
    services('rds','--postgres-bin',str(postgres))
    def cleaned():
        with sqlite3.connect(state) as db:
            return db.execute('SELECT count(*) FROM rds_log_sources WHERE instance=?',[source['Id']]).fetchone()[0]==0
    until(cleaned)
    api.start_db_cluster(DBClusterIdentifier='application')
    warning(postgres,reader,state,'after-finished-archive')
    assert len(until(lambda:marked(logs,group,'after-finished-archive')))==1
    assert marked(logs,group,'before-finished-archive')==original
    for name in ['reader','writer']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)
