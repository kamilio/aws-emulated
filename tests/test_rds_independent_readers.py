"""Aurora readers have independent native processes and recovery timelines."""
import os
import signal

import pytest

from test_discovered_logs import services, until
from test_rds import client
from test_rds_clusters import create as cluster
from test_rds_instances import postgres, sql
from test_rds_members import create as member

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS')!='1',reason='Requires native PostgreSQL')


def test_reader_reboot_crash_and_promotion_leave_other_readers_independent(services,postgres):
    process,endpoint,state=services('rds','--postgres-bin',str(postgres));api=client(endpoint)
    cluster(api);writer=member(api)
    sql(postgres,writer,state,'CREATE TABLE saved(id int); INSERT INTO saved VALUES(1)')
    first=member(api,'first');second=member(api,'second')
    ports=[sql(postgres,node,state,'SELECT inet_server_port()') for node in [writer,first,second]]
    assert len(set(ports))==3,'Each Aurora member must own a distinct native PostgreSQL backend'
    before=sql(postgres,second,state,'SELECT pg_postmaster_start_time()')
    first_before=sql(postgres,first,state,'SELECT pg_postmaster_start_time()')
    api.reboot_db_instance(DBInstanceIdentifier='first')
    assert sql(postgres,first,state,'SELECT pg_postmaster_start_time()')!=first_before
    assert sql(postgres,second,state,'SELECT pg_postmaster_start_time()')==before
    pid_file=next(path for path in state.with_suffix('.rds').glob('*/reader*/pgdata/postmaster.pid')
                  if path.read_text().splitlines()[3]==ports[1])
    pid=int(pid_file.read_text().splitlines()[0]);os.kill(pid,signal.SIGKILL)
    assert sql(postgres,second,state,'SELECT pg_postmaster_start_time()')==before
    sql(postgres,writer,state,'INSERT INTO saved VALUES(2)')
    def recovered():
        try:return int(pid_file.read_text().splitlines()[0])!=pid
        except (FileNotFoundError,IndexError):return False
    until(recovered)
    until(lambda:api.describe_db_instances(DBInstanceIdentifier='first')['DBInstances'][0]['DBInstanceStatus']=='available')
    until(lambda:sql(postgres,first,state,'SELECT count(*) FROM saved')=='2')
    api.failover_db_cluster(DBClusterIdentifier='application',TargetDBInstanceIdentifier='second')
    assert sql(postgres,second,state,'SELECT pg_is_in_recovery(),count(*) FROM saved')=='f|2'
    sql(postgres,second,state,'INSERT INTO saved VALUES(3)')
    for node in [writer,first]:
        until(lambda:sql(postgres,node,state,'SELECT pg_is_in_recovery(),count(*) FROM saved')=='t|3')
    assert len({sql(postgres,node,state,'SELECT inet_server_port()') for node in [writer,first,second]})==3
    process.kill();process.wait(timeout=15);services('rds','--postgres-bin',str(postgres))
    for node in [writer,first]:assert sql(postgres,node,state,'SELECT pg_is_in_recovery(),count(*) FROM saved')=='t|3'
    for name in ['writer','first','second']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


def test_reader_endpoints_balance_and_preserve_unaffected_sessions(services,postgres):
    from test_rds_custom_endpoints import session
    from test_rds_proxy_endpoints import proxy, endpoint as proxy_endpoint, address, reconcile
    _,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    group=cluster(api);member(api);first=member(api,'first');second=member(api,'second')
    proxy(api);api.register_db_proxy_targets(DBProxyName='application-proxy',DBClusterIdentifiers=['application'])
    proxied=proxy_endpoint(api,'reads','READ_ONLY');reconcile(api)
    cluster_reader={'Endpoint':{'Address':group['ReaderEndpoint'],'Port':group['Port']}}
    ports={sql(postgres,node,state,'SELECT inet_server_port()') for node in [first,second]}
    for route in [cluster_reader,address(proxied)]:
        assert {sql(postgres,route,state,'SELECT inet_server_port()') for _ in range(4)}==ports
    active=session(postgres,{'Endpoint':group['ReaderEndpoint']},group,state)
    proxy_active=session(postgres,proxied,{'Port':5432},state)
    try:
        sessions=[]
        for connection in [active,proxy_active]:
            connection.stdin.write('BEGIN; SELECT inet_server_port(),pg_backend_pid();\n');connection.stdin.flush()
            sessions.append(connection.stdout.readline().strip())
        # Cluster and proxy routes may enumerate readers in different orders.
        if sessions[0].split('|')[0]!=sessions[1].split('|')[0]:
            proxy_active.kill();proxy_active.wait(timeout=10)
            proxy_active=session(postgres,proxied,{'Port':5432},state)
            proxy_active.stdin.write('BEGIN; SELECT inet_server_port(),pg_backend_pid();\n');proxy_active.stdin.flush()
            sessions[1]=proxy_active.stdout.readline().strip()
        assert sessions[0].split('|')[0]==sessions[1].split('|')[0]
        surviving_port=sessions[0].split('|')[0]
        removed='first' if sql(postgres,first,state,'SELECT inet_server_port()')!=surviving_port else 'second'
        api.delete_db_instance(DBInstanceIdentifier=removed);reconcile(api)
        for connection,expected in zip([active,proxy_active],sessions):
            connection.stdin.write('SELECT inet_server_port(),pg_backend_pid(); COMMIT;\n');connection.stdin.flush()
            assert connection.stdout.readline().strip()==expected
        for route in [cluster_reader,address(proxied)]:
            assert {sql(postgres,route,state,'SELECT inet_server_port()') for _ in range(3)}=={surviving_port}
    finally:
        for connection in [active,proxy_active]:
            if connection.poll() is None:connection.kill();connection.wait(timeout=10)
    api.delete_db_proxy(DBProxyName='application-proxy')
    for node in api.describe_db_instances()['DBInstances']:api.delete_db_instance(DBInstanceIdentifier=node['DBInstanceIdentifier'])
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


@pytest.mark.parametrize('stopped',[False,True])
def test_deleted_readers_release_slots_and_data_across_restart(services,postgres,stopped):
    from test_rds_promotion import saved
    process,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    cluster(api);writer=member(api);member(api,'first');second=member(api,'second')
    root=state.with_suffix('.rds')/saved(state)['Local']['Id']
    before=sql(postgres,second,state,'SELECT pg_postmaster_start_time()')
    if stopped:api.stop_db_cluster(DBClusterIdentifier='application')
    api.delete_db_instance(DBInstanceIdentifier='first')
    if not stopped:
        assert sql(postgres,second,state,'SELECT pg_postmaster_start_time()')==before
        assert sql(postgres,writer,state,'SELECT count(*) FROM pg_replication_slots')=='1'
        assert len(list(root.glob('reader-*/pgdata')))==1
    process.kill();process.wait(timeout=15);services('rds','--postgres-bin',str(postgres))
    if stopped:api.start_db_cluster(DBClusterIdentifier='application')
    assert sql(postgres,writer,state,'SELECT count(*) FROM pg_replication_slots')=='1'
    assert len(list(root.glob('reader-*/pgdata')))==1
    member(api,'first')
    assert sql(postgres,writer,state,'SELECT count(*) FROM pg_replication_slots')=='2'
    # Deleting the API writer reassigns the existing primary and retires the
    # successor's former standby, without promoting a stale physical copy.
    api.delete_db_instance(DBInstanceIdentifier='writer')
    current=next(m['DBInstanceIdentifier'] for m in api.describe_db_clusters()['DBClusters'][0]['DBClusterMembers'] if m['IsClusterWriter'])
    current=api.describe_db_instances(DBInstanceIdentifier=current)['DBInstances'][0]
    assert sql(postgres,current,state,'SELECT count(*) FROM pg_replication_slots')=='1'
    for name in ['first','second']:api.delete_db_instance(DBInstanceIdentifier=name)
    assert not list(root.glob('reader-*'))
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


def test_legacy_shared_reader_migrates_without_losing_data(services,postgres):
    import json
    import sqlite3
    from test_rds_promotion import saved
    process,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    cluster(api);writer=member(api)
    sql(postgres,writer,state,'CREATE TABLE saved(value int); INSERT INTO saved VALUES(42)')
    first=member(api,'first')
    until(lambda:sql(postgres,first,state,'SELECT count(*) FROM saved')=='1')
    process.terminate();process.wait(timeout=30)
    doc=saved(state);reader=next(iter(doc['Local'].pop('Readers').values()))
    root=state.with_suffix('.rds')/doc['Local']['Id']
    (root/('reader-'+reader['Id'])).rename(root/'reader')
    reader.pop('Separate');reader.pop('Member');doc['Local']['Reader']=reader
    with sqlite3.connect(state) as db:db.execute("UPDATE rds_resources SET document=? WHERE kind='cluster'",[json.dumps(doc)])
    services('rds','--postgres-bin',str(postgres))
    second=member(api,'second')
    assert 'Reader' not in saved(state)['Local']
    assert len({sql(postgres,node,state,'SELECT inet_server_port()') for node in [writer,first,second]})==3
    for node in [first,second]:assert sql(postgres,node,state,'SELECT value,pg_is_in_recovery() FROM saved')=='42|t'
    api.failover_db_cluster(DBClusterIdentifier='application',TargetDBInstanceIdentifier='first')
    assert sql(postgres,first,state,'SELECT value,pg_is_in_recovery() FROM saved')=='42|f'
    for name in ['writer','first','second']:api.delete_db_instance(DBInstanceIdentifier=name)
    assert not list(root.glob('reader*'))
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


def test_fifteen_readers_have_independent_backends(services,postgres):
    _,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    group=cluster(api);writer=member(api)
    sql(postgres,writer,state,'CREATE TABLE saved(value int); INSERT INTO saved VALUES(42)')
    nodes=[member(api,f'reader-{index}') for index in range(15)]
    assert len({sql(postgres,node,state,'SELECT inet_server_port()') for node in [writer,*nodes]})==16
    for node in nodes:assert sql(postgres,node,state,'SELECT value,pg_is_in_recovery() FROM saved')=='42|t'
    assert sql(postgres,writer,state,'SELECT count(*) FROM pg_replication_slots')=='15'
    for node in [*nodes,writer]:api.delete_db_instance(DBInstanceIdentifier=node['DBInstanceIdentifier'])
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


def test_interrupted_cleanup_cannot_attach_a_recreated_member_to_old_data(services,postgres):
    import sqlite3
    from test_rds import error
    from test_rds_promotion import saved
    process,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    group=cluster(api);writer=member(api);member(api,'first')
    old_id=next(iter(saved(state)['Local']['Readers']))
    with sqlite3.connect(state) as db:
        db.execute(f"CREATE TRIGGER fail_cleanup BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster' AND json_extract(OLD.document,'$.Local.Readers.\"{old_id}\"') IS NOT NULL AND json_extract(NEW.document,'$.Local.Readers.\"{old_id}\"') IS NULL BEGIN SELECT RAISE(ABORT,'cleanup checkpoint'); END")
    error('InternalError',api.delete_db_instance,DBInstanceIdentifier='first')
    error('DBInstanceNotFound',api.describe_db_instances,DBInstanceIdentifier='first')
    replacement=member(api,'first')
    assert saved(state)['Local']['Readers'][old_id]['Retired']
    assert sql(postgres,replacement,state,'SELECT pg_is_in_recovery()')=='t'
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER fail_cleanup')
    process.kill();process.wait(timeout=15);services('rds','--postgres-bin',str(postgres))
    assert old_id not in saved(state)['Local']['Readers']
    assert len(saved(state)['Local']['Readers'])==1
    assert sql(postgres,writer,state,'SELECT count(*) FROM pg_replication_slots')=='1'
    route={'Endpoint':{'Address':group['ReaderEndpoint'],'Port':group['Port']}}
    assert sql(postgres,route,state,'SELECT inet_server_port()')==sql(postgres,replacement,state,'SELECT inet_server_port()')
    for name in ['writer','first']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)
