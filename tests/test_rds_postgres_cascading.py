"""Native PostgreSQL cascades preserve downstream replication after promotion."""

from test_rds import client, error
from test_rds_instances import postgres, sql
from test_rds_read_replicas import admin, catalog, create, info, pytestmark, until_sql


def test_three_level_cascade_backup_requirements_restart_and_promotion(emulator, postgres):
    args=('--postgres-bin',str(postgres))
    process,endpoint,state=emulator(*args);api=client(endpoint)
    source=create(api,retention=0)
    rows='SELECT array_agg(value ORDER BY value) FROM saved'
    slots='SELECT count(*) FROM pg_replication_slots'
    sql(postgres,source,state,'CREATE TABLE saved(value integer PRIMARY KEY); INSERT INTO saved VALUES(1)')
    chain=[source]
    for name in ['first','second','third']:
        parent=chain[-1]
        parent_name=parent['DBInstanceIdentifier']
        assert info(api,parent_name)['BackupRetentionPeriod']==0
        error('InvalidDBInstanceState',api.create_db_instance_read_replica,
            DBInstanceIdentifier=name,SourceDBInstanceIdentifier=parent_name)
        error('DBInstanceNotFound',api.describe_db_instances,DBInstanceIdentifier=name)
        assert info(api,parent_name)['ReadReplicaDBInstanceIdentifiers']==[]
        assert admin(postgres,state,parent,slots)=='0'
        api.modify_db_instance(DBInstanceIdentifier=parent_name,BackupRetentionPeriod=1,ApplyImmediately=True)
        replica=api.create_db_instance_read_replica(DBInstanceIdentifier=name,
            SourceDBInstanceIdentifier=parent_name)['DBInstance']
        assert replica['ReadReplicaSourceDBInstanceIdentifier']==parent_name
        assert info(api,parent_name)['ReadReplicaDBInstanceIdentifiers']==[name]
        assert admin(postgres,state,parent,slots)=='1'
        until_sql(postgres,replica,state,rows,'{1}')
        assert sql(postgres,replica,state,'SELECT pg_is_in_recovery()')=='t'
        assert 'read-only' in sql(postgres,replica,state,'INSERT INTO saved VALUES(99)',success=False)
        error('InvalidDBInstanceState',api.modify_db_instance,
            DBInstanceIdentifier=parent_name,BackupRetentionPeriod=0,ApplyImmediately=True)
        assert info(api,parent_name)['BackupRetentionPeriod']==1
        chain.append(replica)
    first,second,third=chain[1:]

    # Backups are enabled so only the depth limit can reject the fourth hop.
    api.modify_db_instance(DBInstanceIdentifier='third',BackupRetentionPeriod=1,ApplyImmediately=True)
    error('InvalidDBInstanceState',api.create_db_instance_read_replica,
        DBInstanceIdentifier='fourth',SourceDBInstanceIdentifier='third')
    error('DBInstanceNotFound',api.describe_db_instances,DBInstanceIdentifier='fourth')
    assert info(api,'third')['ReadReplicaDBInstanceIdentifiers']==[]
    assert admin(postgres,state,third,slots)=='0'
    sql(postgres,source,state,'INSERT INTO saved VALUES(2)')
    for replica in chain[1:]:until_sql(postgres,replica,state,rows,'{1,2}')

    process.kill();process.wait(timeout=30);process,_,_=emulator(*args)
    for index,doc in enumerate(chain):
        current=info(api,doc['DBInstanceIdentifier'])
        assert current['Endpoint']==doc['Endpoint']
        if index:assert current['ReadReplicaSourceDBInstanceIdentifier']==chain[index-1]['DBInstanceIdentifier']
        assert current['ReadReplicaDBInstanceIdentifiers']==([chain[index+1]['DBInstanceIdentifier']] if index<3 else [])
        assert admin(postgres,state,doc,slots)==('1' if index<3 else '0')
        until_sql(postgres,doc,state,rows,'{1,2}')
    sql(postgres,source,state,'INSERT INTO saved VALUES(3)')
    for replica in chain[1:]:until_sql(postgres,replica,state,rows,'{1,2,3}')

    error('InvalidDBInstanceState',api.promote_read_replica,
        DBInstanceIdentifier='second',BackupRetentionPeriod=0)
    assert info(api,'second')['ReadReplicaSourceDBInstanceIdentifier']=='first'
    assert sql(postgres,second,state,'SELECT pg_is_in_recovery()')=='t'
    promoted=api.promote_read_replica(DBInstanceIdentifier='second',BackupRetentionPeriod=1)['DBInstance']
    assert 'ReadReplicaSourceDBInstanceIdentifier' not in promoted
    assert promoted['ReadReplicaDBInstanceIdentifiers']==['third']
    assert info(api,'first')['ReadReplicaDBInstanceIdentifiers']==[]
    assert info(api,'first')['ReadReplicaSourceDBInstanceIdentifier']=='source'
    assert info(api,'source')['ReadReplicaDBInstanceIdentifiers']==['first']
    assert info(api,'third')['ReadReplicaSourceDBInstanceIdentifier']=='second'
    assert admin(postgres,state,first,slots)=='0'
    assert admin(postgres,state,second,slots)=='1'
    assert admin(postgres,state,source,slots)=='1'
    sql(postgres,promoted,state,'INSERT INTO saved VALUES(10)')
    sql(postgres,source,state,'INSERT INTO saved VALUES(20)')
    for doc in [second,third]:until_sql(postgres,doc,state,rows,'{1,2,3,10}')
    for doc in [source,first]:until_sql(postgres,doc,state,rows,'{1,2,3,20}')
    for doc in [first,third]:
        assert 'read-only' in sql(postgres,doc,state,'INSERT INTO saved VALUES(99)',success=False)

    process.kill();process.wait(timeout=30);emulator(*args)
    assert 'ReadReplicaSourceDBInstanceIdentifier' not in info(api,'second')
    assert info(api,'second')['ReadReplicaDBInstanceIdentifiers']==['third']
    assert info(api,'third')['ReadReplicaSourceDBInstanceIdentifier']=='second'
    assert info(api,'first')['ReadReplicaSourceDBInstanceIdentifier']=='source'
    assert sql(postgres,second,state,'SELECT pg_is_in_recovery()')=='f'
    for doc in [first,third]:assert sql(postgres,doc,state,'SELECT pg_is_in_recovery()')=='t'
    sql(postgres,second,state,'INSERT INTO saved VALUES(11)')
    sql(postgres,source,state,'INSERT INTO saved VALUES(21)')
    for doc in [second,third]:until_sql(postgres,doc,state,rows,'{1,2,3,10,11}')
    for doc in [source,first]:until_sql(postgres,doc,state,rows,'{1,2,3,20,21}')

    first_dir=state.with_suffix('.rds')/catalog(state,'first')['Local']['Id']
    api.delete_db_instance(DBInstanceIdentifier='first',SkipFinalSnapshot=True)
    error('DBInstanceNotFound',api.describe_db_instances,DBInstanceIdentifier='first')
    assert not first_dir.exists()
    assert info(api,'source')['ReadReplicaDBInstanceIdentifiers']==[]
    assert admin(postgres,state,source,slots)=='0'
    # Deleting the promoted source must preserve and promote its downstream replica.
    sql(postgres,second,state,'INSERT INTO saved VALUES(12)')
    api.delete_db_instance(DBInstanceIdentifier='second',SkipFinalSnapshot=True)
    error('DBInstanceNotFound',api.describe_db_instances,DBInstanceIdentifier='second')
    assert 'ReadReplicaSourceDBInstanceIdentifier' not in info(api,'third')
    assert sql(postgres,third,state,'SELECT pg_is_in_recovery()')=='f'
    until_sql(postgres,third,state,rows,'{1,2,3,10,11,12}')
    assert admin(postgres,state,third,slots)=='0'
    sql(postgres,third,state,'INSERT INTO saved VALUES(13)')
    assert sql(postgres,third,state,rows)=='{1,2,3,10,11,12,13}'
    assert sql(postgres,source,state,rows)=='{1,2,3,20,21}'
    for name in ['third','source']:
        api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)


def test_restore_cascaded_reader_to_point_in_time(emulator, postgres):
    from datetime import datetime, timezone
    from test_rds_history import restore

    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    source = create(api)
    sql(postgres, source, state, "CREATE TABLE saved(value int)")
    for name, parent in [('first', 'source'), ('second', 'first')]:
        reader = api.create_db_instance_read_replica(
            DBInstanceIdentifier=name, SourceDBInstanceIdentifier=parent)['DBInstance']
        api.modify_db_instance(DBInstanceIdentifier=name, BackupRetentionPeriod=1, ApplyImmediately=True)
    sql(postgres, source, state, 'INSERT INTO saved VALUES(1)')
    until_sql(postgres, reader, state, 'SELECT value FROM saved', '1')
    when = datetime.now(timezone.utc)
    sql(postgres, source, state, 'INSERT INTO saved VALUES(2)')
    until_sql(postgres, reader, state, 'SELECT count(*) FROM saved', '2')
    restored = restore(api, 'historical', 'instance', when, SourceDBInstanceIdentifier='second')
    assert sql(postgres, restored, state, 'SELECT value FROM saved') == '1'
    assert sql(postgres, restored, state, 'SELECT pg_is_in_recovery()') == 'f'
    sql(postgres, restored, state, 'INSERT INTO saved VALUES(3)')
    assert sql(postgres, reader, state, 'SELECT sum(value) FROM saved') == '3'
    for name in ['historical', 'second', 'first', 'source']:
        api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)
