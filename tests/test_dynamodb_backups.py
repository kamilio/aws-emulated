"""On-demand backups retain independent typed data and table/index definitions."""
import concurrent.futures
import datetime as dt
import sqlite3
import threading

import pytest
from botocore.exceptions import ClientError
from test_dynamodb import client, table


def backup(ddb,name='records',label='snapshot'):
    return ddb.create_backup(TableName=name,BackupName=label)['BackupDetails']


def restore(ddb,arn,name,**options):
    return ddb.restore_table_from_backup(BackupArn=arn,TargetTableName=name,**options)['TableDescription']


def failure(code,fn,**args):
    with pytest.raises(ClientError) as error:fn(**args)
    assert error.value.response['Error']['Code']==code


def test_schema_indexes_typed_data_survive_restart_delete_and_recreate(emulator):
    process,endpoint,state=emulator();ddb=client(endpoint)
    source=ddb.create_table(TableName='records',BillingMode='PAY_PER_REQUEST',TableClass='STANDARD_INFREQUENT_ACCESS',
        AttributeDefinitions=[{'AttributeName':n,'AttributeType':'S'} for n in ['pk','sk','category']],
        KeySchema=[{'AttributeName':'pk','KeyType':'HASH'},{'AttributeName':'sk','KeyType':'RANGE'}],
        GlobalSecondaryIndexes=[{'IndexName':'by-category','KeySchema':[{'AttributeName':'category','KeyType':'HASH'}],'Projection':{'ProjectionType':'ALL'}}],
        LocalSecondaryIndexes=[{'IndexName':'by-category-local','KeySchema':[{'AttributeName':'pk','KeyType':'HASH'},{'AttributeName':'category','KeyType':'RANGE'}],'Projection':{'ProjectionType':'KEYS_ONLY'}}],
        Tags=[{'Key':'source','Value':'only'}],StreamSpecification={'StreamEnabled':True,'StreamViewType':'NEW_AND_OLD_IMAGES'})['TableDescription']
    ddb.update_time_to_live(TableName='records',TimeToLiveSpecification={'Enabled':True,'AttributeName':'expires'})
    original={'pk':{'S':'one'},'sk':{'S':'row'},'category':{'S':'saved'},'raw':{'B':b'\x00\xff'},'nested':{'M':{'number':{'N':'123456789.123456789'},'set':{'SS':['a','b']}}}}
    ddb.put_item(TableName='records',Item=original)
    saved=backup(ddb,source['TableArn']);arn=saved['BackupArn']
    details=ddb.describe_backup(BackupArn=arn)['BackupDescription']
    assert saved['BackupStatus']=='AVAILABLE' and saved['BackupType']=='USER' and saved['BackupSizeBytes']>0
    assert details['SourceTableDetails']['TableId']==source['TableId']
    assert details['SourceTableFeatureDetails']['TimeToLiveDescription']['TimeToLiveStatus']=='ENABLED'
    assert details['SourceTableFeatureDetails']['StreamDescription']['StreamEnabled']
    ddb.delete_table(TableName='records');table(ddb)
    ddb.put_item(TableName='records',Item={'pk':{'S':'replacement'}})
    process.kill();process.wait(timeout=15);emulator()
    restored=restore(ddb,arn,'restored')
    assert restored['TableId']!=source['TableId']
    assert restored['TableClassSummary']['TableClass']=='STANDARD_INFREQUENT_ACCESS'
    assert restored['RestoreSummary']['SourceBackupArn']==arn
    assert restored['RestoreSummary']['SourceTableArn']==source['TableArn']
    assert restored['RestoreSummary']['RestoreDateTime']==saved['BackupCreationDateTime']
    assert not restored.get('StreamSpecification',{}).get('StreamEnabled',False)
    assert ddb.describe_time_to_live(TableName='restored')['TimeToLiveDescription']['TimeToLiveStatus']=='DISABLED'
    assert ddb.describe_continuous_backups(TableName='restored')['ContinuousBackupsDescription']['PointInTimeRecoveryDescription']['PointInTimeRecoveryStatus']=='DISABLED'
    assert not ddb.list_tags_of_resource(ResourceArn=restored['TableArn'])['Tags']
    assert ddb.scan(TableName='restored')['Items']==[original]
    assert ddb.query(TableName='restored',IndexName='by-category',KeyConditionExpression='category=:c',ExpressionAttributeValues={':c':{'S':'saved'}})['Items']==[original]
    assert ddb.query(TableName='restored',IndexName='by-category-local',KeyConditionExpression='pk=:p',ExpressionAttributeValues={':p':{'S':'one'}})['Count']==1
    ddb.delete_item(TableName='restored',Key={'pk':{'S':'one'},'sk':{'S':'row'}})
    restore(ddb,arn,'second-restore')
    assert ddb.scan(TableName='second-restore')['Items']==[original]
    minimal=restore(ddb,arn,'without-indexes',GlobalSecondaryIndexOverride=[],LocalSecondaryIndexOverride=[],BillingModeOverride='PROVISIONED',ProvisionedThroughputOverride={'ReadCapacityUnits':3,'WriteCapacityUnits':4})
    assert not minimal.get('GlobalSecondaryIndexes') and not minimal.get('LocalSecondaryIndexes')
    assert {d['AttributeName'] for d in minimal['AttributeDefinitions']}=={'pk','sk'}
    assert minimal['ProvisionedThroughput']['WriteCapacityUnits']==4
    assert ddb.scan(TableName='without-indexes')['Items']==[original]
    ddb.delete_backup(BackupArn=arn)
    assert ddb.scan(TableName='second-restore')['Items']==[original]
    with sqlite3.connect(state) as db:assert db.execute('SELECT count(*) FROM dynamodb_backup_items').fetchone()[0]==0


def test_list_filters_pagination_delete_and_validation(emulator):
    _,endpoint,_=emulator();ddb=client(endpoint);table(ddb)
    first=backup(ddb,label='first');second=backup(ddb,label='second');table(ddb,'other-table');third=backup(ddb,'other-table')
    pages=list(ddb.get_paginator('list_backups').paginate(PaginationConfig={'PageSize':1}))
    assert len(pages)==3
    assert {s['BackupArn'] for p in pages for s in p['BackupSummaries']}=={b['BackupArn'] for b in [first,second,third]}
    table_arn=ddb.describe_table(TableName='records')['Table']['TableArn']
    assert len(ddb.list_backups(TableName=table_arn)['BackupSummaries'])==2
    failure('ResourceNotFoundException',ddb.list_backups,TableName=table_arn.replace('us-east-1','us-west-2'))
    assert len(ddb.list_backups(TableName='records',BackupType='USER')['BackupSummaries'])==2
    assert not ddb.list_backups(BackupType='SYSTEM')['BackupSummaries']
    assert not ddb.list_backups(BackupType='AWS_BACKUP')['BackupSummaries']
    assert {b['BackupArn'] for b in ddb.list_backups(TimeRangeLowerBound=first['BackupCreationDateTime'],TimeRangeUpperBound=third['BackupCreationDateTime']+dt.timedelta(seconds=1))['BackupSummaries']}=={b['BackupArn'] for b in [first,second,third]}
    assert not ddb.list_backups(TimeRangeUpperBound=first['BackupCreationDateTime'])['BackupSummaries']
    failure('ValidationException',ddb.list_backups,TimeRangeLowerBound=third['BackupCreationDateTime'],TimeRangeUpperBound=first['BackupCreationDateTime'])
    failure('TableNotFoundException',ddb.create_backup,TableName='missing',BackupName='snapshot')
    failure('TableAlreadyExistsException',ddb.restore_table_from_backup,BackupArn=first['BackupArn'],TargetTableName='records')
    failure('ValidationException',ddb.restore_table_from_backup,BackupArn=first['BackupArn'],TargetTableName='invalid-restore',GlobalSecondaryIndexOverride=[{'IndexName':'missing','KeySchema':[{'AttributeName':'pk','KeyType':'HASH'}],'Projection':{'ProjectionType':'ALL'}}])
    assert 'invalid-restore' not in ddb.list_tables()['TableNames']
    assert ddb.delete_backup(BackupArn=first['BackupArn'])['BackupDescription']['BackupDetails']['BackupStatus']=='DELETED'
    for fn in [ddb.describe_backup,ddb.delete_backup]:failure('BackupNotFoundException',fn,BackupArn=first['BackupArn'])
    failure('BackupNotFoundException',ddb.restore_table_from_backup,BackupArn=first['BackupArn'],TargetTableName='missing')
    assert len(ddb.list_backups()['BackupSummaries'])==2


def test_backup_captures_one_atomic_source_transaction(emulator):
    process,endpoint,_=emulator();ddb=client(endpoint);table(ddb)
    def write(generation):
        ddb.transact_write_items(TransactItems=[{'Put':{'TableName':'records','Item':{'pk':{'S':key},'generation':{'N':str(generation)}}}} for key in ['left','right']])
    write(0)
    started=threading.Event()
    def edits():
        started.set()
        for generation in range(1,61):write(generation)
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        future=pool.submit(edits);started.wait()
        snapshots=[backup(ddb,label=f'snapshot-{n}') for n in range(12)]
        future.result()
    process.kill();process.wait(timeout=15);emulator()
    for index,saved in enumerate(snapshots):
        name=f'restored-{index}';restore(ddb,saved['BackupArn'],name)
        rows=ddb.scan(TableName=name)['Items']
        assert len(rows)==2 and len({row['generation']['N'] for row in rows})==1
        assert int(rows[0]['generation']['N']) in range(61)


def test_failed_snapshot_is_atomic(emulator):
    _,endpoint,state=emulator();ddb=client(endpoint);table(ddb)
    ddb.put_item(TableName='records',Item={'pk':{'S':'saved'}})
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_backup BEFORE INSERT ON dynamodb_backup_items BEGIN SELECT RAISE(ABORT,'injected snapshot failure'); END")
    with pytest.raises(ClientError):backup(ddb)
    assert not ddb.list_backups()['BackupSummaries']
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_backups').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM dynamodb_backup_items').fetchone()[0]==0
        db.execute('DROP TRIGGER fail_backup')
    saved=backup(ddb);restore(ddb,saved['BackupArn'],'restored')
    assert ddb.scan(TableName='restored')['Items']==[{'pk':{'S':'saved'}}]
