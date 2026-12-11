import datetime as dt
import os
import sqlite3
import time

import pytest
import requests
from botocore.exceptions import ClientError
from test_dynamodb import client, table


def recovery(ddb, name='records'):
    return ddb.describe_continuous_backups(TableName=name)['ContinuousBackupsDescription']['PointInTimeRecoveryDescription']


def enable(ddb, name='records', **options):
    return ddb.update_continuous_backups(TableName=name, PointInTimeRecoverySpecification={'PointInTimeRecoveryEnabled': True, **options})['ContinuousBackupsDescription']['PointInTimeRecoveryDescription']


def put(ddb, key, value, name='records'):
    ddb.put_item(TableName=name, Item={'pk': {'S': key}, 'value': {'S': value}})


def items(ddb, name='records'):
    return {item['pk']['S']: item for item in ddb.scan(TableName=name)['Items']}


def restore(ddb, name, at=None, source='records', **options):
    return ddb.restore_table_to_point_in_time(SourceTableName=source, TargetTableName=name,
        **({'RestoreDateTime': at} if at is not None else {'UseLatestRestorableTime': True}), **options)['TableDescription']


def test_point_in_time_history_restores_items_and_table_settings_after_restart(emulator):
    process, endpoint, _ = emulator()
    ddb = client(endpoint)
    source = table(ddb, Tags=[{'Key': 'source', 'Value': 'only'}], StreamSpecification={'StreamEnabled': True, 'StreamViewType': 'NEW_AND_OLD_IMAGES'})
    put(ddb, 'existing', 'before enable')
    enabled = enable(ddb)
    assert enabled['PointInTimeRecoveryStatus'] == 'ENABLED' and enabled['RecoveryPeriodInDays'] == 35
    first = recovery(ddb)['LatestRestorableDateTime']
    put(ddb, 'existing', 'updated'); put(ddb, 'new', 'new item')
    ddb.update_table(TableName='records', BillingMode='PROVISIONED', ProvisionedThroughput={'ReadCapacityUnits': 5, 'WriteCapacityUnits': 8},
        AttributeDefinitions=[{'AttributeName': 'value', 'AttributeType': 'S'}],
        GlobalSecondaryIndexUpdates=[{'Create': {'IndexName': 'by-value', 'KeySchema': [{'AttributeName': 'value', 'KeyType': 'HASH'}], 'Projection': {'ProjectionType': 'ALL'}, 'ProvisionedThroughput': {'ReadCapacityUnits': 3, 'WriteCapacityUnits': 4}}}])
    second = recovery(ddb)['LatestRestorableDateTime']
    ddb.delete_item(TableName='records', Key={'pk': {'S': 'existing'}})
    process.kill(); process.wait(timeout=15); emulator()
    a = restore(ddb, 'before-updates', first)
    b = restore(ddb, 'after-updates', second)
    c = restore(ddb, 'latest')
    assert items(ddb, 'before-updates') == {'existing': {'pk': {'S': 'existing'}, 'value': {'S': 'before enable'}}}
    assert set(items(ddb, 'after-updates')) == {'existing', 'new'}
    assert items(ddb, 'after-updates')['existing']['value'] == {'S': 'updated'}
    assert set(items(ddb, 'latest')) == {'new'} == set(items(ddb))
    assert a['BillingModeSummary']['BillingMode'] == 'PAY_PER_REQUEST' and 'GlobalSecondaryIndexes' not in a
    assert b['ProvisionedThroughput']['WriteCapacityUnits'] == 8
    assert b['GlobalSecondaryIndexes'][0]['ProvisionedThroughput']['ReadCapacityUnits'] == 3
    assert len(ddb.query(TableName='after-updates', IndexName='by-value', KeyConditionExpression='#v=:v', ExpressionAttributeNames={'#v': 'value'}, ExpressionAttributeValues={':v': {'S': 'updated'}})['Items']) == 1
    for restored in [a, b, c]:
        assert restored['TableId'] != source['TableId']
        assert restored['RestoreSummary']['SourceTableArn'] == source['TableArn']
        assert restored['RestoreSummary']['RestoreInProgress'] is False
        assert not restored.get('StreamSpecification', {}).get('StreamEnabled', False)
        assert ddb.list_tags_of_resource(ResourceArn=restored['TableArn'])['Tags'] == []
        assert recovery(ddb, restored['TableName']) == {'PointInTimeRecoveryStatus': 'DISABLED'}
        assert ddb.describe_time_to_live(TableName=restored['TableName'])['TimeToLiveDescription']['TimeToLiveStatus'] == 'DISABLED'
    put(ddb, 'new', 'independent', name='latest')
    assert items(ddb)['new']['value'] == {'S': 'new item'}


def test_recovery_configuration_validation_reset_and_account_region_isolation(emulator):
    _, endpoint, database = emulator()
    ddb = client(endpoint); source = table(ddb); put(ddb, 'seed', 'original')
    assert recovery(ddb) == {'PointInTimeRecoveryStatus': 'DISABLED'}
    with pytest.raises(ClientError, match='PointInTimeRecoveryUnavailableException'): restore(ddb, 'disabled')
    initial = enable(ddb, RecoveryPeriodInDays=7)
    assert enable(ddb)['RecoveryPeriodInDays'] == 7
    for days in [0, 36]:
        response = requests.post(endpoint, headers={'X-Amz-Target': 'DynamoDB_20120810.UpdateContinuousBackups'}, json={'TableName': 'records', 'PointInTimeRecoverySpecification': {'PointInTimeRecoveryEnabled': True, 'RecoveryPeriodInDays': days}}, timeout=10)
        assert response.status_code == 400 and response.json()['__type'] == 'ValidationException'
    assert recovery(ddb)['RecoveryPeriodInDays'] == 7
    for other, expected in [(client(endpoint, account='111222333444'), 'AccessDeniedException'),
                            (client(endpoint, region='eu-west-1'), 'ResourceNotFoundException')]:
        with pytest.raises(ClientError, match=expected):
            other.restore_table_to_point_in_time(SourceTableArn=source['TableArn'], TargetTableName='isolated', UseLatestRestorableTime=True)
    for at in [initial['EarliestRestorableDateTime'] - dt.timedelta(seconds=1), dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=1)]:
        with pytest.raises(ClientError, match='InvalidRestoreTimeException'): restore(ddb, 'invalid-time', at)
    with pytest.raises(ClientError, match='ValidationException'):
        ddb.restore_table_to_point_in_time(SourceTableName='records', TargetTableName='ambiguous', UseLatestRestorableTime=True, RestoreDateTime=initial['EarliestRestorableDateTime'])
    with pytest.raises(ClientError, match='ResourceInUseException'): restore(ddb, 'records')
    assert ddb.list_tables()['TableNames'] == ['records']
    ddb.update_continuous_backups(TableName='records', PointInTimeRecoverySpecification={'PointInTimeRecoveryEnabled': False})
    assert recovery(ddb) == {'PointInTimeRecoveryStatus': 'DISABLED'}
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_pitr_items').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM dynamodb_pitr_descriptions').fetchone()[0] == 0
    put(ddb, 'seed', 'new baseline')
    assert enable(ddb)['RecoveryPeriodInDays'] == 35
    with pytest.raises(ClientError, match='InvalidRestoreTimeException'):
        restore(ddb, 'old-window', initial['EarliestRestorableDateTime'])
    restored = ddb.restore_table_to_point_in_time(SourceTableArn=source['TableArn'], TargetTableName='new-window', UseLatestRestorableTime=True)['TableDescription']
    assert restored['TableStatus'] == 'ACTIVE'
    assert items(ddb, 'new-window')['seed']['value'] == {'S': 'new baseline'}
    ddb.delete_table(TableName='records')
    table(ddb)
    assert recovery(ddb) == {'PointInTimeRecoveryStatus': 'DISABLED'} and items(ddb) == {}


def test_transaction_history_and_failed_writes_are_atomic(emulator):
    _, endpoint, database = emulator(); ddb = client(endpoint); table(ddb); enable(ddb)
    def operations(value):
        return [{'Put': {'TableName': 'records', 'Item': {'pk': {'S': key}, 'value': {'S': value}}}} for key in ['first', 'second']]
    ddb.transact_write_items(TransactItems=operations('original'), ClientRequestToken='original')
    at = recovery(ddb)['LatestRestorableDateTime']
    with sqlite3.connect(database) as db:
        assert len(db.execute('SELECT DISTINCT created FROM dynamodb_pitr_items').fetchall()) == 1
        assert db.execute('SELECT count(*) FROM dynamodb_pitr_items WHERE created IS NULL').fetchone()[0] == 0
        db.execute("CREATE TRIGGER reject_second_history BEFORE INSERT ON dynamodb_pitr_items WHEN NEW.item LIKE '%changed%' AND NEW.key LIKE '%second%' BEGIN SELECT RAISE(ABORT,'injected history failure'); END")
    with pytest.raises(ClientError): ddb.transact_write_items(TransactItems=operations('changed'))
    assert all(item['value'] == {'S': 'original'} for item in items(ddb).values())
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_pitr_items').fetchone()[0] == 2
        db.execute('DROP TRIGGER reject_second_history')
    ddb.transact_write_items(TransactItems=operations('changed'))
    ddb.transact_write_items(TransactItems=operations('original'), ClientRequestToken='original')
    restore(ddb, 'transaction-before', at); restore(ddb, 'transaction-after')
    assert all(item['value'] == {'S': 'original'} for item in items(ddb, 'transaction-before').values())
    assert all(item['value'] == {'S': 'changed'} for item in items(ddb, 'transaction-after').values())
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_pitr_items').fetchone()[0] == 4
        assert db.execute('SELECT count(DISTINCT created) FROM dynamodb_pitr_items').fetchone()[0] == 2


def test_recovery_includes_batch_update_delete_and_ttl_deletions(emulator):
    _, endpoint, _ = emulator(); ddb = client(endpoint); table(ddb); enable(ddb)
    ddb.batch_write_item(RequestItems={'records': [{'PutRequest': {'Item': {'pk': {'S': key}, 'value': {'N': '1'}}}} for key in ['updated', 'deleted']]})
    ddb.put_item(TableName='records', Item={'pk': {'S': 'expired'}, 'expires': {'N': str(int(time.time()) - 1)}})
    original = recovery(ddb)['LatestRestorableDateTime']
    ddb.update_item(TableName='records', Key={'pk': {'S': 'updated'}}, UpdateExpression='ADD #v :one', ExpressionAttributeNames={'#v': 'value'}, ExpressionAttributeValues={':one': {'N': '1'}})
    ddb.batch_write_item(RequestItems={'records': [{'DeleteRequest': {'Key': {'pk': {'S': 'deleted'}}}}]})
    ddb.update_time_to_live(TableName='records', TimeToLiveSpecification={'Enabled': True, 'AttributeName': 'expires'})
    assert set(items(ddb)) == {'updated'}
    restore(ddb, 'before-delete', original); restore(ddb, 'after-delete')
    assert set(items(ddb, 'before-delete')) == {'updated', 'deleted', 'expired'}
    assert items(ddb, 'before-delete')['updated']['value'] == {'N': '1'}
    assert items(ddb, 'after-delete') == {'updated': {'pk': {'S': 'updated'}, 'value': {'N': '2'}}}


def test_retention_pruning_keeps_baseline_and_expansion_cannot_recover_expired_history(emulator):
    _, endpoint, database = emulator(); ddb = client(endpoint); table(ddb)
    put(ddb, 'stable', 'baseline'); enable(ddb, RecoveryPeriodInDays=1)
    put(ddb, 'changed', 'old'); put(ddb, 'changed', 'baseline')
    with sqlite3.connect(database) as db:
        for table_name in ['dynamodb_pitr_items', 'dynamodb_pitr_descriptions']:
            db.execute(f'UPDATE {table_name} SET created=created-3*86400')
        db.execute('UPDATE dynamodb_pitr SET earliest=earliest-3*86400,pruned=0')
    before = recovery(ddb)
    put(ddb, 'changed', 'current')
    restore(ddb, 'retained-baseline', dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=12))
    assert items(ddb, 'retained-baseline')['changed']['value'] == {'S': 'baseline'}
    assert items(ddb, 'retained-baseline')['stable']['value'] == {'S': 'baseline'}
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_pitr_items').fetchone()[0] == 3
    expanded = enable(ddb, RecoveryPeriodInDays=35)
    assert expanded['EarliestRestorableDateTime'] >= before['EarliestRestorableDateTime']
    with pytest.raises(ClientError, match='InvalidRestoreTimeException'):
        restore(ddb, 'expired-history', dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=2))
    restore(ddb, 'retained-latest')
    assert items(ddb, 'retained-latest')['changed']['value'] == {'S': 'current'}


def test_recovery_history_survives_s3_only_module_and_restore_failure_leaves_no_table(emulator):
    binary = os.environ.get('AWS_MOCK_S3_BINARY')
    if not binary: pytest.skip('Requires S3-only binary')
    process, endpoint, database = emulator(); ddb = client(endpoint); table(ddb); enable(ddb); put(ddb, 'saved', 'original')
    at = recovery(ddb)['LatestRestorableDateTime']; put(ddb, 'saved', 'changed')
    process.terminate(); process.wait(timeout=15)
    process, _, _ = emulator(executable=binary)
    process.terminate(); process.wait(timeout=15); emulator()
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_restored_item BEFORE INSERT ON dynamodb_items WHEN NEW.table_id!=(SELECT id FROM dynamodb_tables WHERE name='records') BEGIN SELECT RAISE(ABORT,'injected restore failure'); END")
    with pytest.raises(ClientError): restore(ddb, 'retry-restore', at)
    assert ddb.list_tables()['TableNames'] == ['records']
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_restored_item')
    restore(ddb, 'retry-restore', at)
    assert items(ddb, 'retry-restore')['saved']['value'] == {'S': 'original'}
    assert items(ddb)['saved']['value'] == {'S': 'changed'}


def test_restore_index_exclusion_billing_overrides_and_invalid_changes_are_atomic(emulator):
    _, endpoint, _ = emulator(); ddb = client(endpoint)
    ddb.create_table(TableName='records', BillingMode='PROVISIONED', ProvisionedThroughput={'ReadCapacityUnits': 5, 'WriteCapacityUnits': 8},
        KeySchema=[{'AttributeName': 'pk', 'KeyType': 'HASH'}, {'AttributeName': 'sk', 'KeyType': 'RANGE'}],
        AttributeDefinitions=[{'AttributeName': name, 'AttributeType': 'S'} for name in ['pk', 'sk', 'group', 'local']],
        GlobalSecondaryIndexes=[{'IndexName': 'by-group', 'KeySchema': [{'AttributeName': 'group', 'KeyType': 'HASH'}], 'Projection': {'ProjectionType': 'ALL'}, 'ProvisionedThroughput': {'ReadCapacityUnits': 3, 'WriteCapacityUnits': 4}}],
        LocalSecondaryIndexes=[{'IndexName': 'by-local', 'KeySchema': [{'AttributeName': 'pk', 'KeyType': 'HASH'}, {'AttributeName': 'local', 'KeyType': 'RANGE'}], 'Projection': {'ProjectionType': 'ALL'}}])
    body = {name: {'S': name} for name in ['pk', 'sk', 'group', 'local']}
    ddb.put_item(TableName='records', Item=body); enable(ddb)
    excluded = restore(ddb, 'without-indexes', BillingModeOverride='PAY_PER_REQUEST', GlobalSecondaryIndexOverride=[], LocalSecondaryIndexOverride=[])
    assert 'GlobalSecondaryIndexes' not in excluded and 'LocalSecondaryIndexes' not in excluded
    assert {value['AttributeName'] for value in excluded['AttributeDefinitions']} == {'pk', 'sk'}
    assert ddb.scan(TableName='without-indexes')['Items'] == [body]
    changed = restore(ddb, 'changed-capacity', ProvisionedThroughputOverride={'ReadCapacityUnits': 10, 'WriteCapacityUnits': 12},
        GlobalSecondaryIndexOverride=[{'IndexName': 'by-group', 'KeySchema': [{'AttributeName': 'group', 'KeyType': 'HASH'}], 'Projection': {'ProjectionType': 'KEYS_ONLY'}, 'ProvisionedThroughput': {'ReadCapacityUnits': 6, 'WriteCapacityUnits': 7}}])
    assert changed['ProvisionedThroughput']['ReadCapacityUnits'] == 10
    assert changed['GlobalSecondaryIndexes'][0]['ProvisionedThroughput']['WriteCapacityUnits'] == 7
    result = ddb.query(TableName='changed-capacity', IndexName='by-group', KeyConditionExpression='#g=:g', ExpressionAttributeNames={'#g': 'group'}, ExpressionAttributeValues={':g': {'S': 'group'}})
    assert result['Items'] == [{name: body[name] for name in ['pk', 'sk', 'group']}]
    existing = ddb.list_tables()['TableNames']
    for options in [
        {'BillingModeOverride': 'PAY_PER_REQUEST', 'ProvisionedThroughputOverride': {'ReadCapacityUnits': 1, 'WriteCapacityUnits': 1}},
        {'BillingModeOverride': 'PAY_PER_REQUEST', 'GlobalSecondaryIndexOverride': [{'IndexName': 'by-group', 'KeySchema': [{'AttributeName': 'group', 'KeyType': 'HASH'}], 'Projection': {'ProjectionType': 'ALL'}, 'ProvisionedThroughput': {'ReadCapacityUnits': 1, 'WriteCapacityUnits': 1}}]},
        {'SSESpecificationOverride': {'Enabled': True}},
        {'GlobalSecondaryIndexOverride': [{'IndexName': 'missing', 'KeySchema': [{'AttributeName': 'group', 'KeyType': 'HASH'}], 'Projection': {'ProjectionType': 'ALL'}}]},
    ]:
        with pytest.raises(ClientError): restore(ddb, 'invalid-override', **options)
        assert ddb.list_tables()['TableNames'] == existing
    assert ddb.scan(TableName='records')['Items'] == [body]


def test_history_finalize_failure_rolls_back_item_and_metadata(emulator):
    _, endpoint, database = emulator(); ddb = client(endpoint); table(ddb); enable(ddb)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_history_timestamp BEFORE UPDATE OF created ON dynamodb_pitr_items BEGIN SELECT RAISE(ABORT,'injected finalize failure'); END")
    with pytest.raises(ClientError): put(ddb, 'uncommitted', 'rejected')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_items').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM dynamodb_pitr_items').fetchone()[0] == 0
        db.execute('DROP TRIGGER reject_history_timestamp')
        db.execute("CREATE TRIGGER reject_metadata_timestamp BEFORE UPDATE OF created ON dynamodb_pitr_descriptions BEGIN SELECT RAISE(ABORT,'injected metadata finalize failure'); END")
    with pytest.raises(ClientError):
        ddb.update_table(TableName='records', BillingMode='PROVISIONED', ProvisionedThroughput={'ReadCapacityUnits': 5, 'WriteCapacityUnits': 8})
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_metadata_timestamp')
        assert db.execute('SELECT count(*) FROM dynamodb_pitr_descriptions').fetchone()[0] == 1
    assert ddb.describe_table(TableName='records')['Table']['BillingModeSummary']['BillingMode'] == 'PAY_PER_REQUEST'
    put(ddb, 'committed', 'retained'); restored = restore(ddb, 'after-retry')
    assert restored['BillingModeSummary']['BillingMode'] == 'PAY_PER_REQUEST'
    assert set(items(ddb, 'after-retry')) == {'committed'}
