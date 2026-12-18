"""Derived compliance inventory is delivered through resource data syncs."""
from test_ssm import client
from test_ssm_compliance import NODE, OTHER, TYPE, item, report
from test_ssm_compliance_inventory import ITEM, SUMMARY
from test_ssm_instances import upload
from test_ssm_inventory_export import BUCKET, DEST, rows, status


def key(kind, node=NODE, prefix='daily', region='us-east-1'):
    resource = 'ManagedInstance' if node.startswith('mi-') else 'EC2Instance'
    return (f'{prefix}/{kind}/accountid=000000000000/region={region}/'
            f'resourcetype={resource}/{node}.json')


def test_compliance_backfill_replacement_and_clear(emulator):
    _, endpoint, _ = emulator()
    api, s3 = client(endpoint), client(endpoint, 's3')
    s3.create_bucket(Bucket=BUCKET)
    upload(api, NODE)
    report(api, NODE, [item('passed'), item('failed', 'NON_COMPLIANT', 'HIGH')])
    api.create_resource_data_sync(SyncName='daily', SyncType='SyncToDestination',
                                  S3Destination=DEST)
    for kind in (ITEM, SUMMARY):
        expected = api.list_inventory_entries(InstanceId=NODE, TypeName=kind)['Entries']
        assert rows(s3, key(kind)) == [dict(row, ResourceId=NODE) for row in expected]
    assert {row['Id'] for row in rows(s3, key(ITEM))} == {'passed', 'failed'}
    summary, = rows(s3, key(SUMMARY))
    assert summary['ComplianceType'] == TYPE
    assert summary['Status'] == 'NON_COMPLIANT'
    assert summary['CompliantLowCount'] == summary['NonCompliantHighCount'] == '1'
    assert status(api)['LastStatus'] == 'Successful'

    report(api, NODE, [item('replacement', severity='MEDIUM')])
    replacement, = rows(s3, key(ITEM))
    assert replacement['Id'] == 'replacement'
    assert replacement['ResourceId'] == NODE
    summary, = rows(s3, key(SUMMARY))
    assert summary['Status'] == 'COMPLIANT'
    assert summary['CompliantMediumCount'] == '1'
    assert summary['CompliantLowCount'] == summary['NonCompliantHighCount'] == '0'

    report(api, NODE, [])
    for kind in (ITEM, SUMMARY):
        assert s3.get_object(Bucket=BUCKET, Key=key(kind))['Body'].read() == b''
    assert status(api)['LastStatus'] == 'Successful'


def test_compliance_failed_bucket_recovers_all_nodes(emulator):
    _, endpoint, _ = emulator()
    api, s3 = client(endpoint), client(endpoint, 's3')
    for node in (NODE, OTHER):
        upload(api, node)
    api.create_resource_data_sync(SyncName='daily', S3Destination=DEST)
    report(api, OTHER, [item('pending', 'NON_COMPLIANT', 'HIGH')])
    report(api, NODE, [item('old')])
    failed = status(api)
    assert failed['LastStatus'] == 'Failed'
    assert 'NoSuchBucket' in failed['LastSyncStatusMessage']
    assert 'LastSuccessfulSyncTime' not in failed
    assert api.list_inventory_entries(InstanceId=OTHER, TypeName=ITEM)['Entries'][0]['Id'] == 'pending'

    s3.create_bucket(Bucket=BUCKET)
    report(api, NODE, [item('fresh')])
    for node, identifier in ((NODE, 'fresh'), (OTHER, 'pending')):
        exported, = rows(s3, key(ITEM, node))
        assert exported['Id'] == identifier
        assert exported['ResourceId'] == node
        summary, = rows(s3, key(SUMMARY, node))
        assert summary['ResourceId'] == node
        assert summary['Status'] == ('COMPLIANT' if node == NODE else 'NON_COMPLIANT')
    recovered = status(api)
    assert recovered['LastStatus'] == 'Successful'
    assert 'LastSyncStatusMessage' not in recovered
    assert recovered['LastSuccessfulSyncTime'] == recovered['LastSyncTime'] >= failed['LastSyncTime']


def test_compliance_export_account_region_and_stop_isolation(emulator):
    _, endpoint, _ = emulator()
    api, s3 = client(endpoint), client(endpoint, 's3')
    s3.create_bucket(Bucket=BUCKET)
    upload(api, NODE)
    report(api, NODE, [item('local')])
    scoped_clients = (client(endpoint, region='us-west-2'),
                      client(endpoint, account='111111111111'))
    for scoped in scoped_clients:
        upload(scoped, OTHER)
        report(scoped, OTHER, [item('foreign')])
    api.create_resource_data_sync(SyncName='daily', S3Destination=DEST)
    before = {kind: rows(s3, key(kind)) for kind in (ITEM, SUMMARY)}
    for kind in (ITEM, SUMMARY):
        objects = s3.list_objects_v2(Bucket=BUCKET, Prefix=f'daily/{kind}/')['Contents']
        assert [obj['Key'] for obj in objects] == [key(kind)]
    for scoped in scoped_clients:
        report(scoped, OTHER, [item('foreign-update')])
    for kind in (ITEM, SUMMARY):
        assert rows(s3, key(kind)) == before[kind]
        assert s3.list_objects_v2(Bucket=BUCKET, Prefix=f'daily/{kind}/')['KeyCount'] == 1
    api.delete_resource_data_sync(SyncName='daily')
    report(api, NODE, [item('after-stop')])
    for kind in (ITEM, SUMMARY):
        assert rows(s3, key(kind)) == before[kind]


def test_compliance_failed_destination_does_not_block_other_sync(emulator):
    _, endpoint, _ = emulator()
    api, s3 = client(endpoint), client(endpoint, 's3')
    s3.create_bucket(Bucket=BUCKET)
    upload(api, NODE)
    api.create_resource_data_sync(SyncName='bad', S3Destination=dict(DEST, BucketName='missing-compliance'))
    api.create_resource_data_sync(SyncName='good', S3Destination=DEST)
    report(api, NODE, [item('delivered')])
    states = {row['SyncName']: row for row in api.list_resource_data_sync()['ResourceDataSyncItems']}
    assert states['bad']['LastStatus'] == 'Failed'
    assert 'NoSuchBucket' in states['bad']['LastSyncStatusMessage']
    assert states['good']['LastStatus'] == 'Successful'
    exported, = rows(s3, key(ITEM))
    assert exported['Id'] == 'delivered'
    summary, = rows(s3, key(SUMMARY))
    assert summary['CompliantLowCount'] == '1'


def test_failed_clear_is_atomic_and_retried_after_restart(emulator):
    import sqlite3

    process, endpoint, database = emulator()
    api, s3 = client(endpoint), client(endpoint, 's3')
    s3.create_bucket(Bucket=BUCKET)
    api.create_resource_data_sync(SyncName='daily', S3Destination=DEST)
    report(api, NODE, [item('old')])
    before = {kind: rows(s3, key(kind)) for kind in (ITEM, SUMMARY)}
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER fail_summary BEFORE INSERT ON s3_objects
            WHEN NEW.key LIKE 'daily/AWS:ComplianceSummary/%'
            BEGIN SELECT RAISE(FAIL, 'summary interrupted'); END""")
    report(api, NODE, [])
    assert status(api)['LastStatus'] == 'Failed'
    assert api.list_inventory_entries(InstanceId=NODE, TypeName=ITEM)['Entries'] == []
    for kind in (ITEM, SUMMARY):
        assert rows(s3, key(kind)) == before[kind]
    process.terminate()
    process.wait(timeout=15)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_summary')
    emulator()
    upload(api, OTHER)
    assert status(api)['LastStatus'] == 'Successful'
    for kind in (ITEM, SUMMARY):
        assert rows(s3, key(kind)) == []


def test_incremental_sync_writes_only_changed_nodes_once(emulator):
    _, endpoint, _ = emulator()
    api, s3 = client(endpoint), client(endpoint, 's3')
    s3.create_bucket(Bucket=BUCKET)
    s3.put_bucket_versioning(Bucket=BUCKET, VersioningConfiguration={'Status': 'Enabled'})
    for node in (NODE, OTHER):
        upload(api, node)
        report(api, node, [item('old')], ItemContentHash='original')
    api.create_resource_data_sync(SyncName='daily', S3Destination=DEST)
    report(api, NODE, [item('ignored')], ItemContentHash='original')
    report(api, NODE, [item('new')], ItemContentHash='new')
    versions = s3.list_object_versions(Bucket=BUCKET, Prefix='daily/')['Versions']
    for kind in (ITEM, SUMMARY):
        assert sum(v['Key'] == key(kind) for v in versions) == 2
        assert sum(v['Key'] == key(kind, OTHER) for v in versions) == 1
    assert [row['Id'] for row in rows(s3, key(ITEM))] == ['new']
