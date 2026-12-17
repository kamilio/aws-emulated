"""Native inventory control plane persists scoped XML configurations and schedules."""
import copy
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_sns import client


def configuration(bucket, identifier='daily'):
    return dict(Id=identifier, IsEnabled=False, IncludedObjectVersions='All',
        Schedule={'Frequency': 'Daily'}, Filter={'Prefix': 'data/&<'},
        Destination={'S3BucketDestination': {'Bucket': f'arn:aws:s3:::{bucket}', 'Format': 'CSV',
            'Prefix': 'reports/&<', 'AccountId': '000000000000', 'Encryption': {'SSES3': {}}}},
        OptionalFields=['Size', 'LastModifiedDate', 'ETag', 'StorageClass', 'IsMultipartUploaded', 'EncryptionStatus'])


def put(api, bucket, value):
    return api.put_bucket_inventory_configuration(Bucket=bucket, Id=value['Id'], InventoryConfiguration=value)


def test_inventory_roundtrip_scope_restart_replacement_and_delete(emulator, name):
    process, endpoint, state = emulator()
    api = client(endpoint, 's3')
    api.create_bucket(Bucket=name)
    value = configuration(name+'-destination')  # Destination can be created later.
    put(api, name, value)
    assert api.get_bucket_inventory_configuration(Bucket=name, Id='daily')['InventoryConfiguration'] == value
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT next_run,last_run,last_error FROM s3_inventory').fetchone() == (2**63-1, None, None)
    with sqlite3.connect(state) as db:
        db.execute("UPDATE s3_inventory SET last_run=123,last_error='existing delivery error'")
    put(api, name, value)
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT next_run,last_run,last_error FROM s3_inventory').fetchone() == (2**63-1, 123, 'existing delivery error')
    process.kill(); process.wait(timeout=10); emulator()
    assert api.list_bucket_inventory_configurations(Bucket=name)['InventoryConfigurationList'] == [value]
    with pytest.raises(ClientError, match='AccessDenied'):
        client(endpoint, 's3', account='111111111111').get_bucket_inventory_configuration(Bucket=name, Id='daily')
    with pytest.raises(ClientError, match='AccessDenied'):
        api.get_bucket_inventory_configuration(Bucket=name, Id='daily', ExpectedBucketOwner='111111111111')
    changed = copy.deepcopy(value)
    changed['IncludedObjectVersions'] = 'Current'
    changed['Schedule']['Frequency'] = 'Weekly'
    changed.pop('Filter')
    changed.pop('OptionalFields')
    changed['Destination']['S3BucketDestination'].pop('Encryption')
    put(api, name, changed)
    assert api.get_bucket_inventory_configuration(Bucket=name, Id='daily')['InventoryConfiguration'] == changed
    api.delete_bucket_inventory_configuration(Bucket=name, Id='daily')
    api.delete_bucket_inventory_configuration(Bucket=name, Id='daily')
    with pytest.raises(ClientError, match='NoSuchConfiguration'):
        api.get_bucket_inventory_configuration(Bucket=name, Id='daily')
    assert not api.list_bucket_inventory_configurations(Bucket=name).get('InventoryConfigurationList')


def test_inventory_pagination_tokens_and_bucket_recreation(emulator, name):
    process, endpoint, state = emulator()
    api = client(endpoint, 's3')
    api.create_bucket(Bucket=name)
    for i in range(101):
        put(api, name, configuration(name, f'job-{i:03}'))
    first = api.list_bucket_inventory_configurations(Bucket=name)
    assert len(first['InventoryConfigurationList']) == 100 and first['IsTruncated']
    token = first['NextContinuationToken']
    process.kill(); process.wait(timeout=10); emulator()
    last = api.list_bucket_inventory_configurations(Bucket=name, ContinuationToken=token)
    assert last['ContinuationToken'] == token and not last['IsTruncated']
    assert [row['Id'] for row in last['InventoryConfigurationList']] == ['job-100']
    api.create_bucket(Bucket=name+'-other')
    with pytest.raises(ClientError, match='InvalidArgument'):
        api.list_bucket_inventory_configurations(Bucket=name+'-other', ContinuationToken=token)
    api.delete_bucket(Bucket=name)
    api.create_bucket(Bucket=name)
    with pytest.raises(ClientError, match='InvalidArgument'):
        api.list_bucket_inventory_configurations(Bucket=name, ContinuationToken=token)
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM s3_inventory').fetchone()[0] == 0


def test_inventory_validation_is_atomic_and_unsupported_options_are_explicit(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint, 's3')
    api.create_bucket(Bucket=name)
    original = configuration(name)
    put(api, name, original)
    changes = [({'Schedule': {'Frequency': 'Hourly'}}, 'InvalidArgument'),
               ({'IncludedObjectVersions': 'Newest'}, 'InvalidArgument'),
               ({'OptionalFields': ['Size', 'Size']}, 'InvalidArgument'),
               ({'OptionalFields': ['NotAField']}, 'InvalidArgument'),
               ({'OptionalFields': ['ReplicationStatus']}, 'NotImplemented')]
    for fields, error in changes:
        with pytest.raises(ClientError, match=error):
            put(api, name, original | fields)
    for target, error in [({'Format': 'Parquet'}, 'NotImplemented'),
                          ({'Encryption': {'SSEKMS': {'KeyId': 'local-key'}}}, 'NotImplemented'),
                          ({'Bucket': name}, 'InvalidArgument'),
                          ({'AccountId': '111111111111'}, 'NotImplemented')]:
        bad = copy.deepcopy(original)
        bad['Destination']['S3BucketDestination'].update(target)
        with pytest.raises(ClientError, match=error):
            put(api, name, bad)
    with pytest.raises(ClientError, match='InvalidArgument'):
        api.put_bucket_inventory_configuration(Bucket=name, Id='different', InventoryConfiguration=original)
    assert api.get_bucket_inventory_configuration(Bucket=name, Id='daily')['InventoryConfiguration'] == original


def test_inventory_xml_rejects_duplicate_fields_and_stray_container_text(emulator, name):
    import requests
    _, endpoint, _ = emulator()
    api = client(endpoint, 's3')
    api.create_bucket(Bucket=name)
    base = ('<InventoryConfiguration><Id>daily</Id><IsEnabled>false</IsEnabled>'
            '<IncludedObjectVersions>Current</IncludedObjectVersions>'
            '<Schedule><Frequency>Daily</Frequency></Schedule>'
            f'<Destination><S3BucketDestination><Bucket>arn:aws:s3:::{name}</Bucket>'
            '<Format>CSV</Format></S3BucketDestination></Destination>{}</InventoryConfiguration>')
    for extra in ['<OptionalFields>unexpected<Field>Size</Field></OptionalFields>',
                  '<IsEnabled>true</IsEnabled>', '<Unknown/>']:
        response = requests.put(endpoint+'/'+name+'?inventory&id=daily', data=base.format(extra), timeout=10)
        assert response.status_code == 400 and '<Code>InvalidArgument</Code>' in response.text
    with pytest.raises(ClientError, match='NoSuchConfiguration'):
        api.get_bucket_inventory_configuration(Bucket=name, Id='daily')
