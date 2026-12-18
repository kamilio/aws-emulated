"""Native S3 Metadata control plane uses boto3's V1 and V2 XML shapes."""
import pytest
from botocore.exceptions import ClientError
from test_sns import client


def configuration():
    return {
        'JournalTableConfiguration': {
            'RecordExpiration': {'Expiration': 'ENABLED', 'Days': 7},
            'EncryptionConfiguration': {'SseAlgorithm': 'AES256'},
        },
        'InventoryTableConfiguration': {'ConfigurationState': 'ENABLED'},
        'AnnotationTableConfiguration': {
            'ConfigurationState': 'ENABLED',
            'Role': 'arn:aws:iam::000000000000:role/metadata-annotations',
        },
    }


def test_metadata_v2_updates_restart_and_delete(emulator, name):
    process, endpoint, _ = emulator()
    api = client(endpoint, 's3')
    api.create_bucket(Bucket=name)
    value = configuration()
    api.create_bucket_metadata_configuration(Bucket=name, MetadataConfiguration=value)
    result = api.get_bucket_metadata_configuration(Bucket=name)['GetBucketMetadataConfigurationResult']['MetadataConfigurationResult']
    destination = result['DestinationResult']
    assert destination['TableBucketType'] == 'aws'
    assert destination['TableBucketArn'].startswith('arn:aws:s3tables:us-east-1:000000000000:bucket/')
    assert destination['TableNamespace']
    journal = result['JournalTableConfigurationResult']
    assert journal['RecordExpiration'] == value['JournalTableConfiguration']['RecordExpiration']
    assert journal['TableName'] and journal['TableArn']
    assert result['InventoryTableConfigurationResult']['ConfigurationState'] == 'ENABLED'
    assert result['AnnotationTableConfigurationResult']['ConfigurationState'] == 'ENABLED'
    assert result['AnnotationTableConfigurationResult']['Role'] == value['AnnotationTableConfiguration']['Role']
    expiration = {'Expiration': 'ENABLED', 'Days': 365}
    api.update_bucket_metadata_journal_table_configuration(Bucket=name,
        JournalTableConfiguration={'RecordExpiration': expiration})
    api.update_bucket_metadata_inventory_table_configuration(Bucket=name,
        InventoryTableConfiguration={'ConfigurationState': 'DISABLED'})
    api.update_bucket_metadata_annotation_table_configuration(Bucket=name,
        AnnotationTableConfiguration={'ConfigurationState': 'DISABLED'})
    changed = api.get_bucket_metadata_configuration(Bucket=name)['GetBucketMetadataConfigurationResult']['MetadataConfigurationResult']
    assert changed['JournalTableConfigurationResult']['RecordExpiration'] == expiration
    assert changed['JournalTableConfigurationResult']['TableArn'] == journal['TableArn']
    assert changed['InventoryTableConfigurationResult']['ConfigurationState'] == 'DISABLED'
    assert changed['AnnotationTableConfigurationResult']['ConfigurationState'] == 'DISABLED'
    assert changed['DestinationResult'] == destination
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_bucket_metadata_configuration(Bucket=name)['GetBucketMetadataConfigurationResult']['MetadataConfigurationResult'] == changed
    api.update_bucket_metadata_journal_table_configuration(Bucket=name,
        JournalTableConfiguration={'RecordExpiration': {'Expiration': 'DISABLED'}})
    assert api.get_bucket_metadata_configuration(Bucket=name)['GetBucketMetadataConfigurationResult']['MetadataConfigurationResult']['JournalTableConfigurationResult']['RecordExpiration'] == {'Expiration': 'DISABLED'}
    api.delete_bucket_metadata_configuration(Bucket=name)
    api.delete_bucket_metadata_configuration(Bucket=name)
    with pytest.raises(ClientError, match='NoSuchConfiguration'):
        api.get_bucket_metadata_configuration(Bucket=name)
    api.create_bucket(Bucket=name + '-cleanup')
    api.create_bucket_metadata_configuration(Bucket=name + '-cleanup', MetadataConfiguration=value)
    api.delete_bucket(Bucket=name + '-cleanup')
    api.create_bucket(Bucket=name + '-cleanup')
    with pytest.raises(ClientError, match='NoSuchConfiguration'):
        api.get_bucket_metadata_configuration(Bucket=name + '-cleanup')


def test_metadata_v1_destination_restart_and_delete(emulator, name):
    process, endpoint, _ = emulator()
    api = client(endpoint, 's3')
    api.create_bucket(Bucket=name)
    destination = {'TableBucketArn': 'arn:aws:s3tables:us-east-1:000000000000:bucket/metadata-fixture',
                   'TableName': 'object_metadata'}
    api.create_bucket_metadata_table_configuration(Bucket=name,
        MetadataTableConfiguration={'S3TablesDestination': destination})
    result = api.get_bucket_metadata_table_configuration(Bucket=name)['GetBucketMetadataTableConfigurationResult']
    returned = result['MetadataTableConfigurationResult']['S3TablesDestinationResult']
    assert returned['TableBucketArn'] == destination['TableBucketArn']
    assert returned['TableName'] == destination['TableName']
    assert returned['TableNamespace'] == 'aws_s3_metadata'
    assert returned['TableArn'].startswith(destination['TableBucketArn'] + '/table/')
    assert result['Status']
    v2 = api.get_bucket_metadata_configuration(Bucket=name)['GetBucketMetadataConfigurationResult']['MetadataConfigurationResult']
    assert v2['DestinationResult']['TableBucketType'] == 'customer'
    assert v2['DestinationResult']['TableBucketArn'] == destination['TableBucketArn']
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_bucket_metadata_table_configuration(Bucket=name)['GetBucketMetadataTableConfigurationResult'] == result
    api.delete_bucket_metadata_table_configuration(Bucket=name)
    api.delete_bucket_metadata_table_configuration(Bucket=name)
    with pytest.raises(ClientError, match='NoSuchConfiguration'):
        api.get_bucket_metadata_table_configuration(Bucket=name)


@pytest.mark.parametrize('expiration', [
    {'Expiration': 'OTHER'},
    {'Expiration': 'ENABLED'},
    {'Expiration': 'ENABLED', 'Days': 6},
    {'Expiration': 'ENABLED', 'Days': 2147483648},
    {'Expiration': 'DISABLED', 'Days': 7},
])
def test_metadata_expiration_validation_preserves_configuration(emulator, name, expiration):
    _, endpoint, _ = emulator()
    api = client(endpoint, 's3')
    api.create_bucket(Bucket=name)
    bad = configuration()
    bad['JournalTableConfiguration']['RecordExpiration'] = expiration
    with pytest.raises(ClientError, match='InvalidArgument'):
        api.create_bucket_metadata_configuration(Bucket=name, MetadataConfiguration=bad)
    with pytest.raises(ClientError, match='NoSuchConfiguration'):
        api.get_bucket_metadata_configuration(Bucket=name)
    api.create_bucket_metadata_configuration(Bucket=name, MetadataConfiguration=configuration())
    original = api.get_bucket_metadata_configuration(Bucket=name)['GetBucketMetadataConfigurationResult']
    with pytest.raises(ClientError, match='InvalidArgument'):
        api.update_bucket_metadata_journal_table_configuration(Bucket=name,
            JournalTableConfiguration={'RecordExpiration': expiration})
    assert api.get_bucket_metadata_configuration(Bucket=name)['GetBucketMetadataConfigurationResult'] == original


def test_metadata_invalid_states_and_encryption_are_atomic(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint, 's3')
    api.create_bucket(Bucket=name)
    bad = configuration()
    bad['JournalTableConfiguration']['EncryptionConfiguration'] = {'SseAlgorithm': 'unknown'}
    with pytest.raises(ClientError, match='InvalidArgument'):
        api.create_bucket_metadata_configuration(Bucket=name, MetadataConfiguration=bad)
    api.create_bucket_metadata_configuration(Bucket=name, MetadataConfiguration=configuration())
    original = api.get_bucket_metadata_configuration(Bucket=name)['GetBucketMetadataConfigurationResult']
    for method, field in [
        (api.update_bucket_metadata_inventory_table_configuration, 'InventoryTableConfiguration'),
        (api.update_bucket_metadata_annotation_table_configuration, 'AnnotationTableConfiguration'),
    ]:
        for invalid in [{'ConfigurationState': 'OTHER'},
                        {'ConfigurationState': 'ENABLED', 'EncryptionConfiguration': {'SseAlgorithm': 'unknown'}}]:
            with pytest.raises(ClientError, match='InvalidArgument'):
                method(Bucket=name, **{field: invalid})
            assert api.get_bucket_metadata_configuration(Bucket=name)['GetBucketMetadataConfigurationResult'] == original


def test_metadata_v1_destination_validation(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint, 's3')
    api.create_bucket(Bucket=name)
    for destination in [
        {'TableBucketArn': 'not-an-arn', 'TableName': 'metadata'},
        {'TableBucketArn': 'arn:aws:s3tables:us-west-2:000000000000:bucket/fixture', 'TableName': 'metadata'},
        {'TableBucketArn': 'arn:aws:s3tables:us-east-1:222222222222:bucket/fixture', 'TableName': 'metadata'},
        {'TableBucketArn': 'arn:aws:s3tables:us-east-1:000000000000:bucket/fixture', 'TableName': 'Bad-Name'},
    ]:
        with pytest.raises(ClientError, match='InvalidArgument'):
            api.create_bucket_metadata_table_configuration(Bucket=name,
                MetadataTableConfiguration={'S3TablesDestination': destination})
    with pytest.raises(ClientError, match='NoSuchConfiguration'):
        api.get_bucket_metadata_table_configuration(Bucket=name)


def test_metadata_bucket_scope_and_missing_configuration_updates(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint, 's3')
    api.create_bucket(Bucket=name)
    api.create_bucket(Bucket=name + '-other')
    api.create_bucket_metadata_configuration(Bucket=name, MetadataConfiguration=configuration())
    other = client(endpoint, 's3', account='222222222222')
    with pytest.raises(ClientError, match='AccessDenied'):
        other.get_bucket_metadata_configuration(Bucket=name)
    for getter in [api.get_bucket_metadata_configuration, api.get_bucket_metadata_table_configuration]:
        with pytest.raises(ClientError, match='NoSuchConfiguration'):
            getter(Bucket=name + '-other')
        with pytest.raises(ClientError, match='NoSuchBucket'):
            getter(Bucket=name + '-missing')
    for method, field, value in [
        (api.update_bucket_metadata_journal_table_configuration, 'JournalTableConfiguration',
         {'RecordExpiration': {'Expiration': 'DISABLED'}}),
        (api.update_bucket_metadata_inventory_table_configuration, 'InventoryTableConfiguration',
         {'ConfigurationState': 'ENABLED'}),
        (api.update_bucket_metadata_annotation_table_configuration, 'AnnotationTableConfiguration',
         {'ConfigurationState': 'ENABLED'}),
    ]:
        with pytest.raises(ClientError, match='NoSuchConfiguration'):
            method(Bucket=name + '-other', **{field: value})
    api.delete_bucket_metadata_configuration(Bucket=name + '-other')
    assert api.get_bucket_metadata_configuration(Bucket=name)['GetBucketMetadataConfigurationResult']['MetadataConfigurationResult']['JournalTableConfigurationResult']['RecordExpiration']['Days'] == 7


def test_metadata_version_conflicts_preserve_existing_configuration(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint, 's3')
    api.create_bucket(Bucket=name)
    api.create_bucket_metadata_configuration(Bucket=name, MetadataConfiguration=configuration())
    original = api.get_bucket_metadata_configuration(Bucket=name)['GetBucketMetadataConfigurationResult']
    with pytest.raises(ClientError, match='Conflict'):
        api.create_bucket_metadata_configuration(Bucket=name, MetadataConfiguration=configuration())
    with pytest.raises(ClientError, match='Conflict'):
        api.create_bucket_metadata_table_configuration(Bucket=name, MetadataTableConfiguration={
            'S3TablesDestination': {'TableBucketArn': 'arn:aws:s3tables:us-east-1:000000000000:bucket/fixture',
                                    'TableName': 'metadata'}})
    for method in [api.get_bucket_metadata_table_configuration, api.delete_bucket_metadata_table_configuration]:
        with pytest.raises(ClientError) as error:
            method(Bucket=name)
        assert error.value.response['ResponseMetadata']['HTTPStatusCode'] == 405
    assert api.get_bucket_metadata_configuration(Bucket=name)['GetBucketMetadataConfigurationResult'] == original


def test_metadata_retains_tables_after_disabling_and_deleting(emulator, name):
    process, endpoint, _ = emulator()
    api = client(endpoint, 's3')
    api.create_bucket(Bucket=name)

    def result():
        return api.get_bucket_metadata_configuration(Bucket=name)['GetBucketMetadataConfigurationResult']['MetadataConfigurationResult']

    value = {'JournalTableConfiguration': {'RecordExpiration': {'Expiration': 'DISABLED'}}}
    api.create_bucket_metadata_configuration(Bucket=name, MetadataConfiguration=value)
    journal = result()['JournalTableConfigurationResult']
    assert journal['TableName'] == 'journal' and journal['TableStatus'] == 'ACTIVE'
    enable = {'ConfigurationState': 'ENABLED'}
    api.update_bucket_metadata_inventory_table_configuration(Bucket=name, InventoryTableConfiguration=enable)
    inventory = result()['InventoryTableConfigurationResult']
    assert inventory['TableName'] == 'inventory' and inventory['TableStatus'] == 'ACTIVE'
    api.update_bucket_metadata_inventory_table_configuration(Bucket=name,
        InventoryTableConfiguration={'ConfigurationState': 'DISABLED'})
    api.update_bucket_metadata_inventory_table_configuration(Bucket=name, InventoryTableConfiguration=enable)
    collision = result()['InventoryTableConfigurationResult']
    assert collision['TableArn'] == inventory['TableArn'] and collision['TableStatus'] == 'FAILED'
    assert collision['Error']['ErrorCode'] == 'InventoryTableAlreadyExists'
    api.delete_bucket_metadata_configuration(Bucket=name)
    process.terminate()
    process.wait(timeout=10)
    emulator()
    api.create_bucket_metadata_configuration(Bucket=name, MetadataConfiguration=value)
    collision = result()['JournalTableConfigurationResult']
    assert collision['TableArn'] == journal['TableArn'] and collision['TableStatus'] == 'FAILED'
    assert collision['Error']['ErrorCode'] == 'JournalTableAlreadyExists'


def test_metadata_customer_destination_collision_and_v2_delete(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint, 's3')
    destination = {'TableBucketArn': 'arn:aws:s3tables:us-east-1:000000000000:bucket/fixture',
                   'TableName': 'shared'}
    for bucket in [name, name + '-other']:
        api.create_bucket(Bucket=bucket)
        api.create_bucket_metadata_table_configuration(Bucket=bucket,
            MetadataTableConfiguration={'S3TablesDestination': destination})
        result = api.get_bucket_metadata_table_configuration(Bucket=bucket)['GetBucketMetadataTableConfigurationResult']
        if bucket == name:
            assert result['Status'] == 'ACTIVE'
        else:
            assert result['Status'] == 'FAILED' and result['Error']['ErrorCode'] == 'TableAlreadyExists'
        api.delete_bucket_metadata_configuration(Bucket=bucket)
        with pytest.raises(ClientError, match='NoSuchConfiguration'):
            api.get_bucket_metadata_table_configuration(Bucket=bucket)


def test_metadata_uses_bucket_region_and_rejects_directory_buckets(emulator, name):
    from test_s3_directory_buckets import client as directory_client, create_directory

    _, endpoint, _ = emulator()
    api = client(endpoint, 's3', account='123456789012', region='us-west-2')
    bucket = name + '.west'
    api.create_bucket(Bucket=bucket, CreateBucketConfiguration={'LocationConstraint': 'us-west-2'})
    value = configuration()
    del value['AnnotationTableConfiguration']
    encryption = {'SseAlgorithm': 'aws:kms', 'KmsKeyArn': 'arn:aws:kms:us-east-1:123456789012:key/example'}
    value['JournalTableConfiguration']['EncryptionConfiguration'] = encryption
    with pytest.raises(ClientError, match='InvalidArgument'):
        api.create_bucket_metadata_configuration(Bucket=bucket, MetadataConfiguration=value)
    encryption['KmsKeyArn'] = 'arn:aws:kms:us-west-2:123456789012:key/example'
    api.create_bucket_metadata_configuration(Bucket=bucket, MetadataConfiguration=value)
    result = api.get_bucket_metadata_configuration(Bucket=bucket)['GetBucketMetadataConfigurationResult']['MetadataConfigurationResult']
    assert result['DestinationResult'] == {'TableBucketType': 'aws',
        'TableBucketArn': 'arn:aws:s3tables:us-west-2:123456789012:bucket/aws-s3',
        'TableNamespace': 'b_' + name + '_west'}
    directory = directory_client(endpoint)
    bucket = name + '--use1-az1--x-s3'
    create_directory(directory, bucket)
    with pytest.raises(ClientError, match='MethodNotAllowed'):
        directory.create_bucket_metadata_configuration(Bucket=bucket, MetadataConfiguration=configuration())
