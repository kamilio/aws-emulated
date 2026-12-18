import gzip
import json
import re
from datetime import datetime, timezone

import pytest
from botocore.exceptions import ClientError
from test_kinesis_queues_channels import channel, eventually, stream
from test_sns import client


def storage(template, compression='NONE'):
    return {
        'BucketARN': 'arn:aws:s3:::archive-records',
        'ExpectedBucketOwner': '000000000000',
        'CompressionType': compression,
        'StorageClass': 'STANDARD',
        'OutputKeyTemplate': template,
    }


def create(api, source, template, compression='NONE'):
    return api.create_channel(
        ChannelName='archive',
        ServiceExecutionRoleARN='arn:aws:iam::000000000000:role/delivery',
        StreamConfigurationList=[{'StreamARN': source, 'RecordConfiguration': {'RecordFormatType': 'JSON'}}],
        S3DestinationConfiguration={'DataFreshnessInSeconds': 1, 'StorageConfiguration': storage(template, compression)},
    )['ChannelDescription']


def objects(s3, count=1):
    return eventually(
        lambda: s3.list_objects_v2(Bucket='archive-records').get('Contents', []),
        lambda values: len(values) == count,
    )


def test_channel_default_template_uses_utc_and_channel_identity(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'kinesis')
    s3 = client(endpoint, 's3')
    source = stream(api)
    s3.create_bucket(Bucket='archive-records')
    arn = channel(api, source, compression='GZIP')
    identity = api.describe_channel(ChannelARN=arn)['ChannelDescription']['ChannelId']
    before = datetime.now(timezone.utc)
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'{"value":1}')
    key = objects(s3)[0]['Key']
    after = datetime.now(timezone.utc)
    prefix = f'kinesis-channel/archive/{identity}/'
    assert key.startswith(prefix)
    match = re.fullmatch(r'(\d{4}/\d{2}/\d{2}/\d{2})/archive-' + re.escape(identity) + r'-(\d{4}-\d{2}-\d{2}-\d{2}-\d{2})(.{1,38})\.gz', key[len(prefix):])
    assert match, key
    timestamp = datetime.strptime(match[2], '%Y-%m-%d-%H-%M').replace(tzinfo=timezone.utc)
    assert before.replace(second=0, microsecond=0) <= timestamp <= after
    assert timestamp.strftime('%Y/%m/%d/%H') == match[1]
    assert json.loads(gzip.decompress(s3.get_object(Bucket='archive-records', Key=key)['Body'].read())) == {'value': 1}


def test_channel_custom_template_variables_and_literals(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'kinesis')
    s3 = client(endpoint, 's3')
    source = stream(api)
    s3.create_bucket(Bucket='archive-records')
    template = "data/stream=!{stream-name}/!{channel-name}/!{channel-id}/!{yyyy}/!{yy}/!{MM}/!{dd}/!{HH}/!{mm}/a-Z_9!'*()!{extension:.json}"
    description = create(api, source, template)
    assert description['S3DestinationConfiguration']['StorageConfiguration']['OutputKeyTemplate'] == template
    before = datetime.now(timezone.utc)
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'{"value":1}')
    key = objects(s3)[0]['Key']
    after = datetime.now(timezone.utc)
    prefix = f"data/stream=events/archive/{description['ChannelId']}/"
    assert key.startswith(prefix)
    match = re.fullmatch(r"(\d{4})/(\d{2})/(\d{2})/(\d{2})/(\d{2})/(\d{2})/a-Z_9!'\*\(\)(.{1,38})\.json", key[len(prefix):])
    assert match, key
    year, short_year, month, day, hour, minute = match.groups()[:6]
    assert short_year == year[2:]
    timestamp = datetime(int(year), int(month), int(day), int(hour), int(minute), tzinfo=timezone.utc)
    assert before.replace(second=0, microsecond=0) <= timestamp <= after


@pytest.mark.parametrize('compression,extension,ending,magic', [
    ('NONE', '!{extension}', '', b'{'),
    ('GZIP', '!{extension}', '.gz', b'\x1f\x8b'),
    ('ZSTD', '!{extension}', '.zst', b'\x28\xb5\x2f\xfd'),
    ('NONE', '!{extension:.json}', '.json', b'{'),
    ('GZIP', '!{extension:.json}', '.json', b'\x1f\x8b'),
    ('GZIP', '!{extension:.json.gz}', '.json.gz', b'\x1f\x8b'),
    ('ZSTD', '!{extension:.json.zst}', '.json.zst', b'\x28\xb5\x2f\xfd'),
])
def test_channel_template_extensions_preserve_compression(emulator, compression, extension, ending, magic):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'kinesis')
    s3 = client(endpoint, 's3')
    source = stream(api)
    s3.create_bucket(Bucket='archive-records')
    create(api, source, 'records' + extension, compression)
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'{"value":1}')
    key = objects(s3)[0]['Key']
    assert re.fullmatch('records' + r'.{1,38}' + re.escape(ending), key), key
    assert s3.get_object(Bucket='archive-records', Key=key)['Body'].read().startswith(magic)


def test_channel_constant_template_unique_after_restart_and_dlq_unchanged(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'kinesis')
    s3 = client(endpoint, 's3')
    source = stream(api)
    s3.create_bucket(Bucket='archive-records')
    description = create(api, source, 'constant')
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'{"value":1}')
    first = objects(s3)[0]['Key']
    api.update_channel(ChannelARN=description['ChannelARN'], S3DestinationConfiguration={'DataFreshnessInSeconds': 1})
    eventually(lambda: api.describe_channel(ChannelARN=description['ChannelARN']), lambda response: response['ChannelDescription']['ChannelStatus'] == 'ACTIVE')
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.describe_channel(ChannelARN=description['ChannelARN'])['ChannelDescription']['S3DestinationConfiguration']['StorageConfiguration']['OutputKeyTemplate'] == 'constant'
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'{"value":2}')
    keys = [item['Key'] for item in objects(s3, 2)]
    assert first in keys
    assert len(set(keys)) == 2
    assert all(re.fullmatch(r'constant.{1,38}', key) for key in keys)
    assert sorted(json.loads(s3.get_object(Bucket='archive-records', Key=key)['Body'].read())['value'] for key in keys) == [1, 2]
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'bad')
    error = next(item['Key'] for item in objects(s3, 3) if item['Key'].startswith('errors/'))
    assert re.fullmatch(r'errors/' + re.escape(description['ChannelId']) + r'/\d+-\d+\.json', error)
    assert json.loads(s3.get_object(Bucket='archive-records', Key=error)['Body'].read())['rawData'] == 'YmFk'


@pytest.mark.parametrize('template,compression', [
    ('/data/!{channel-name}!{extension}', 'NONE'),
    ('data/../records', 'NONE'),
    ('data/a..b/records', 'NONE'),
    ('data/./records', 'NONE'),
    ('./records', 'NONE'),
    ('data/.', 'NONE'),
    ('data//records', 'NONE'),
    ('data/!{partition-id}', 'NONE'),
    ('data/!{yyyy', 'NONE'),
    ('data/!{}', 'NONE'),
    ('data/{yyyy}', 'NONE'),
    ('data/records space', 'NONE'),
    ('data/records:json', 'NONE'),
    ('data/records\\json', 'NONE'),
    ('data/!{extension}/records', 'NONE'),
    ('data/!{extension}!{extension:.json}', 'NONE'),
    ('data/!{extension:json}', 'NONE'),
    ('data/!{extension:.JSON}', 'NONE'),
    ('data/!{extension:.json1}', 'NONE'),
    ('data/!{extension:.json-gz}', 'NONE'),
    ('records', 'GZIP'),
    ('records', 'ZSTD'),
    ('x' * 987, 'NONE'),
    ('x' * 980 + '!{channel-name}', 'NONE'),
    ('x' * 984 + '!{extension}', 'GZIP'),
])
def test_channel_invalid_templates_return_invalid_argument(emulator, template, compression):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'kinesis')
    source = stream(api)
    with pytest.raises(ClientError) as caught:
        create(api, source, template, compression)
    assert caught.value.response['Error']['Code'] == 'InvalidArgumentException'


@pytest.mark.parametrize('template,compression', [('x' * 986, 'NONE'), ('x' * 979 + '!{channel-name}', 'NONE'), ('x' * 983 + '!{extension}', 'GZIP')])
def test_channel_expanded_template_length_boundary(emulator, template, compression):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'kinesis')
    s3 = client(endpoint, 's3')
    source = stream(api)
    s3.create_bucket(Bucket='archive-records')
    create(api, source, template, compression)
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'{"value":1}')
    key = objects(s3)[0]['Key']
    assert 986 < len(key) <= 1024
