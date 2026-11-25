import base64
import hashlib
import io
import json
import os
import zipfile

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError

from test_lambda import deployment


def client(endpoint, service, account='000000000000', region='us-east-1'):
    return boto3.client(service, endpoint_url=endpoint, aws_access_key_id=account,
        aws_secret_access_key='test', region_name=region,
        config=Config(retries={'max_attempts': 0}, read_timeout=120))


def create(api, name, code, **options):
    return api.create_function(FunctionName=name, Runtime='python3.11',
        Handler='app.handler', Role='arn:aws:iam::000000000000:role/lambda-role',
        Code=code, MemorySize=256, Timeout=10, **options)


def downloaded(api, name, **options):
    result = requests.get(api.get_function(FunctionName=name, **options)['Code']['Location'], timeout=10)
    result.raise_for_status()
    return result.content


def test_s3_deployment_versions_snapshot_restart_and_execution(emulator, name):
    process, endpoint, _ = emulator()
    api, s3 = client(endpoint, 'lambda'), client(endpoint, 's3')
    s3.create_bucket(Bucket=name)
    s3.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status':'Enabled'})
    key = 'releases/a + %雪.zip'
    first = deployment('def handler(event, context):\n return "first"\n')
    second = deployment('def handler(event, context):\n return "second"\n')
    version = s3.put_object(Bucket=name, Key=key, Body=first)['VersionId']
    s3.put_object(Bucket=name, Key=key, Body=second)
    source = {'S3Bucket':name, 'S3Key':key, 'S3ObjectVersion':version}
    created = create(api, name, source, Publish=True)
    assert created['Version'] == '1'
    assert created['CodeSha256'] == base64.b64encode(hashlib.sha256(first).digest()).decode()
    assert downloaded(api, name) == first
    assert downloaded(api, name, Qualifier='1') == first
    updated = api.update_function_code(FunctionName=name, S3Bucket=name, S3Key=key, Publish=True)
    assert updated['Version'] == '2'
    assert downloaded(api, name) == second
    assert downloaded(api, name, Qualifier='1') == first
    if os.environ.get('AWS_MOCK_TEST_LAMBDA') == '1':
        response = api.invoke(FunctionName=name, Payload=b'{}')
        assert 'FunctionError' not in response
        assert json.loads(response['Payload'].read()) == 'second'
    latest_revision = api.get_function_configuration(FunctionName=name)['RevisionId']
    marker = s3.delete_object(Bucket=name, Key=key)['VersionId']
    for source_version in [None, marker, 'missing-version']:
        with pytest.raises(ClientError, match='InvalidParameterValueException'):
            api.update_function_code(FunctionName=name, S3Bucket=name, S3Key=key,
                **({'S3ObjectVersion':source_version} if source_version else {}))
        assert api.get_function_configuration(FunctionName=name)['RevisionId'] == latest_revision
    api.update_function_code(FunctionName=name, **source)
    objects = s3.list_object_versions(Bucket=name)
    for item in objects.get('Versions', []) + objects.get('DeleteMarkers', []):
        s3.delete_object(Bucket=name, Key=item['Key'], VersionId=item['VersionId'])
    s3.delete_bucket(Bucket=name)
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert downloaded(api, name) == first
    assert downloaded(api, name, Qualifier='2') == second
    if os.environ.get('AWS_MOCK_TEST_LAMBDA') == '1':
        response = api.invoke(FunctionName=name, Payload=b'{}')
        assert 'FunctionError' not in response
        assert json.loads(response['Payload'].read()) == 'first'
    api.delete_function(FunctionName=name)


def test_s3_deployment_failures_preserve_functions_and_isolation(emulator, name):
    _, endpoint, _ = emulator()
    api, s3 = client(endpoint, 'lambda'), client(endpoint, 's3')
    original = deployment()
    create(api, name, {'ZipFile':original})
    revision = api.get_function_configuration(FunctionName=name)['RevisionId']
    s3.create_bucket(Bucket=name)
    s3.put_object(Bucket=name, Key='valid', Body=original)
    s3.put_object(Bucket=name, Key='invalid', Body=b'invalid ZIP')
    s3.put_object(Bucket=name, Key='unsafe', Body=deployment(path='../escape.py'))
    foreign = client(endpoint, 's3', account='111111111111')
    foreign.create_bucket(Bucket=name+'-foreign')
    foreign.put_object(Bucket=name+'-foreign', Key='valid', Body=original)
    remote = client(endpoint, 's3', region='us-west-2')
    remote.create_bucket(Bucket=name+'-remote', CreateBucketConfiguration={'LocationConstraint':'us-west-2'})
    remote.put_object(Bucket=name+'-remote', Key='valid', Body=original)
    invalid_sources = [
        {'S3Bucket':name+'-missing', 'S3Key':'valid'},
        {'S3Bucket':name, 'S3Key':'missing'},
        {'S3Bucket':name, 'S3Key':'invalid'},
        {'S3Bucket':name, 'S3Key':'unsafe'},
        {'S3Bucket':name+'-foreign', 'S3Key':'valid'},
        {'S3Bucket':name+'-remote', 'S3Key':'valid'},
        {'S3Bucket':name},
        {'S3Bucket':name, 'S3Key':'valid', 'ZipFile':original},
        {'ZipFile':original, 'S3Key':'valid'},
        {'ZipFile':original, 'S3ObjectVersion':'1'},
        {},
    ]
    for source in invalid_sources:
        with pytest.raises(ClientError, match='InvalidParameterValueException'):
            api.update_function_code(FunctionName=name, **source)
        assert api.get_function_configuration(FunctionName=name)['RevisionId'] == revision
        with pytest.raises(ClientError, match='InvalidParameterValueException'):
            create(api, name+'-failed', source)
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            api.get_function(FunctionName=name+'-failed')
    with pytest.raises(ClientError, match='NotImplemented'):
        api.update_function_code(FunctionName=name, S3Bucket=name, S3Key='valid',
            SourceKMSKeyArn='arn:aws:kms:us-east-1:000000000000:key/not-implemented')
    assert downloaded(api, name) == original
    # "null" denotes an unversioned S3 object, not a missing version argument.
    api.update_function_code(FunctionName=name, S3Bucket=name, S3Key='valid', S3ObjectVersion='null')
    assert downloaded(api, name) == original


def test_s3_deployment_decrypts_once_and_checks_key_state(emulator, name):
    _, endpoint, _ = emulator()
    api, s3, kms = (client(endpoint, service) for service in ['lambda', 's3', 'kms'])
    key = kms.create_key()['KeyMetadata']['Arn']
    s3.create_bucket(Bucket=name)
    original = deployment()
    s3.put_object(Bucket=name, Key='encrypted.zip', Body=original,
        ServerSideEncryption='aws:kms', SSEKMSKeyId=key)
    source = {'S3Bucket':name, 'S3Key':'encrypted.zip'}
    created = create(api, name, source)
    assert downloaded(api, name) == original
    kms.disable_key(KeyId=key)
    with pytest.raises(ClientError, match='KMS.DisabledException'):
        api.update_function_code(FunctionName=name, **source)
    assert api.get_function_configuration(FunctionName=name)['RevisionId'] == created['RevisionId']
    # The deployed package remains independent of the encrypted source object.
    assert downloaded(api, name) == original
    kms.enable_key(KeyId=key)
    api.update_function_code(FunctionName=name, **source)
    assert downloaded(api, name) == original


def test_s3_deployment_accepts_large_archives_but_enforces_expanded_limit(emulator, name):
    _, endpoint, _ = emulator()
    api, s3 = client(endpoint, 'lambda'), client(endpoint, 's3')
    s3.create_bucket(Bucket=name)
    output = io.BytesIO()
    with zipfile.ZipFile(output, 'w', zipfile.ZIP_STORED) as archive:
        archive.writestr('app.py', 'def handler(event, context):\n return event\n')
        archive.writestr('data.bin', b'0' * (50 * 1024 * 1024))
    large = output.getvalue()
    with pytest.raises(ClientError, match='50 MiB'):
        create(api, name, {'ZipFile':large})
    s3.put_object(Bucket=name, Key='large.zip', Body=large)
    created = create(api, name, {'S3Bucket':name, 'S3Key':'large.zip'})
    assert created['CodeSize'] == len(large)
    assert created['CodeSha256'] == base64.b64encode(hashlib.sha256(large).digest()).decode()
    output = io.BytesIO()
    with zipfile.ZipFile(output, 'w', zipfile.ZIP_DEFLATED) as archive:
        with archive.open('too-large.bin', 'w') as entry:
            for _ in range(251):
                entry.write(b'0' * (1024 * 1024))
    s3.put_object(Bucket=name, Key='expanded.zip', Body=output.getvalue())
    with pytest.raises(ClientError, match='250 MiB'):
        api.update_function_code(FunctionName=name, S3Bucket=name, S3Key='expanded.zip')
    assert api.get_function_configuration(FunctionName=name)['RevisionId'] == created['RevisionId']
