import base64
import hashlib
import io
import zipfile

import pytest
import requests
from botocore.exceptions import ClientError


def deployment(source='def handler(event, context):\n return event\n', path='app.py'):
    output = io.BytesIO()
    with zipfile.ZipFile(output, 'w', zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(path, source)
    return output.getvalue()


def create(client, name, **options):
    return client.create_function(FunctionName=name, Runtime='python3.11',
        Role='arn:aws:iam::000000000000:role/lambda-role', Handler='app.handler',
        Code={'ZipFile': deployment()}, **options)


def test_lambda_deployment_versions_and_download(aws, name):
    client = aws('lambda')
    zip_code = deployment()
    original = create(client, name, Tags={'team': 'local'}, Publish=True)
    try:
        assert original['Version'] == '1'
        assert original['FunctionArn'].endswith(':1')
        assert original['CodeSha256'] == base64.b64encode(hashlib.sha256(zip_code).digest()).decode()
        current = client.get_function(FunctionName=name)
        assert current['Tags'] == {'team': 'local'}
        config = current['Configuration']
        assert config['Architectures'] == ['x86_64']
        assert config['EphemeralStorage'] == {'Size': 512}
        assert config['TracingConfig'] == {'Mode': 'PassThrough'}
        assert 'Environment' not in config
        response = requests.get(current['Code']['Location'], timeout=5)
        assert response.content == zip_code
        updated = client.update_function_configuration(FunctionName=name, RevisionId=config['RevisionId'], Environment={'Variables': {'GREETING': 'hello'}}, Description='updated')
        assert updated['Environment']['Variables'] == {'GREETING': 'hello'}
        assert 'Environment' not in client.get_function_configuration(FunctionName=name, Qualifier='1')
        changed_code = deployment('def handler(event, context):\n return "changed"\n')
        version = client.update_function_code(FunctionName=name, ZipFile=changed_code, Publish=True)
        assert version['Version'] == '2'
        assert requests.get(client.get_function(FunctionName=name, Qualifier='2')['Code']['Location'], timeout=5).content == changed_code
        assert requests.get(client.get_function(FunctionName=name, Qualifier='1')['Code']['Location'], timeout=5).content == zip_code
        versions = list(client.get_paginator('list_versions_by_function').paginate(FunctionName=name, PaginationConfig={'PageSize': 1}))
        assert [v['Version'] for page in versions for v in page['Versions']] == ['$LATEST', '1', '2']
        client.tag_resource(Resource=config['FunctionArn'], Tags={'stage': 'dev'})
        client.untag_resource(Resource=config['FunctionArn'], TagKeys=['team'])
        assert client.list_tags(Resource=config['FunctionArn'])['Tags'] == {'stage': 'dev'}
        client.delete_function(FunctionName=name, Qualifier='1')
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            client.get_function(FunctionName=name, Qualifier='1')
        client.delete_function(FunctionName=name, Qualifier='2')
        revision = client.get_function_configuration(FunctionName=name)['RevisionId']
        third = client.update_function_code(FunctionName=name, ZipFile=zip_code, RevisionId=revision, Publish=True)
        assert third['Version'] == '3'
    finally:
        client.delete_function(FunctionName=name)


def test_lambda_validation_is_atomic_and_revisions(aws, name):
    client = aws('lambda')
    original = create(client, name)
    try:
        with pytest.raises(ClientError, match='ResourceConflictException'):
            create(client, name)
        for options in [dict(Timeout=901), dict(Environment={'Variables': {'AWS_REGION': 'wrong'}}), dict(Environment={'Variables': {'GOOD': 'x' * 4097}}), dict(VpcConfig={'SubnetIds':['subnet-1'], 'SecurityGroupIds':['sg-1']})]:
            with pytest.raises(ClientError):
                client.update_function_configuration(FunctionName=name, **options)
        with pytest.raises(ClientError, match='NotImplemented'):
            client.update_function_code(FunctionName=name, ZipFile=deployment(), Architectures=['arm64'])
        with pytest.raises(ClientError, match='PreconditionFailedException'):
            client.update_function_configuration(FunctionName=name, Description='lost', RevisionId='old')
        current = client.get_function_configuration(FunctionName=name)
        current.pop('ResponseMetadata')
        original.pop('ResponseMetadata')
        assert current == original
    finally:
        client.delete_function(FunctionName=name)


@pytest.mark.parametrize('kind', ['invalid', 'traversal', 'absolute', 'symlink', 'duplicate'])
def test_lambda_rejects_unsafe_zip(aws, name, kind):
    client = aws('lambda')
    output = io.BytesIO()
    if kind == 'invalid':
        code = b'not a zip'
    else:
        with zipfile.ZipFile(output, 'w') as archive:
            if kind == 'symlink':
                info = zipfile.ZipInfo('app.py')
                info.create_system = 3
                info.external_attr = 0o120777 << 16
                archive.writestr(info, '/etc/passwd')
            else:
                archive.writestr({'traversal': '../app.py', 'absolute': '/app.py', 'duplicate': 'app.py'}[kind], 'first')
                if kind == 'duplicate':
                    with pytest.warns(UserWarning):
                        archive.writestr('app.py', 'second')
        code = output.getvalue()
    with pytest.raises(ClientError, match='InvalidParameterValueException'):
        client.create_function(FunctionName=name, Runtime='python3.11', Role='arn:aws:iam::000000000000:role/lambda-role', Handler='app.handler', Code={'ZipFile':code})
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        client.get_function(FunctionName=name)


def test_lambda_persistence_and_isolation(emulator, name):
    import boto3
    process, endpoint, _ = emulator()
    def client(account='000000000000', region='us-east-1'):
        return boto3.client('lambda', endpoint_url=endpoint, aws_access_key_id=account, aws_secret_access_key='test', region_name=region)
    original = client()
    create(original, name, Publish=True, Tags={'persist': 'yes'})
    for isolated in [client(region='us-west-2'), client(account='111111111111')]:
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            isolated.get_function(FunctionName=name)
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert original.get_function(FunctionName=name)['Tags'] == {'persist':'yes'}
    assert original.get_function_configuration(FunctionName=name, Qualifier='1')['Version'] == '1'
    original.delete_function(FunctionName=name)


def test_lambda_routes_do_not_capture_signed_s3_requests(emulator):
    import boto3
    _, endpoint, _ = emulator()
    if 's3' not in requests.get(endpoint + '/health', timeout=5).json()['services']:
        pytest.skip('S3 must be enabled')
    s3 = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test')
    bucket = '2015-03-31'
    key = 'functions/collision'
    s3.create_bucket(Bucket=bucket)
    s3.put_object(Bucket=bucket, Key=key, Body=b's3 data')
    assert s3.get_object(Bucket=bucket, Key=key)['Body'].read() == b's3 data'
    url = s3.generate_presigned_url('get_object', Params={'Bucket':bucket,'Key':key})
    assert requests.get(url, timeout=5).content == b's3 data'
    s3.delete_object(Bucket=bucket, Key=key)
    s3.delete_bucket(Bucket=bucket)
