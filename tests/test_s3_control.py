import os
import socket
from concurrent.futures import ThreadPoolExecutor

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


ACCOUNT = '123456789012'


@pytest.fixture
def clients(emulator, monkeypatch):
    binary = os.environ.get('AWS_MOCK_S3_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    # Model local wildcard DNS without altering the host's resolver configuration.
    resolve = socket.getaddrinfo
    def local_resolve(host, *args, **kwargs):
        if host in (ACCOUNT+'.127.0.0.1', '999999999999.127.0.0.1'):
            host = '127.0.0.1'
        return resolve(host, *args, **kwargs)
    monkeypatch.setattr(socket, 'getaddrinfo', local_resolve)
    def client(service, account=ACCOUNT):
        return boto3.client(service, endpoint_url=endpoint, aws_access_key_id=account,
                            aws_secret_access_key='local', region_name='us-east-1',
                            config=Config(retries={'max_attempts': 0}, proxies={}, parameter_validation=False))
    return client, process, binary


def tags(client, arn, account=ACCOUNT):
    return {t['Key']: t['Value'] for t in client.list_tags_for_resource(AccountId=account, ResourceArn=arn)['Tags']}


def test_bucket_tags_shared_with_s3_and_survive_restart(clients, emulator, name):
    client, process, binary = clients
    s3, control = client('s3'), client('s3control')
    s3.create_bucket(Bucket=name)
    arn = 'arn:aws:s3:::'+name
    assert tags(control, arn) == {}
    s3.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status': 'Enabled'})
    s3.put_bucket_tagging(Bucket=name, Tagging={'TagSet': [{'Key': 'source', 'Value': 's3'}]})
    control.tag_resource(AccountId=ACCOUNT, ResourceArn=arn, Tags=[{'Key': 'source', 'Value': 'control'}, {'Key': 'path:/ λ&', 'Value': '<>&+"'}])
    expected = {'source': 'control', 'path:/ λ&': '<>&+"'}
    assert tags(control, arn) == expected
    assert {t['Key']: t['Value'] for t in s3.get_bucket_tagging(Bucket=name)['TagSet']} == expected
    control.untag_resource(AccountId=ACCOUNT, ResourceArn=arn, TagKeys=['source', 'absent'])
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert tags(control, arn) == {'path:/ λ&': '<>&+"'}
    assert s3.get_bucket_versioning(Bucket=name)['Status'] == 'Enabled'
    control.untag_resource(AccountId=ACCOUNT, ResourceArn=arn, TagKeys=['path:/ λ&'])
    assert tags(control, arn) == {}
    with pytest.raises(ClientError) as error:
        s3.get_bucket_tagging(Bucket=name)
    assert error.value.response['Error']['Code'] == 'NoSuchTagSet'
    s3.put_bucket_tagging(Bucket=name, Tagging={'TagSet': [{'Key': 'back', 'Value': ''}]})
    assert tags(control, arn) == {'back': ''}
    s3.delete_bucket_tagging(Bucket=name)
    assert tags(control, arn) == {}
    s3.delete_bucket(Bucket=name)
    with pytest.raises(ClientError) as error:
        tags(control, arn)
    assert error.value.response['Error']['Code'] == 'NoSuchBucket'


def test_tag_validation_is_atomic_and_concurrent_merges_preserve_other_keys(clients, name):
    client, _, _ = clients
    s3, control = client('s3'), client('s3control')
    s3.create_bucket(Bucket=name); arn = 'arn:aws:s3:::'+name
    def add(index):
        control.tag_resource(AccountId=ACCOUNT, ResourceArn=arn, Tags=[{'Key': str(index), 'Value': str(index)}])
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(add, range(50)))
    expected = {str(i): str(i) for i in range(50)}
    assert tags(control, arn) == expected
    for values in [
        [],
        [{'Key': 'overflow', 'Value': 'x'}],
        [{'Key': '0', 'Value': 'changed'}, {'Key': '0', 'Value': 'duplicate'}],
        [{'Key': '0', 'Value': 'changed'}, {'Key': 'aws:reserved', 'Value': 'bad'}],
        [{'Key': '0', 'Value': 'changed'}, {'Key': '', 'Value': 'bad'}],
        [{'Key': '0', 'Value': 'x'*257}],
        [{'Key': 'x'*129, 'Value': 'bad'}],
    ]:
        with pytest.raises(ClientError):
            control.tag_resource(AccountId=ACCOUNT, ResourceArn=arn, Tags=values)
        assert tags(control, arn) == expected
    with pytest.raises(ClientError):
        control.untag_resource(AccountId=ACCOUNT, ResourceArn=arn, TagKeys=['0', 'aws:reserved'])
    assert tags(control, arn) == expected
    control.tag_resource(AccountId=ACCOUNT, ResourceArn=arn, Tags=[{'Key': '0', 'Value': 'updated'}])
    assert tags(control, arn)['0'] == 'updated'
    s3.delete_bucket(Bucket=name)


def test_control_tags_enforce_account_and_bucket_arns(clients, name):
    client, _, _ = clients
    s3, control, other = client('s3'), client('s3control'), client('s3control', '999999999999')
    s3.create_bucket(Bucket=name); arn = 'arn:aws:s3:::'+name
    control.tag_resource(AccountId=ACCOUNT, ResourceArn=arn, Tags=[{'Key': 'private', 'Value': 'local'}])
    for api, account in [(control, '999999999999'), (other, ACCOUNT), (other, '999999999999')]:
        for operation, extra in [('list_tags_for_resource', {}), ('tag_resource', {'Tags': [{'Key': 'private', 'Value': 'changed'}]}), ('untag_resource', {'TagKeys': ['private']})]:
            with pytest.raises(ClientError) as error:
                getattr(api, operation)(AccountId=account, ResourceArn=arn, **extra)
            assert error.value.response['Error']['Code'] == 'AccessDenied'
    for invalid in [arn+'/object', 'arn:aws-cn:s3:::'+name, f'arn:aws:s3:us-east-1:{ACCOUNT}:accesspoint/test']:
        with pytest.raises(ClientError) as error:
            tags(control, invalid)
        assert error.value.response['Error']['Code'] == 'InvalidArgument'
    assert tags(control, arn) == {'private': 'local'}
    s3.delete_bucket(Bucket=name)


def test_control_path_does_not_shadow_an_s3_object(clients):
    client, _, _ = clients
    s3 = client('s3')
    bucket = 'v20180820'; key = 'tags/arn:aws:s3:::example'
    s3.create_bucket(Bucket=bucket)
    s3.put_object(Bucket=bucket, Key=key, Body=b'ordinary S3 object')
    assert s3.get_object(Bucket=bucket, Key=key)['Body'].read() == b'ordinary S3 object'
    s3.delete_object(Bucket=bucket, Key=key); s3.delete_bucket(Bucket=bucket)


def test_explicitly_disabled_mfa_delete_preserves_versions_and_rejects_enabling(clients, emulator, name):
    client, process, binary = clients
    s3=client('s3')
    s3.create_bucket(Bucket=name)
    configured={'Status':'Enabled','MFADelete':'Disabled'}
    s3.put_bucket_versioning(Bucket=name,VersioningConfiguration=configured)
    current=s3.get_bucket_versioning(Bucket=name)
    assert {key:current[key] for key in configured}==configured
    version=s3.put_object(Bucket=name,Key='data',Body=b'versioned')['VersionId']
    for mfa, code in [('Enabled','NotImplemented'),('invalid','InvalidArgument')]:
        with pytest.raises(ClientError) as error:
            s3.put_bucket_versioning(Bucket=name,VersioningConfiguration={'Status':'Suspended','MFADelete':mfa})
        assert error.value.response['Error']['Code']==code
        assert s3.get_bucket_versioning(Bucket=name)['Status']=='Enabled'
    process.kill();process.wait(timeout=15)
    emulator(executable=binary)
    assert s3.get_bucket_versioning(Bucket=name)['MFADelete']=='Disabled'
    assert s3.get_object(Bucket=name,Key='data',VersionId=version)['Body'].read()==b'versioned'
    s3.put_bucket_versioning(Bucket=name,VersioningConfiguration={'Status':'Suspended','MFADelete':'Disabled'})
    assert s3.put_object(Bucket=name,Key='data',Body=b'current')['VersionId']=='null'
    assert s3.get_object(Bucket=name,Key='data',VersionId=version)['Body'].read()==b'versioned'
