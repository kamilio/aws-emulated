import os

import pytest

from test_kinesis import create, iterator
from test_sns import client


@pytest.mark.parametrize("multi_region", [False, True])
def test_rotation_preserves_s3_secrets_parameters_messages_and_records_after_upgrade(emulator, multi_region):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    previous = binary if multi_region else os.environ.get('AWS_MOCK_PRE_ROTATION_BINARY', binary)
    process, endpoint, _ = emulator(executable=previous)
    kms = client(endpoint, 'kms')
    region = 'eu-west-1' if multi_region else 'us-east-1'
    s3, secrets, ssm, sqs, kinesis = [client(endpoint, service, region=region) for service in ['s3','secretsmanager','ssm','sqs','kinesis']]
    key = kms.create_key(MultiRegion=multi_region)['KeyMetadata']['KeyId']
    if multi_region: kms.replicate_key(KeyId=key, ReplicaRegion=region)
    s3.create_bucket(Bucket='rotating-material', **({'CreateBucketConfiguration': {'LocationConstraint': region}} if multi_region else {}))
    queue = sqs.create_queue(QueueName='rotating-material', Attributes={'KmsMasterKeyId':key})['QueueUrl']
    create(kinesis,count=1)
    kinesis.start_stream_encryption(StreamName='events',EncryptionType='KMS',KeyId=key)
    versions = []
    for generation in range(3):
        if generation == 1:
            process.kill(); process.wait(timeout=10); process, _, _ = emulator(executable=binary)
        if generation: kms.rotate_key_on_demand(KeyId=key)
        value = f'preserved generation {generation}'
        s3.put_object(Bucket='rotating-material',Key=str(generation),Body=value.encode(),ServerSideEncryption='aws:kms',SSEKMSKeyId=key)
        if generation == 0:
            secret = secrets.create_secret(Name='rotating-material',SecretString=value,KmsKeyId=key)
            arn = secret['ARN']; versions.append(secret['VersionId'])
        else:
            versions.append(secrets.put_secret_value(SecretId=arn,SecretString=value)['VersionId'])
        ssm.put_parameter(Name='/rotation/data',Type='SecureString',KeyId=key,Value=value,Overwrite=True)
        sqs.send_message(QueueUrl=queue,MessageBody=value)
        record = kinesis.put_record(StreamName='events',PartitionKey='local',Data=value.encode())
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    expected = [f'preserved generation {generation}' for generation in range(3)]
    for generation,value in enumerate(expected):
        assert s3.get_object(Bucket='rotating-material',Key=str(generation))['Body'].read() == value.encode()
        assert secrets.get_secret_value(SecretId=arn,VersionId=versions[generation])['SecretString'] == value
        assert ssm.get_parameter(Name=f'/rotation/data:{generation+1}',WithDecryption=True)['Parameter']['Value'] == value
    messages = sqs.receive_message(QueueUrl=queue,MaxNumberOfMessages=10)['Messages']
    assert [message['Body'] for message in messages] == expected
    records = kinesis.get_records(ShardIterator=iterator(kinesis,record['ShardId']))['Records']
    assert [record['Data'].decode() for record in records] == expected


def test_managed_key_rotates_on_service_access_without_changing_parameter_values(emulator):
    import sqlite3
    import pytest
    from botocore.exceptions import ClientError
    binary=os.environ.get('AWS_MOCK_KMS_BINARY')
    process,endpoint,database=emulator(executable=binary)
    ssm,kms=client(endpoint,'ssm'),client(endpoint,'kms')
    ssm.put_parameter(Name='/automatic/managed',Type='SecureString',Value='retained value')
    key=kms.describe_key(KeyId='alias/aws/ssm')['KeyMetadata']
    assert key['KeyManager']=='AWS'
    with sqlite3.connect(database) as db:
        original=db.execute('SELECT material FROM kms_keys WHERE id=?',(key['KeyId'],)).fetchone()[0]
        db.execute("UPDATE kms_keys SET rotation=json_set(rotation,'$.NextRotationDate',0) WHERE id=?",(key['KeyId'],))
    assert ssm.get_parameter(Name='/automatic/managed',WithDecryption=True)['Parameter']['Value']=='retained value'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT material FROM kms_keys WHERE id=?',(key['KeyId'],)).fetchone()[0]!=original
    rotations=kms.list_key_rotations(KeyId=key['KeyId'])['Rotations']
    assert len(rotations)==1 and rotations[0]['RotationType']=='AUTOMATIC'
    status=kms.get_key_rotation_status(KeyId=key['KeyId'])
    assert status['KeyRotationEnabled'] and status['RotationPeriodInDays']==365
    with pytest.raises(ClientError,match='AccessDeniedException'):kms.rotate_key_on_demand(KeyId=key['KeyId'])
    ssm.put_parameter(Name='/automatic/managed',Type='SecureString',Value='new material',Overwrite=True)
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert [p['Value'] for p in ssm.get_parameter_history(Name='/automatic/managed',WithDecryption=True)['Parameters']]==['retained value','new material']
