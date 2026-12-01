import os

from test_kinesis import create, iterator
from test_sns import client


def test_rotation_preserves_s3_secrets_parameters_messages_and_records_after_upgrade(emulator):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    previous = os.environ.get('AWS_MOCK_PRE_ROTATION_BINARY', binary)
    process, endpoint, _ = emulator(executable=previous)
    kms, s3, secrets, ssm, sqs, kinesis = [client(endpoint, service) for service in ['kms','s3','secretsmanager','ssm','sqs','kinesis']]
    key = kms.create_key()['KeyMetadata']['KeyId']
    s3.create_bucket(Bucket='rotating-material')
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
