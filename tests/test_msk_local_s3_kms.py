"""Native MSK S3 logs keep offsets atomic while KMS owns keys independently."""
import os
from concurrent.futures import ThreadPoolExecutor

import pytest
from test_discovered_logs import services,until
from test_s3_discovered_kms import independent,delayed_kms
from test_msk_logging import create,files,paused,update
from test_msk_log_destinations import append,contents,wait_s3
from test_msk_tls import active,settings,kafka_roundtrip
from test_msk_configuration_updates import complete
from test_scheduler import records,execute
from test_service_discovery import publish


def configuration(s,prefix='original'):
    return {'BrokerLogs':{'CloudWatchLogs':{'Enabled':False},'S3':{'Enabled':True,'Bucket':s.bucket,'Prefix':prefix}}}


@pytest.fixture
def broker(independent,services):
    s=independent;services('ec2')
    s.api.put_bucket_versioning(Bucket=s.bucket,VersioningConfiguration={'Status':'Enabled'})
    s.kafka,s.arn=create(s.endpoint,ec2_endpoint=services.endpoints['ec2'],LoggingInfo=configuration(s))
    s.bootstrap,_=active(s.kafka,s.arn)
    services.endpoints['s3']='http://127.0.0.1:1';publish(s.root,services.endpoints)
    return s


def caught_up(s):
    expected=[(index,path.stat().st_size) for index,path in enumerate(files(s.database,s.arn))]
    until(lambda:records(s.database,"SELECT broker,offset FROM msk_log_sources WHERE kind='s3' ORDER BY broker")==expected)


def count(s,marker):
    return sum(body.count(marker) for body in contents(s.api,s.bucket).values())


def test_native_encrypted_logs_traffic_and_independent_restarts(broker):
    s=broker
    kafka_roundtrip(settings(s.bootstrap['BootstrapBrokerStringTls'],s.database.with_suffix('.msk')/'ca.crt'),'encrypted-logs',b'real Kafka traffic')
    marker=b'first encrypted native output\n';append(s.database,s.arn,marker);wait_s3(s.api,s.bucket,marker)
    objects=s.api.list_objects_v2(Bucket=s.bucket)['Contents']
    assert objects
    for item in objects:
        response=s.api.head_object(Bucket=s.bucket,Key=item['Key'])
        assert response['SSEKMSKeyId']==s.key['Arn'] and response['ContentEncoding']=='gzip'
    assert all(body.startswith(b'S3K1') for (body,) in records(s.database,'SELECT body FROM s3_objects'))
    assert records(s.database,"SELECT count(*) FROM msk_log_bindings WHERE kind='s3'")[0][0]==0
    assert records(s.database,"SELECT count(*) FROM sqlite_master WHERE name='kms_keys'")[0][0]==0
    s.restart();s.restart_kms();active(s.kafka,s.arn)
    kafka_roundtrip(settings(s.bootstrap['BootstrapBrokerStringTls'],s.database.with_suffix('.msk')/'ca.crt'),'after-restart',b'Kafka retained after restart')
    assert count(s,marker)==1
    append(s.database,s.arn,b'final native line without newline')
    s.kafka.delete_cluster(ClusterArn=s.arn)
    wait_s3(s.api,s.bucket,b'final native line without newline')
    assert not files(s.database,s.arn)[0].exists()


@pytest.mark.parametrize('change',['append','prefix','bucket-encryption','bucket-tags','checkpoint'])
def test_delayed_keys_recheck_sources_and_commit_offsets_with_objects(broker,services,change):
    s=broker
    with paused(s.database):
        caught_up(s);before=records(s.database,"SELECT broker,offset FROM msk_log_sources WHERE kind='s3' ORDER BY broker")
        previous=s.api.list_objects_v2(Bucket=s.bucket)['KeyCount'];marker=b'pending during key generation\n'
        with delayed_kms(s,services,'GenerateDataKey') as (entered,resume,_):
            append(s.database,s.arn,marker);assert entered.wait(10)
            if change=='append':append(s.database,s.arn,b'appended after snapshot\n')
            elif change=='prefix':complete(s.kafka,update(s.kafka,s.arn,LoggingInfo=configuration(s,'changed')))
            elif change=='bucket-encryption':s.api.delete_bucket_encryption(Bucket=s.bucket)
            elif change=='bucket-tags':s.api.put_bucket_tagging(Bucket=s.bucket,Tagging={'TagSet':[{'Key':'concurrent','Value':'retained'}]})
            else:execute(s.database,"CREATE TRIGGER fail_msk_checkpoint BEFORE UPDATE ON msk_log_sources WHEN NEW.kind='s3' BEGIN SELECT RAISE(ABORT,'MSK checkpoint failed'); END")
            resume.set()
            if change=='checkpoint':
                until(lambda:'MSK checkpoint failed' in (s.root/'server.log').read_text())
                assert s.api.list_objects_v2(Bucket=s.bucket)['KeyCount']==previous
                assert records(s.database,"SELECT broker,offset FROM msk_log_sources WHERE kind='s3' ORDER BY broker")==before
                execute(s.database,'DROP TRIGGER fail_msk_checkpoint')
            output=wait_s3(s.api,s.bucket,marker,prefix='changed/' if change=='prefix' else '')
            if change=='append':wait_s3(s.api,s.bucket,b'appended after snapshot\n')
            if change=='prefix':assert not any(marker in body for body in contents(s.api,s.bucket,'original/').values())
            if change=='bucket-encryption':
                key,= [key for key,body in output.items() if marker in body]
                assert s.api.head_object(Bucket=s.bucket,Key=key)['ServerSideEncryption']=='AES256'
            if change=='bucket-tags':assert s.api.get_bucket_tagging(Bucket=s.bucket)['TagSet']==[{'Key':'concurrent','Value':'retained'}]
        caught_up(s);assert count(s,marker)==1
    s.kafka.delete_cluster(ClusterArn=s.arn)


def test_crash_missing_discovery_and_local_module_upgrade_keep_log_offsets(broker,services):
    s=broker;marker=b'pending through source crash\n'
    with paused(s.database):
        caught_up(s);previous={item['Key'] for item in s.api.list_objects_v2(Bucket=s.bucket).get('Contents',[])}
        with delayed_kms(s,services,'GenerateDataKey') as (entered,resume,_):
            append(s.database,s.arn,marker);assert entered.wait(10)
            s.process.kill();s.process.wait(timeout=10);resume.set()
    s.kms_process.kill();s.kms_process.wait(timeout=10)
    s.restart();active(s.kafka,s.arn)
    until(lambda:'MSK broker log delivery will retry' in (s.root/'server.log').read_text())
    s.restart(discovery=False);s.restart_kms()
    until(lambda:'Independent S3 encryption requires KMS discovery' in (s.root/'server.log').read_text())
    assert {item['Key'] for item in s.api.list_objects_v2(Bucket=s.bucket).get('Contents',[])}==previous
    s.restart(executable=os.environ['AWS_MOCK_MSK_S3_KMS_FULL_BINARY']);active(s.kafka,s.arn)
    wait_s3(s.api,s.bucket,marker);assert records(s.database,'SELECT count(*) FROM kms_keys')[0][0]==0
    s.kafka.delete_cluster(ClusterArn=s.arn)


def test_deletion_flush_can_finish_while_an_old_key_request_is_pending(broker,services):
    s=broker;marker=b'captured before concurrent deletion\n'
    with paused(s.database):caught_up(s)
    with delayed_kms(s,services,'GenerateDataKey') as (entered,resume,_):
        append(s.database,s.arn,marker);assert entered.wait(10)
        # Deletion changes cluster state and flushes the same source through its own worker.
        with ThreadPoolExecutor() as pool:
            removed=pool.submit(s.kafka.delete_cluster,ClusterArn=s.arn)
            removed.result(timeout=10)
        resume.set()
    assert not s.kafka.list_clusters()['ClusterInfoList']
    assert not files(s.database,s.arn)[0].exists()
    wait_s3(s.api,s.bucket,marker);assert count(s,marker)==1


def test_disabled_key_retains_final_output_until_deletion_can_resume(broker,services):
    from botocore.exceptions import ClientError
    from test_msk_logging import wait_message
    from test_rds import client
    s=broker;_,endpoint,_=services('logs');logs=client(endpoint,'logs');logs.create_log_group(logGroupName='parallel')
    config=configuration(s);config['BrokerLogs']['CloudWatchLogs']={'Enabled':True,'LogGroup':'parallel'}
    complete(s.kafka,update(s.kafka,s.arn,LoggingInfo=config))
    with paused(s.database):
        caught_up(s);before=s.api.list_objects_v2(Bucket=s.bucket)['KeyCount']
        s.kms.disable_key(KeyId=s.key['KeyId'])
        append(s.database,s.arn,b'CloudWatch survives KMS outage\n')
        wait_message(logs,'parallel','CloudWatch survives KMS outage')
        assert s.api.list_objects_v2(Bucket=s.bucket)['KeyCount']==before
    append(s.database,s.arn,b'final log retained during key outage')
    with pytest.raises(ClientError):s.kafka.delete_cluster(ClusterArn=s.arn)
    assert s.kafka.describe_cluster(ClusterArn=s.arn)['ClusterInfo']['State']=='DELETING'
    assert files(s.database,s.arn)[0].exists()
    s.restart();s.kms.enable_key(KeyId=s.key['KeyId'])
    until(lambda:not s.kafka.list_clusters()['ClusterInfoList'],timeout=40)
    assert not files(s.database,s.arn)[0].exists()
    wait_s3(s.api,s.bucket,b'final log retained during key outage')
    wait_s3(s.api,s.bucket,b'CloudWatch survives KMS outage\n')


def test_upgrade_recovers_legacy_synchronous_writer_without_rebinding_keys(broker):
    s=broker
    with paused(s.database):
        caught_up(s);original=dict(records(s.database,'SELECT key,body FROM s3_objects'))
    s.restart(executable=os.environ['AWS_MOCK_MSK_S3_KMS_LEGACY_BINARY']);active(s.kafka,s.arn)
    marker=b'buffered by old synchronous writer\n';append(s.database,s.arn,marker)
    until(lambda:'Independent S3 encryption requires KMS discovery' in (s.root/'server.log').read_text())
    assert count(s,marker)==0
    s.restart(executable=os.environ['AWS_MOCK_MSK_S3_KMS_FULL_BINARY']);active(s.kafka,s.arn)
    wait_s3(s.api,s.bucket,marker)
    current=dict(records(s.database,'SELECT key,body FROM s3_objects'))
    assert all(current[key]==body for key,body in original.items())
    assert records(s.database,'SELECT count(*) FROM kms_keys')[0][0]==0
    s.kafka.delete_cluster(ClusterArn=s.arn)
