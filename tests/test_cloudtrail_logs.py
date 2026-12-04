"""CloudTrail output through local/independent Logs, including durable failures."""
import datetime
import json
import os
import sqlite3
import time
import uuid

import pytest
import requests
from botocore.exceptions import ClientError

from test_discovered_logs import services, until, events
from test_logs_cli import cli
from test_sns import client

ACCOUNT = '000000000000'


def settings(group, account=ACCOUNT, region='us-east-1', partition='aws'):
    return dict(CloudWatchLogsLogGroupArn=f'arn:{partition}:logs:{region}:{account}:log-group:{group}:*',
                CloudWatchLogsRoleArn=f'arn:{partition}:iam::{account}:role/audit/delivery')


def trail(api, name, group, **kwargs):
    api.create_trail(Name=name, S3BucketName='missing-audit-bucket', **settings(group, **kwargs))
    api.put_event_selectors(TrailName=name, AdvancedEventSelectors=[{'FieldSelectors':[
        {'Field':'eventCategory','Equals':['Management']},
        {'Field':'eventName','Equals':['CreateUser']},
    ]}])
    api.start_logging(Name=name)


def record(account=ACCOUNT, region='us-east-1', **fields):
    return dict(eventID=str(uuid.uuid4()), recipientAccountId=account, awsRegion=region,
                eventTime=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                eventSource='iam.amazonaws.com', eventName='CreateUser',
                eventCategory='Management', readOnly=False, **fields)


def ingest(endpoint, event, status=200):
    response = requests.post(endpoint, headers={
        'x-amz-target':'AwsEmulatedCloudTrail.RecordEvents',
        'authorization':f"AWS4-HMAC-SHA256 Credential={event['recipientAccountId']}/20261204/{event['awsRegion']}/cloudtrail/aws4_request, Signature=local",
    }, json={'Events':[event]}, timeout=10)
    assert response.status_code == status, response.text
    return response


def captured(logs, group):
    return [json.loads(e['message']) for e in events(logs, group)]


def pending(database):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT count(*) FROM cloudtrail_log_deliveries').fetchone()[0]


def test_independent_actual_api_capture_cli_scope_and_multiregion(services, name):
    _, endpoint, database = services('cloudtrail'); api = client(endpoint, 'cloudtrail', account='111122223333')
    _, endpoint, _ = services('logs'); logs = client(endpoint, 'logs', account='111122223333')
    _, endpoint, _ = services('iam'); iam = client(endpoint, 'iam', account='111122223333', region='us-west-2')
    group='/audit/'+name; logs.create_log_group(logGroupName=group)
    trail(api, name, group, account='111122223333')
    api.update_trail(Name=name, IsMultiRegionTrail=True)
    iam.create_user(UserName=name)
    output=until(lambda:captured(logs,group))
    assert len(output)==1 and output[0]['eventName']=='CreateUser'
    assert output[0]['awsRegion']=='us-west-2' and output[0]['recipientAccountId']=='111122223333'
    assert events(logs,group)[0]['logStreamName']=='111122223333_CloudTrail_us-west-2'
    assert client(logs.meta.endpoint_url,'logs').describe_log_groups()['logGroups']==[]
    assert client(logs.meta.endpoint_url,'logs',account='111122223333',region='us-west-2').describe_log_groups()['logGroups']==[]
    until(lambda:api.get_trail_status(Name=name).get('LatestCloudWatchLogsDeliveryTime'))
    assert api.get_trail_status(Name=name)['LatestDeliveryError']  # S3 failure did not stop Logs.
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='logs_groups'").fetchone()


def test_delivery_infrastructure_does_not_recursively_audit_itself(services,name):
    _,endpoint,database=services('cloudtrail');api=client(endpoint,'cloudtrail')
    _,endpoint,_=services('logs');logs=client(endpoint,'logs');logs.create_log_group(logGroupName=name)
    api.create_trail(Name=name,S3BucketName='missing',**settings(name));api.start_logging(Name=name)
    ingest(api.meta.endpoint_url,record())
    until(lambda:any(e['eventName']=='CreateUser' for e in captured(logs,name)))
    until(lambda:any(e['EventName']=='CreateLogGroup' for e in api.lookup_events()['Events']))
    until(lambda:pending(database)==0)
    first=api.lookup_events()['Events']
    time.sleep(1)
    assert api.lookup_events()['Events']==first
    assert pending(database)==0
    assert 'CreateUser' in cli(logs.meta.endpoint_url,'logs','tail',name,'--since','1h')


def test_outages_restarts_changes_and_disable_preserve_queued_destination(services,name):
    cp,endpoint,database=services('cloudtrail');api=client(endpoint,'cloudtrail')
    lp,endpoint,_=services('logs');logs=client(endpoint,'logs')
    for group in [name,name+'-new']:logs.create_log_group(logGroupName=group)
    trail(api,name,name)
    lp.kill();lp.wait(timeout=10)
    first=record();ingest(api.meta.endpoint_url,first)
    until(lambda:api.get_trail_status(Name=name).get('LatestCloudWatchLogsDeliveryError'))
    api.update_trail(Name=name,**settings(name+'-new'))
    second=record();ingest(api.meta.endpoint_url,second)
    api.update_trail(Name=name,CloudWatchLogsLogGroupArn='',CloudWatchLogsRoleArn='')
    ingest(api.meta.endpoint_url,record())
    assert pending(database)==2
    api.stop_logging(Name=name);cp.kill();cp.wait(timeout=10)
    services('cloudtrail');services('logs')
    until(lambda:pending(database)==0)
    assert captured(logs,name)==[first] and captured(logs,name+'-new')==[second]
    status=api.get_trail_status(Name=name)
    assert not status['IsLogging'] and status['LatestCloudWatchLogsDeliveryTime']
    assert status['LatestCloudWatchLogsDeliveryError']==''


def test_group_deletion_waits_for_recreation_and_trail_deletion_discards_pending(services,name):
    _,endpoint,database=services('cloudtrail');api=client(endpoint,'cloudtrail')
    _,endpoint,_=services('logs');logs=client(endpoint,'logs')
    trail(api,name,name);first=record();ingest(api.meta.endpoint_url,first)
    until(lambda:'ResourceNotFound' in api.get_trail_status(Name=name).get('LatestCloudWatchLogsDeliveryError',''))
    assert logs.describe_log_groups()['logGroups']==[] and pending(database)==1
    logs.create_log_group(logGroupName=name);until(lambda:captured(logs,name))
    logs.delete_log_group(logGroupName=name)
    second=record();ingest(api.meta.endpoint_url,second)
    until(lambda:'ResourceNotFound' in api.get_trail_status(Name=name).get('LatestCloudWatchLogsDeliveryError',''))
    logs.create_log_group(logGroupName=name);until(lambda:captured(logs,name))
    assert captured(logs,name)==[second]
    logs.delete_log_group(logGroupName=name);ingest(api.meta.endpoint_url,record())
    assert pending(database)==1
    api.delete_trail(Name=name);assert pending(database)==0


@pytest.mark.parametrize('failed_queue',['cloudtrail_log_deliveries','cloudtrail_deliveries'])
def test_atomic_admission_and_acknowledgement_replay(services,name,failed_queue):
    _,endpoint,database=services('cloudtrail');api=client(endpoint,'cloudtrail')
    _,endpoint,_=services('logs');logs=client(endpoint,'logs');logs.create_log_group(logGroupName=name)
    trail(api,name,name);item=record()
    with sqlite3.connect(database) as db:
        db.execute(f"CREATE TRIGGER fail_queue BEFORE INSERT ON {failed_queue} BEGIN SELECT RAISE(ABORT,'injected queue failure'); END")
    ingest(api.meta.endpoint_url,item,500)
    with sqlite3.connect(database) as db:
        assert not db.execute('SELECT 1 FROM cloudtrail_receipts WHERE id=?',[item['eventID']]).fetchone()
        assert not db.execute('SELECT 1 FROM cloudtrail_events WHERE id=?',[item['eventID']]).fetchone()
        assert not db.execute('SELECT 1 FROM cloudtrail_deliveries').fetchone()
        db.execute('DROP TRIGGER fail_queue')
        db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON cloudtrail_log_deliveries BEGIN SELECT RAISE(ABORT,'injected ack failure'); END")
    ingest(api.meta.endpoint_url,item)
    until(lambda:len(captured(logs,name))>=2)
    assert all(e==item for e in captured(logs,name))
    assert pending(database)==1
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_ack')
    until(lambda:pending(database)==0)
    before=len(captured(logs,name));ingest(api.meta.endpoint_url,item)
    time.sleep(.4);assert len(captured(logs,name))==before


@pytest.mark.parametrize('field,value,error',[
    ('CloudWatchLogsLogGroupArn','arn:aws:logs:us-west-2:000000000000:log-group:a:*','InvalidCloudWatchLogsLogGroupArnException'),
    ('CloudWatchLogsLogGroupArn','arn:aws:logs:us-east-1:111122223333:log-group:a:*','InvalidCloudWatchLogsLogGroupArnException'),
    ('CloudWatchLogsLogGroupArn','arn:aws-cn:logs:us-east-1:000000000000:log-group:a:*','InvalidCloudWatchLogsLogGroupArnException'),
    ('CloudWatchLogsLogGroupArn','arn:aws:logs:us-east-1:000000000000:log-group:a:stream:x','InvalidCloudWatchLogsLogGroupArnException'),
    ('CloudWatchLogsRoleArn','arn:aws:iam::111122223333:role/a','InvalidCloudWatchLogsRoleArnException'),
    ('CloudWatchLogsRoleArn','arn:aws:iam::000000000000:user/a','InvalidCloudWatchLogsRoleArnException'),
])
def test_invalid_destination_updates_are_atomic(emulator,name,field,value,error):
    _,endpoint,_=emulator();api=client(endpoint,'cloudtrail');trail(api,name,name)
    before=api.get_trail(Name=name)['Trail']
    with pytest.raises(ClientError,match=error):api.update_trail(Name=name,**{field:value,'S3KeyPrefix':'lost'})
    assert api.get_trail(Name=name)['Trail']==before


@pytest.mark.parametrize('initial_local',[True,False])
def test_owner_survives_module_changes(emulator,services,tmp_path,name,initial_local):
    _,endpoint,_=services('logs');remote=client(endpoint,'logs');remote.create_log_group(logGroupName=name)
    standalone=os.environ['AWS_MOCK_CLOUDTRAIL_BINARY'];combined=os.environ['AWS_MOCK_BINARY']
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=combined if initial_local else standalone)
    api=client(endpoint,'cloudtrail')
    if initial_local:client(endpoint,'logs').create_log_group(logGroupName=name)
    trail(api,name,name);first=record();ingest(endpoint,first)
    logs=client(endpoint,'logs') if initial_local else remote
    until(lambda:captured(logs,name))
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=standalone if initial_local else combined)
    second=record();ingest(endpoint,second)
    if initial_local:
        until(lambda:'local Logs' in api.get_trail_status(Name=name).get('LatestCloudWatchLogsDeliveryError',''))
        assert captured(remote,name)==[]
        process.kill();process.wait(timeout=10);emulator(executable=combined)
    else:
        until(lambda:len(captured(remote,name))==2)
        assert client(endpoint,'logs').describe_log_groups()['logGroups']==[]
    until(lambda:len(captured(logs,name))==2)
    assert captured(logs,name)==[first,second]
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT logs_owner FROM cloudtrail_trails').fetchone()[0]==('local' if initial_local else 'remote')


def test_legacy_schema_upgrade_preserves_trails_and_first_delivery(emulator,name):
    process,endpoint,database=emulator();api=client(endpoint,'cloudtrail');logs=client(endpoint,'logs')
    logs.create_log_group(logGroupName=name);trail(api,name,name)
    before=api.get_trail(Name=name)['Trail'];process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP TABLE cloudtrail_log_deliveries')
        db.execute('ALTER TABLE cloudtrail_trails DROP COLUMN logs_owner')
    emulator();assert api.get_trail(Name=name)['Trail']==before
    item=record();ingest(endpoint,item);until(lambda:captured(logs,name))
    assert captured(logs,name)==[item]


def test_rejected_timestamps_report_errors_without_blocking_other_trails(services,name):
    _,endpoint,database=services('cloudtrail');api=client(endpoint,'cloudtrail')
    _,endpoint,_=services('logs');logs=client(endpoint,'logs');logs.create_log_group(logGroupName=name)
    trail(api,name,name)
    for days in [-15,1]:
        item=record();item['eventTime']=(datetime.datetime.now(datetime.timezone.utc)+datetime.timedelta(days=days)).isoformat()
        ingest(api.meta.endpoint_url,item)
    until(lambda:'rejected' in api.get_trail_status(Name=name).get('LatestCloudWatchLogsDeliveryError',''))
    assert not api.get_trail_status(Name=name).get('LatestCloudWatchLogsDeliveryTime')
    good=record();ingest(api.meta.endpoint_url,good)
    until(lambda:captured(logs,name))
    assert captured(logs,name)==[good]
    assert pending(database)==2


@pytest.mark.parametrize('independent',[True,False])
def test_encrypted_log_groups_retry_disabled_keys(services,emulator,name,independent):
    if independent:
        _,endpoint,_=services('cloudtrail');api=client(endpoint,'cloudtrail')
        _,endpoint,logdb=services('logs');logs=client(endpoint,'logs')
        _,endpoint,_=services('kms');kms=client(endpoint,'kms')
    else:
        _,endpoint,logdb=emulator();api=client(endpoint,'cloudtrail')
        logs=client(endpoint,'logs');kms=client(endpoint,'kms')
    key=kms.create_key()['KeyMetadata']['Arn']
    logs.create_log_group(logGroupName=name,kmsKeyId=key)
    trail(api,name,name);item=record(secretMarker='audit-message-encrypted')
    kms.disable_key(KeyId=key);ingest(api.meta.endpoint_url,item)
    until(lambda:api.get_trail_status(Name=name).get('LatestCloudWatchLogsDeliveryError'))
    with sqlite3.connect(logdb) as db:assert db.execute('SELECT count(*) FROM logs_events').fetchone()[0]==0
    kms.enable_key(KeyId=key)
    until(lambda:captured(logs,name))
    assert captured(logs,name)==[item]
    with sqlite3.connect(logdb) as db:
        rows=db.execute('SELECT message,kms_key,ciphertext,kms_remote FROM logs_events').fetchall()
        assert len(rows)==1 and rows[0][0]=='' and rows[0][1]==key and rows[0][2]
        assert rows[0][3]==int(independent)


@pytest.mark.parametrize('region,partition',[('cn-north-1','aws-cn'),('us-gov-west-1','aws-us-gov')])
def test_partition_destinations_and_streams(services,name,region,partition):
    _,endpoint,_=services('cloudtrail');api=client(endpoint,'cloudtrail',region=region)
    _,endpoint,_=services('logs');logs=client(endpoint,'logs',region=region)
    logs.create_log_group(logGroupName=name)
    trail(api,name,name,region=region,partition=partition)
    item=record(region=region);ingest(api.meta.endpoint_url,item)
    until(lambda:captured(logs,name))
    assert captured(logs,name)==[item]
    assert events(logs,name)[0]['logStreamName']==f'{ACCOUNT}_CloudTrail_{region}'


def test_slow_s3_does_not_pause_subsequent_logs_delivery(services,tmp_path,name):
    import http.server
    import threading
    from test_service_discovery import publish
    entered=threading.Event();release=threading.Event()
    class SlowS3(http.server.BaseHTTPRequestHandler):
        def do_PUT(self):
            self.rfile.read(int(self.headers['Content-Length']))
            entered.set();release.wait(10)
            self.send_response(200);self.send_header('Content-Length','0');self.end_headers()
        def log_message(self,*args):pass
    server=http.server.ThreadingHTTPServer(('127.0.0.1',0),SlowS3)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    try:
        _,endpoint,_=services('cloudtrail');api=client(endpoint,'cloudtrail')
        _,endpoint,_=services('logs');logs=client(endpoint,'logs');logs.create_log_group(logGroupName=name)
        publish(tmp_path,{**services.endpoints,'s3':f'http://127.0.0.1:{server.server_port}'})
        trail(api,name,name);first=record();ingest(api.meta.endpoint_url,first)
        assert entered.wait(3)
        until(lambda:captured(logs,name),timeout=2)
        second=record();ingest(api.meta.endpoint_url,second)
        until(lambda:len(captured(logs,name))==2,timeout=2)
        assert captured(logs,name)==[first,second]
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5)


def test_discovery_removal_retains_pending_and_owner_across_restart(services,tmp_path,name):
    from test_service_discovery import publish
    cp,endpoint,database=services('cloudtrail');api=client(endpoint,'cloudtrail')
    _,endpoint,_=services('logs');logs=client(endpoint,'logs');logs.create_log_group(logGroupName=name)
    trail(api,name,name)
    (tmp_path/'endpoints.json').unlink()
    item=record();ingest(api.meta.endpoint_url,item)
    until(lambda:api.get_trail_status(Name=name).get('LatestCloudWatchLogsDeliveryError'))
    cp.kill();cp.wait(timeout=10);services('cloudtrail',discovery=False)
    time.sleep(.5);assert pending(database)==1 and captured(logs,name)==[]
    # Restore discovery by restarting the same owner with its original configuration.
    services.stop();services('logs');services('cloudtrail')
    publish(tmp_path,services.endpoints)
    until(lambda:captured(logs,name))
    assert captured(logs,name)==[item]
