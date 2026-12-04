"""Native CloudTrail APIs, actual API capture, and durable independent S3 delivery."""
import concurrent.futures
import gzip
import json
import sqlite3
import time
import uuid

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services, until
from test_sns import client
from test_logs_cli import cli

TARGET='com.amazonaws.cloudtrail.v20131101.CloudTrail_20131101.'


def event(api,name):
    result=api.lookup_events(LookupAttributes=[{'AttributeKey':'EventName','AttributeValue':name}])['Events']
    return [json.loads(e['CloudTrailEvent']) for e in result]


def delivered(s3,bucket,operation):
    result=[]
    for item in s3.list_objects_v2(Bucket=bucket).get('Contents',[]):
        body=s3.get_object(Bucket=bucket,Key=item['Key'])['Body'].read()
        for record in json.loads(gzip.decompress(body))['Records']:
            if record['eventName']==operation:result.append((item['Key'],record))
    return result


def test_trail_control_tags_scope_concurrency_restart_and_cli(emulator,name):
    process,endpoint,database=emulator();api=client(endpoint,'cloudtrail')
    trail=api.create_trail(Name=name,S3BucketName='audit-bucket',S3KeyPrefix='audit',TagsList=[{'Key':'env','Value':'dev'}])
    arn=trail['TrailARN'];assert trail['IncludeGlobalServiceEvents'] and not trail['IsMultiRegionTrail']
    assert not api.get_trail_status(Name=name)['IsLogging']
    assert api.get_trail(Name=arn)['Trail']['HomeRegion']=='us-east-1'
    assert client(endpoint,'cloudtrail',region='us-west-2').describe_trails()['trailList']==[]
    api.update_trail(Name=arn,IsMultiRegionTrail=True,EnableLogFileValidation=True)
    assert client(endpoint,'cloudtrail',region='us-west-2').describe_trails()['trailList'][0]['TrailARN']==arn
    assert client(endpoint,'cloudtrail',region='us-west-2').describe_trails(includeShadowTrails=False)['trailList']==[]
    assert client(endpoint,'cloudtrail',account='111122223333').describe_trails()['trailList']==[]
    china=client(endpoint,'cloudtrail',region='cn-north-1')
    assert china.describe_trails()['trailList']==[]
    with pytest.raises(ClientError,match='TrailNotFoundException'):china.get_trail(Name=arn)
    with concurrent.futures.ThreadPoolExecutor() as pool:
        list(pool.map(lambda i:api.add_tags(ResourceId=arn,TagsList=[{'Key':'key'+str(i),'Value':str(i)}]),range(8)))
    api.remove_tags(ResourceId=arn,TagsList=[{'Key':'key0'}])
    assert len(api.list_tags(ResourceIdList=[arn])['ResourceTagList'][0]['TagsList'])==8
    api.start_logging(Name=arn);assert api.get_trail_status(Name=name)['IsLogging']
    api.stop_logging(Name=name);assert api.get_trail_status(Name=name)['StopLoggingTime']
    process.kill();process.wait(timeout=10);emulator()
    assert api.list_trails()['Trails'][0]['TrailARN']==arn
    assert not api.get_trail_status(Name=arn)['IsLogging']
    assert json.loads(cli(endpoint,'cloudtrail','get-trail','--name',arn))['Trail']['Name']==name
    api.delete_trail(Name=arn)
    with pytest.raises(ClientError,match='TrailNotFoundException'):api.get_trail(Name=arn)


def test_invalid_updates_selectors_and_transactions_preserve_state(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint,'cloudtrail');arn=api.create_trail(Name=name,S3BucketName='audit-bucket')['TrailARN']
    good=api.get_trail(Name=name)['Trail']
    for change in [{'S3BucketName':''},{'CloudWatchLogsLogGroupArn':'arn:aws:logs:us-east-1:000000000000:log-group:logs:*'}]:
        with pytest.raises(ClientError):api.update_trail(Name=name,**change)
        assert api.get_trail(Name=name)['Trail']==good
    selectors=[{'ReadWriteType':'WriteOnly','IncludeManagementEvents':False,'DataResources':[{'Type':'AWS::S3::Object','Values':['arn:aws:s3:::app/']}]}]
    api.put_event_selectors(TrailName=name,EventSelectors=selectors)
    for change in [dict(EventSelectors=[{'ReadWriteType':'Invalid'}]),dict(AdvancedEventSelectors=[{'FieldSelectors':[{'Field':'unknown','Equals':['x']}]}]),dict(EventSelectors=selectors,AdvancedEventSelectors=[{'FieldSelectors':[{'Field':'eventCategory','Equals':['Data']}]}])]:
        with pytest.raises(ClientError):api.put_event_selectors(TrailName=name,**change)
        assert api.get_event_selectors(TrailName=name)['EventSelectors']==selectors
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_trail BEFORE UPDATE ON cloudtrail_trails BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    with pytest.raises(ClientError):api.add_tags(ResourceId=arn,TagsList=[{'Key':'lost','Value':'no'}])
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_trail')
    assert api.list_tags(ResourceIdList=[arn])['ResourceTagList'][0]['TagsList']==[]


def test_independent_management_history_filters_restarts_and_outage_replay(services,name):
    cp,endpoint,ctdb=services('cloudtrail');api=client(endpoint,'cloudtrail')
    ip,endpoint,idb=services('iam');iam=client(endpoint,'iam')
    for i in range(5):iam.create_user(UserName=name+str(i))
    until(lambda:len(event(api,'CreateUser'))==5)
    filters=[{'AttributeKey':'EventName','AttributeValue':'CreateUser'}]
    first=api.lookup_events(LookupAttributes=filters,MaxResults=2)
    assert len(first['Events'])==2
    token=first['NextToken']
    with pytest.raises(ClientError,match='InvalidNextTokenException'):api.lookup_events(NextToken=token,LookupAttributes=[{'AttributeKey':'EventName','AttributeValue':'DeleteUser'}])
    with pytest.raises(ClientError,match='InvalidNextTokenException'):client(api.meta.endpoint_url,'cloudtrail',account='111122223333').lookup_events(NextToken=token,LookupAttributes=filters)
    saved=first['Events'];cp.kill();cp.wait(timeout=10)
    iam.create_user(UserName=name+'offline')
    until(lambda:sqlite3.connect(idb).execute('SELECT count(*) FROM cloudtrail_capture_pending').fetchone()[0]>0)
    ip.kill();ip.wait(timeout=10);services('iam');services('cloudtrail')
    until(lambda:len(event(api,'CreateUser'))==6)
    while token:
        page=api.lookup_events(LookupAttributes=filters,MaxResults=2,NextToken=token)
        saved+=page['Events'];token=page.get('NextToken')
    assert len(saved)==5 and len({e['EventId'] for e in saved})==5
    assert api.lookup_events(EventCategory='insight')['Events']==[]
    assert client(api.meta.endpoint_url,'cloudtrail',region='us-west-2').lookup_events()['Events']==[]
    for e in event(api,'CreateUser'):
        assert e['requestParameters']['userName']==e['responseElements']['user']['userName']
        assert e['requestParameters']['userName'].startswith(name)
        assert e['eventCategory']=='Management' and e['userIdentity']['accountId']=='000000000000'
        assert e['userIdentity']['userName']=='root'
    # Losing the source acknowledgement must not produce another history event.
    before=event(api,'CreateUser')[0]
    import requests
    headers={'x-amz-target':'AwsEmulatedCloudTrail.RecordEvents','authorization':'AWS4-HMAC-SHA256 Credential=000000000000/20261204/us-east-1/cloudtrail/aws4_request, Signature=local'}
    assert requests.post(api.meta.endpoint_url,headers=headers,json={'Events':[before]},timeout=5).status_code==200
    assert len(event(api,'CreateUser'))==6


def test_selected_s3_events_deliver_gzip_retry_outages_and_preserve_destinations(services,name):
    cp,endpoint,ctdb=services('cloudtrail');api=client(endpoint,'cloudtrail')
    sp,endpoint,sdb=services('s3');s3=client(endpoint,'s3')
    source=name+'-app';dest=name+'-audit'
    s3.create_bucket(Bucket=source);s3.create_bucket(Bucket=dest)
    arn=api.create_trail(Name=name,S3BucketName=dest,S3KeyPrefix='one')['TrailARN']
    api.put_event_selectors(TrailName=arn,EventSelectors=[{'ReadWriteType':'WriteOnly','IncludeManagementEvents':False,'DataResources':[{'Type':'AWS::S3::Object','Values':[f'arn:aws:s3:::{source}/selected/']}]}])
    api.start_logging(Name=name)
    s3.put_object(Bucket=source,Key='selected/a',Body=b'never log this body')
    s3.put_object(Bucket=source,Key='ignored/b',Body=b'ignored')
    s3.get_object(Bucket=source,Key='selected/a')['Body'].read()
    records=until(lambda:delivered(s3,dest,'PutObject'))
    assert len(records)==1 and records[0][0].startswith('one/AWSLogs/000000000000/CloudTrail/us-east-1/')
    record=records[0][1];assert record['requestParameters']=={'bucketName':source,'key':'selected/a','Host':source+'.s3.amazonaws.com'}
    assert 'never log this body' not in json.dumps(record)
    assert api.lookup_events(LookupAttributes=[{'AttributeKey':'EventName','AttributeValue':'PutObject'}])['Events']==[]
    # A destination outage retains immutable gzip bytes and its original prefix.
    sp.kill();sp.wait(timeout=10)
    import requests
    extra={**record,'eventID':str(uuid.uuid4()),'requestParameters':{'bucketName':source,'key':'selected/offline'}}
    requests.post(api.meta.endpoint_url,headers={'x-amz-target':'AwsEmulatedCloudTrail.RecordEvents'},json={'Events':[extra]},timeout=5).raise_for_status()
    until(lambda:'LatestDeliveryError' in api.get_trail_status(Name=name))
    api.update_trail(Name=name,S3KeyPrefix='two')
    cp.kill();cp.wait(timeout=10);services('cloudtrail');services('s3')
    rows=until(lambda:(r if len(r:=delivered(s3,dest,'PutObject'))==2 else None))
    assert all(key.startswith('one/') for key,_ in rows)
    assert api.get_trail_status(Name=name)['LatestDeliveryTime']
    api.stop_logging(Name=name)
    s3.put_object(Bucket=source,Key='selected/stopped',Body=b'not recorded')
    time.sleep(.5);assert len(delivered(s3,dest,'PutObject'))==2


def test_advanced_selectors_global_region_and_disabled_management_capture(services,name):
    _,endpoint,_=services('cloudtrail');api=client(endpoint,'cloudtrail')
    _,endpoint,_=services('s3');s3=client(endpoint,'s3');dest=name+'-audit';s3.create_bucket(Bucket=dest)
    _,endpoint,_=services('iam');iam=client(endpoint,'iam')
    api.create_trail(Name=name,S3BucketName=dest,IncludeGlobalServiceEvents=False,IsMultiRegionTrail=True)
    selectors=[{'Name':'users','FieldSelectors':[{'Field':'eventCategory','Equals':['Management']},{'Field':'eventName','StartsWith':['Create'],'NotEquals':['CreateRole']},{'Field':'readOnly','Equals':['false']}]}]
    api.put_event_selectors(TrailName=name,AdvancedEventSelectors=selectors);api.start_logging(Name=name)
    iam.create_user(UserName=name+'excluded');time.sleep(.5)
    assert delivered(s3,dest,'CreateUser')==[]
    api.update_trail(Name=name,IncludeGlobalServiceEvents=True)
    iam.create_user(UserName=name+'included')
    assert until(lambda:delivered(s3,dest,'CreateUser'))
    assert len(event(api,'CreateUser'))==2
    assert api.get_event_selectors(TrailName=name)['AdvancedEventSelectors']==selectors


def test_history_and_delivery_queue_commit_together_and_source_ack_replays(services,name):
    _,endpoint,ctdb=services('cloudtrail');api=client(endpoint,'cloudtrail')
    _,endpoint,idb=services('iam');iam=client(endpoint,'iam')
    api.create_trail(Name=name,S3BucketName='missing-audit-bucket')
    api.start_logging(Name=name)
    with sqlite3.connect(ctdb) as db:db.execute("CREATE TRIGGER fail_delivery BEFORE INSERT ON cloudtrail_deliveries BEGIN SELECT RAISE(ABORT,'injected queue failure'); END")
    iam.create_user(UserName=name)
    time.sleep(.5)
    with sqlite3.connect(ctdb) as db:
        assert db.execute("SELECT count(*) FROM cloudtrail_events WHERE json_extract(document,'$.eventName')='CreateUser'").fetchone()[0]==0
        db.execute('DROP TRIGGER fail_delivery')
    with sqlite3.connect(idb) as db:db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON cloudtrail_capture_pending BEGIN SELECT RAISE(ABORT,'injected ack failure'); END")
    until(lambda:event(api,'CreateUser'))
    time.sleep(.5);assert len(event(api,'CreateUser'))==1
    with sqlite3.connect(idb) as db:
        assert db.execute('SELECT count(*) FROM cloudtrail_capture_pending').fetchone()[0]==1
        db.execute('DROP TRIGGER fail_ack')
    def drained():
        with sqlite3.connect(idb) as db:return db.execute('SELECT count(*) FROM cloudtrail_capture_pending').fetchone()[0]==0
    until(drained)
    api.delete_trail(Name=name)
    with sqlite3.connect(ctdb) as db:assert db.execute('SELECT count(*) FROM cloudtrail_deliveries').fetchone()[0]==0


def test_combined_management_and_data_delivery_and_failure_history(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint,'cloudtrail');s3=client(endpoint,'s3');iam=client(endpoint,'iam')
    source=name+'-app';dest=name+'-audit';s3.create_bucket(Bucket=source);s3.create_bucket(Bucket=dest)
    api.create_trail(Name=name,S3BucketName=dest)
    api.put_event_selectors(TrailName=name,EventSelectors=[{'IncludeManagementEvents':True,'DataResources':[{'Type':'AWS::S3::Object','Values':[f'arn:aws:s3:::{source}/']}]}])
    api.start_logging(Name=name)
    iam.create_user(UserName=name)
    with pytest.raises(ClientError):iam.get_user(UserName='not-a-user')
    s3.put_object(Bucket=source,Key='a',Body=b'actual bytes')
    assert until(lambda:delivered(s3,dest,'CreateUser'))
    assert until(lambda:delivered(s3,dest,'PutObject'))
    assert event(api,'GetUser')[0]['errorCode']=='NoSuchEntityException'
    assert event(api,'CreateUser')[0]['responseElements']['user']['userName']==name


@pytest.mark.parametrize('independent', [False, True])
def test_kms_delivery_retries_disabled_key_and_preserves_encryption(emulator,services,name,independent):
    if independent:
        _,endpoint,_=services('cloudtrail');api=client(endpoint,'cloudtrail')
        _,endpoint,_=services('s3');s3=client(endpoint,'s3')
        _,endpoint,_=services('kms');kms=client(endpoint,'kms')
    else:
        _,endpoint,_=emulator();api=client(endpoint,'cloudtrail');s3=client(endpoint,'s3');kms=client(endpoint,'kms')
    source=name+'-app';dest=name+'-audit'
    s3.create_bucket(Bucket=source);s3.create_bucket(Bucket=dest)
    key=kms.create_key()['KeyMetadata']['Arn']
    api.create_trail(Name=name,S3BucketName=dest,KmsKeyId=key)
    api.put_event_selectors(TrailName=name,EventSelectors=[{'IncludeManagementEvents':False,'DataResources':[{'Type':'AWS::S3::Object','Values':[f'arn:aws:s3:::{source}/']}]}])
    api.start_logging(Name=name)
    kms.disable_key(KeyId=key)
    s3.put_object(Bucket=source,Key='encrypted-audit',Body=b'application data')
    until(lambda:api.get_trail_status(Name=name).get('LatestDeliveryError'))
    assert s3.list_objects_v2(Bucket=dest).get('Contents',[])==[]
    kms.enable_key(KeyId=key)
    records=until(lambda:delivered(s3,dest,'PutObject'))
    assert len(records)==1
    metadata=s3.head_object(Bucket=dest,Key=records[0][0])
    assert metadata['ServerSideEncryption']=='aws:kms' and metadata['SSEKMSKeyId']==key
    assert records[0][1]['requestParameters']['key']=='encrypted-audit'
    kms.disable_key(KeyId=key)
    with pytest.raises(ClientError):s3.get_object(Bucket=dest,Key=records[0][0])


def test_remote_capture_owner_survives_adding_cloudtrail(emulator,services,tmp_path,name):
    import os
    _,endpoint,ctdb=services('cloudtrail');api=client(endpoint,'cloudtrail')
    source,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_IAM_BINARY'])
    iam=client(endpoint,'iam');iam.create_user(UserName=name+'before')
    until(lambda:event(api,'CreateUser'))
    source.kill();source.wait(timeout=10)
    emulator()
    iam.create_user(UserName=name+'after')
    until(lambda:len(event(api,'CreateUser'))==2)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT owner FROM cloudtrail_capture_owner').fetchone()[0]=='remote'
        assert db.execute('SELECT count(*) FROM cloudtrail_events').fetchone()[0]==0


def test_local_capture_owner_survives_removing_cloudtrail(emulator,name):
    import os
    source,endpoint,database=emulator();iam=client(endpoint,'iam');api=client(endpoint,'cloudtrail')
    iam.create_user(UserName=name+'before');assert len(event(api,'CreateUser'))==1
    source.kill();source.wait(timeout=10)
    source,_,_=emulator(executable=os.environ['AWS_MOCK_IAM_BINARY'])
    iam.create_user(UserName=name+'during')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT owner FROM cloudtrail_capture_owner').fetchone()[0]=='local'
        assert db.execute('SELECT count(*) FROM cloudtrail_capture_pending').fetchone()[0]==1
    source.kill();source.wait(timeout=10);emulator()
    until(lambda:len(event(api,'CreateUser'))==2)
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM cloudtrail_capture_pending').fetchone()[0]==0


def test_failed_destination_does_not_starve_other_trails(services,name):
    import requests
    _,endpoint,_=services('cloudtrail');api=client(endpoint,'cloudtrail')
    _,endpoint,_=services('s3');s3=client(endpoint,'s3')
    broken=name+'-missing';healthy=name+'-ready';s3.create_bucket(Bucket=healthy)
    for bucket,action in [(broken,'MissingDestination'),(healthy,'HealthyDestination')]:
        api.create_trail(Name=bucket,S3BucketName=bucket)
        api.put_event_selectors(TrailName=bucket,AdvancedEventSelectors=[{'FieldSelectors':[{'Field':'eventCategory','Equals':['Management']},{'Field':'eventName','Equals':[action]}]}])
        api.start_logging(Name=bucket)
    record={'recipientAccountId':'000000000000','awsRegion':'us-east-1','eventTime':time.strftime('%Y-%m-%dT%H:%M:%SZ',time.gmtime()),'eventSource':'iam.amazonaws.com','eventCategory':'Management','readOnly':False}
    def ingest(action,count):
        requests.post(api.meta.endpoint_url,headers={'x-amz-target':'AwsEmulatedCloudTrail.RecordEvents'},json={'Events':[{**record,'eventID':str(uuid.uuid4()),'eventName':action} for _ in range(count)]},timeout=5).raise_for_status()
    ingest('MissingDestination',100)
    ingest('HealthyDestination',1)
    assert until(lambda:delivered(s3,healthy,'HealthyDestination'))
    assert api.get_trail_status(Name=broken)['LatestDeliveryError']
    s3.create_bucket(Bucket=broken)
    until(lambda:len(s3.list_objects_v2(Bucket=broken).get('Contents',[]))==100)
    assert len(delivered(s3,broken,'MissingDestination'))==100


@pytest.mark.parametrize('independent', [False, True])
def test_s3_delivery_ack_failure_preserves_pending_payload(emulator,services,name,independent):
    if independent:
        _,endpoint,database=services('cloudtrail');api=client(endpoint,'cloudtrail')
        _,endpoint,_=services('s3');s3=client(endpoint,'s3')
    else:
        _,endpoint,database=emulator();api=client(endpoint,'cloudtrail');s3=client(endpoint,'s3')
    source=name+'-app';dest=name+'-audit';s3.create_bucket(Bucket=source);s3.create_bucket(Bucket=dest)
    s3.put_bucket_versioning(Bucket=dest,VersioningConfiguration={'Status':'Enabled'})
    api.create_trail(Name=name,S3BucketName=dest)
    api.put_event_selectors(TrailName=name,EventSelectors=[{'IncludeManagementEvents':False,'DataResources':[{'Type':'AWS::S3::Object','Values':[f'arn:aws:s3:::{source}/']}]}])
    api.start_logging(Name=name)
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_s3_ack BEFORE DELETE ON cloudtrail_deliveries BEGIN SELECT RAISE(ABORT,'injected acknowledgement failure'); END")
    s3.put_object(Bucket=source,Key='a',Body=b'payload')
    until(lambda:api.get_trail_status(Name=name).get('LatestDeliveryError'))
    objects=s3.list_object_versions(Bucket=dest).get('Versions',[])
    assert bool(objects)==independent
    with sqlite3.connect(database) as db:
        key,body=db.execute('SELECT key,body FROM cloudtrail_deliveries').fetchone()
        db.execute('DROP TRIGGER fail_s3_ack')
    def drained():
        with sqlite3.connect(database) as db:return db.execute('SELECT count(*) FROM cloudtrail_deliveries').fetchone()[0]==0
    until(drained)
    versions=s3.list_object_versions(Bucket=dest)['Versions']
    assert len(versions)>=2 if independent else len(versions)==1
    for version in versions:
        assert version['Key']==key
        assert s3.get_object(Bucket=dest,Key=key,VersionId=version['VersionId'])['Body'].read()==body
    assert not api.get_trail_status(Name=name)['LatestDeliveryError']


@pytest.mark.parametrize('independent', [False, True])
@pytest.mark.parametrize('home,region,partition,suffix', [('us-east-1','us-west-2','aws','amazonaws.com'),('cn-north-1','cn-northwest-1','aws-cn','amazonaws.com.cn')])
def test_circular_s3_delivery_preserves_event_region_and_partition(emulator,services,name,independent,home,region,partition,suffix):
    if independent:
        _,endpoint,database=services('cloudtrail');api=client(endpoint,'cloudtrail',region=home)
        _,endpoint,_=services('s3')
    else:
        _,endpoint,database=emulator();api=client(endpoint,'cloudtrail',region=home)
    s3=client(endpoint,'s3',region=home);source_api=client(endpoint,'s3',region=region)
    source=name+'-app';dest=name+'-audit'
    s3.create_bucket(Bucket=dest,**({'CreateBucketConfiguration':{'LocationConstraint':home}} if home!='us-east-1' else {}))
    source_api.create_bucket(Bucket=source,CreateBucketConfiguration={'LocationConstraint':region})
    api.create_trail(Name=name,S3BucketName=dest,IsMultiRegionTrail=True)
    api.put_event_selectors(TrailName=name,EventSelectors=[{'ReadWriteType':'WriteOnly','IncludeManagementEvents':False,'DataResources':[{'Type':'AWS::S3::Object','Values':[f'arn:{partition}:s3:::*/*']}]}])
    api.start_logging(Name=name)
    source_api.put_object(Bucket=source,Key='seed',Body=b'seed')
    try:
        records=until(lambda:[(key,record) for key,record in delivered(s3,dest,'PutObject') if record['requestParameters']['bucketName']==dest])
        for key,record in records:
            assert '/CloudTrail/'+region+'/' in key
            assert record['awsRegion']==region and record['userAgent']=='cloudtrail.amazonaws.com'
            assert record['requestParameters']['Host']==dest+'.s3.'+suffix
            assert {r['type'] for r in record['resources']}=={'AWS::S3::Bucket','AWS::S3::Object'}
            assert all(r['ARN'].startswith(f'arn:{partition}:s3:::{dest}') for r in record['resources'])
    finally:api.stop_logging(Name=name)
    def drained():
        with sqlite3.connect(database) as db:return db.execute('SELECT count(*) FROM cloudtrail_deliveries').fetchone()[0]==0
    until(drained)
    before=len(s3.list_objects_v2(Bucket=dest)['Contents']);time.sleep(.5)
    assert len(s3.list_objects_v2(Bucket=dest)['Contents'])==before


def test_s3_bucket_data_events_retention_alias_and_failed_reads(emulator,name):
    from datetime import datetime,timedelta,timezone
    import requests
    _,endpoint,database=emulator();api=client(endpoint,'cloudtrail');s3=client(endpoint,'s3')
    source=name+'-app';dest=name+'-audit';s3.create_bucket(Bucket=source,ObjectLockEnabledForBucket=True);s3.create_bucket(Bucket=dest)
    version=s3.put_object(Bucket=source,Key='data',Body=b'payload')['VersionId']
    api.create_trail(Name=name,S3BucketName=dest)
    api.put_event_selectors(TrailName=name,EventSelectors=[{'IncludeManagementEvents':False,'DataResources':[{'Type':'AWS::S3::Object','Values':[f'arn:aws:s3:::{source}']}]}])
    api.start_logging(Name=name)
    s3.head_bucket(Bucket=source)
    s3.list_object_versions(Bucket=source)
    s3.list_objects(Bucket=source,MaxKeys=1,Marker='a')
    s3.list_objects_v2(Bucket=source,MaxKeys=1)
    s3.put_object_retention(Bucket=source,Key='data',VersionId=version,Retention={'Mode':'GOVERNANCE','RetainUntilDate':datetime.now(timezone.utc)+timedelta(days=1)})
    s3.get_object_retention(Bucket=source,Key='data',VersionId=version)
    with pytest.raises(ClientError):s3.head_object(Bucket=source,Key='missing')
    response=requests.post(endpoint+'/'+source+'/data?select&select-type=2',data='<SelectObjectContentRequest/>',timeout=5)
    assert response.status_code>=400
    api.stop_logging(Name=name)
    def drained():
        with sqlite3.connect(database) as db:return db.execute('SELECT count(*) FROM cloudtrail_deliveries').fetchone()[0]==0
    until(drained)
    records=[]
    for item in s3.list_objects_v2(Bucket=dest)['Contents']:
        records+=json.loads(gzip.decompress(s3.get_object(Bucket=dest,Key=item['Key'])['Body'].read()))['Records']
    assert sorted(r['eventName'] for r in records)==sorted(['HeadBucket','ListObjectVersions','ListObjects','ListObjects','PutObjectLockRetention','GetObjectRetention','HeadObject','SelectObjectContent'])
    for record in records:
        assert record['eventCategory']=='Data'
        assert record['readOnly']==(record['eventName']!='PutObjectLockRetention')
        bucket_call=record['eventName'] in ['HeadBucket','ListObjectVersions','ListObjects']
        assert ('key' not in record['requestParameters'])==bucket_call
        assert len(record['resources'])==(1 if bucket_call else 2)
        if record['eventName'] in ['HeadObject','SelectObjectContent']:assert record['errorCode']
    for action in ['HeadBucket','ListObjectVersions','PutObjectLockRetention']:
        assert event(api,action)==[]


def test_independent_self_capture_failure_rolls_back_s3_delivery(services,name):
    _,endpoint,_=services('cloudtrail');api=client(endpoint,'cloudtrail')
    _,endpoint,database=services('s3');s3=client(endpoint,'s3')
    source=name+'-app';dest=name+'-audit';s3.create_bucket(Bucket=source);s3.create_bucket(Bucket=dest)
    api.create_trail(Name=name,S3BucketName=dest)
    api.put_event_selectors(TrailName=name,EventSelectors=[{'ReadWriteType':'WriteOnly','IncludeManagementEvents':False,'DataResources':[{'Type':'AWS::S3::Object','Values':['arn:aws:s3:::*/*']}]}])
    api.start_logging(Name=name)
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_self BEFORE INSERT ON cloudtrail_capture_pending WHEN json_extract(NEW.document,'$.userAgent')='cloudtrail.amazonaws.com' BEGIN SELECT RAISE(ABORT,'injected self capture failure'); END")
    s3.put_object(Bucket=source,Key='seed',Body=b'payload')
    until(lambda:api.get_trail_status(Name=name).get('LatestDeliveryError'))
    assert s3.list_objects_v2(Bucket=dest).get('Contents',[])==[]
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_self')
    try:
        until(lambda:[record for _,record in delivered(s3,dest,'PutObject') if record.get('userAgent')=='cloudtrail.amazonaws.com'])
    finally:api.stop_logging(Name=name)
