"""Native cron -> Insights -> ordinary S3 objects and default EventBridge completion."""
import json
import sqlite3
import time

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError
from test_logs import client, setup
from test_logs_insights import put


def service(endpoint, name):
    return boto3.client(name, endpoint_url=endpoint, region_name='us-east-1',
                       aws_access_key_id='test', aws_secret_access_key='test',
                       config=Config(retries={'max_attempts': 0}))


def query_role(api, name="query"):
    endpoint = api.meta.endpoint_url
    services = requests.get(endpoint + '/health', timeout=5).json()['services']
    if not {'iam', 'sts'}.issubset(services):
        return f'arn:aws:iam::000000000000:role/{name}'
    iam = service(endpoint, 'iam')
    try:
        return iam.get_role(RoleName=name)['Role']['Arn']
    except ClientError as error:
        if error.response['Error']['Code'] != 'NoSuchEntity':
            raise
    role = iam.create_role(RoleName=name, AssumeRolePolicyDocument=json.dumps({
        'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow',
            'Principal': {'Service': 'logs.amazonaws.com'}, 'Action': 'sts:AssumeRole'}]}))['Role']['Arn']
    actions = (['logs:StartQuery', 'logs:GetQueryResults', 'logs:DescribeLogGroups'] if name == 'query'
               else ['logs:CreateLookupTable', 'logs:UpdateLookupTable', 'logs:GetQueryResults', 's3:PutObject'])
    iam.put_role_policy(RoleName=name, PolicyName=name, PolicyDocument=json.dumps({
        'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow',
            'Action': actions,
            'Resource': '*'}]}))
    return role


def create(api, name, destination, query='fields text | sort text asc'):
    if any(item.get('roleArn') == 'arn:aws:iam::000000000000:role/delivery' for item in destination.values()):
        query_role(api, 'delivery')
    return api.create_scheduled_query(name=name, queryLanguage='CWLI', queryString=query,
        logGroupIdentifiers=[name], scheduleExpression='cron(0 0 1 1 ? 2199)',
        executionRoleArn=query_role(api),
        destinationConfiguration=destination)['scheduledQueryArn']


def trigger(database):
    # Move the persisted cron deadline forward rather than waiting for a wall-clock minute.
    with sqlite3.connect(database) as db:
        db.execute('UPDATE logs_scheduled_queries SET next_run=?', (int(time.time()*1000),))


def history(api, arn):
    deadline=time.monotonic()+20
    while time.monotonic()<deadline:
        result=api.get_scheduled_query_history(identifier=arn, startTime=0,
            endTime=int(time.time()*1000)+60000)['triggerHistory']
        if result and result[0]['executionStatus']!='Running':
            return result[0]
        time.sleep(.05)
    raise AssertionError(result)


def destination(bucket):
    return {'s3Configuration': {'destinationIdentifier': f's3://{bucket}/results',
        'roleArn': 'arn:aws:iam::000000000000:role/delivery', 'ownerAccountId': '000000000000'}}


def test_scheduled_query_s3_rows_event_and_restart(emulator, name):
    process, endpoint, database=emulator()
    api=client(endpoint); s3=service(endpoint,'s3'); events=service(endpoint,'events'); sqs=service(endpoint,'sqs')
    setup(api,name); put(api,name,[{'text':'beta'}, {'text':'alpha'}])
    s3.create_bucket(Bucket=name)
    s3.put_bucket_versioning(Bucket=name,VersioningConfiguration={'Status':'Enabled'})
    queue=sqs.create_queue(QueueName=name)['QueueUrl']
    queue_arn=sqs.get_queue_attributes(QueueUrl=queue,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    events.put_rule(Name=name,EventPattern=json.dumps({'source':['aws.logs'],'detail-type':['Scheduled Query Completed']}))
    events.put_targets(Rule=name,Targets=[{'Id':'queue','Arn':queue_arn}])
    arn=create(api,name,destination(name)); trigger(database)
    run=history(api,arn)
    assert run['executionStatus']=='Complete',run
    delivery=run['destinations'][0]
    assert delivery['status']=='COMPLETE',delivery
    listed=s3.list_objects_v2(Bucket=name,Prefix='results/')['Contents']
    assert len(listed)==1
    key=listed[0]['Key']
    obj=s3.get_object(Bucket=name,Key=key)
    assert obj['ContentType']=='application/json'
    assert json.loads(obj['Body'].read())==[{'text':'alpha'},{'text':'beta'}]
    assert delivery['processedIdentifier']==f's3://{name}/{key}'
    result=api.get_query_results(queryId=run['queryId'])
    assert len(result['results'])==2
    deadline=time.monotonic()+10
    messages=[]
    while not messages and time.monotonic()<deadline:
        messages=sqs.receive_message(QueueUrl=queue,WaitTimeSeconds=1).get('Messages',[])
    assert len(messages)==1
    event=json.loads(messages[0]['Body'])
    assert event['resources']==[arn]
    assert event['detail']['queryId']==run['queryId']
    assert event['detail']['statistics']['resultCount']==2
    assert 'results' not in event['detail']
    sqs.delete_message(QueueUrl=queue,ReceiptHandle=messages[0]['ReceiptHandle'])
    # Disable future triggers, then confirm a completed run cannot redeliver on restart.
    api.update_scheduled_query(identifier=arn,state='DISABLED',queryLanguage='CWLI',
        queryString='fields text | sort text asc',scheduleExpression='cron(* * * * ? *)',
        executionRoleArn=query_role(api))
    process.kill();process.wait(timeout=10);emulator()
    assert history(api,arn)==run
    assert len(s3.list_object_versions(Bucket=name,Prefix='results/')['Versions'])==1
    assert not sqs.receive_message(QueueUrl=queue,WaitTimeSeconds=1).get('Messages')


def test_scheduled_query_delivery_failure_and_empty_rows(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint);s3=service(endpoint,'s3')
    setup(api,name);put(api,name,[{'text':'match'}])
    arn=create(api,name,destination(name));trigger(database)
    run=history(api,arn)
    assert run['executionStatus']=='Complete'
    assert run['destinations'][0]['status']=='FAILED'
    assert 'bucket' in run['destinations'][0]['errorMessage'].lower()
    api.delete_scheduled_query(identifier=arn)
    s3.create_bucket(Bucket=name)
    arn=create(api,name,destination(name),"fields text | filter text = 'absent'");trigger(database)
    assert history(api,arn)['destinations'][0]['status']=='COMPLETE'
    key=s3.list_objects_v2(Bucket=name)['Contents'][0]['Key']
    assert json.loads(s3.get_object(Bucket=name,Key=key)['Body'].read())==[]


@pytest.mark.parametrize('change',[
    {'kmsKeyId':'arn:aws:kms:us-west-2:000000000000:key/example'},
    {'ownerAccountId':'111111111111'},
    {'destinationIdentifier':'https://example.com/bucket'},
])
def test_scheduled_query_unsupported_destinations_explicit(emulator,name,change):
    _,endpoint,_=emulator();api=client(endpoint);config=destination(name)
    config['s3Configuration'].update(change)
    with pytest.raises(ClientError,match='ValidationException'):
        create(api,name,config)
    with pytest.raises(ClientError,match='ValidationException'):
        create(api,name,{'lookupTableConfiguration':{'tableName':'invalid-name','roleArn':'arn:aws:iam::000000000000:role/delivery'}})


def test_scheduled_query_completion_without_destination(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint)
    events=service(endpoint,'events');sqs=service(endpoint,'sqs')
    setup(api,name);put(api,name,[{'text':'one'},{'text':'two'}])
    queue=sqs.create_queue(QueueName=name)['QueueUrl']
    queue_arn=sqs.get_queue_attributes(QueueUrl=queue,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    events.put_rule(Name=name,EventPattern=json.dumps({'source':['aws.logs']}))
    events.put_targets(Rule=name,Targets=[{'Id':'queue','Arn':queue_arn}])
    arn=api.create_scheduled_query(name=name,queryLanguage='CWLI',
        queryString='stats count(*) as total',logGroupIdentifiers=[name],
        scheduleExpression='cron(* * * * ? *)',
        executionRoleArn=query_role(api))['scheduledQueryArn']
    trigger(database);run=history(api,arn)
    assert run['executionStatus']=='Complete'
    assert not run.get('destinations')
    deadline=time.monotonic()+10;messages=[]
    while not messages and time.monotonic()<deadline:
        messages=sqs.receive_message(QueueUrl=queue,WaitTimeSeconds=1).get('Messages',[])
    assert len(messages)==1
    detail=json.loads(messages[0]['Body'])['detail']
    assert detail['queryId']==run['queryId']
    assert detail['logGroupIdentifiers']==[name]
    assert detail['statistics']['resultCount']==1
    assert detail['statistics']['recordsMatched']==2
    assert detail['statistics']['logGroupsScanned']==1
    assert 'results' not in detail


def test_scheduled_cleanup_latency_report_to_s3(emulator, name):
    _, endpoint, database = emulator()
    api = client(endpoint)
    s3 = service(endpoint, 's3')
    setup(api, name)
    s3.create_bucket(Bucket=name)
    put(api, name, [{'job': job, 'duration': duration, 'failed': int(duration > 10)}
                    for job, samples in [('job10', [1, 11]), ('job2', list(range(1, 21)))]
                    for duration in samples])
    query = ('stats pct(duration, 95) as p95, sum(failed) as failures, count(*) as runs, '
             'sum(failed) * 100 / count(*) as failurePct by job | sort job asc')
    arn = create(api, name, destination(name), query)
    trigger(database)
    run = history(api, arn)
    assert run['executionStatus'] == 'Complete', run
    key = run['destinations'][0]['processedIdentifier'].removeprefix(f's3://{name}/')
    body = s3.get_object(Bucket=name, Key=key)['Body'].read()
    assert json.loads(body) == [
        {'job': 'job2', 'p95': '19', 'failures': '10', 'runs': '20', 'failurePct': '50'},
        {'job': 'job10', 'p95': '11', 'failures': '1', 'runs': '2', 'failurePct': '50'},
    ]


def test_scheduled_cleanup_retries_roll_up_once_per_job(emulator, name):
    _, endpoint, database = emulator()
    api = client(endpoint)
    s3 = service(endpoint, 's3')
    setup(api, name)
    s3.create_bucket(Bucket=name)
    put(api, name, [{'job': job, 'attempt': attempt, 'elapsed': elapsed}
                    for job, durations in [('expired', [3, 4, 5]), ('orphan', [6, 7]), ('idle', [99])]
                    for attempt, elapsed in enumerate(durations, 1)])
    query = ('filter attempt >= 1 | stats count(*) as attempts, sum(elapsed) as duration by job '
             '| filter attempts >= 2 | stats count(*) as retried, sum(attempts) as runs, '
             'max(duration) as slowest | filter slowest < 15')
    arn = create(api, name, destination(name), query)
    trigger(database)
    run = history(api, arn)
    assert run['executionStatus'] == 'Complete', run
    key = run['destinations'][0]['processedIdentifier'].removeprefix(f's3://{name}/')
    body = s3.get_object(Bucket=name, Key=key)['Body'].read()
    assert json.loads(body) == [{'retried': '2', 'runs': '5', 'slowest': '13'}]
