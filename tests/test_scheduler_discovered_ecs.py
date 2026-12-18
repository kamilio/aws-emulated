"""Scheduler admits ECS work and sends dead letters across independent stores."""
import copy
import json
import os
from types import SimpleNamespace

import pytest
import requests

from test_autoscaling_discovered_tracking import cw_delay
from test_discovered_logs import services, until
from test_ecs import definition
from test_ecs_discovered_credentials import independent
from test_scheduler import config, execute, records, execution_role
from test_service_discovery import publish
from test_sns import client, messages, queue


@pytest.fixture
def scheduled(services, emulator, monkeypatch, tmp_path):
    monkeypatch.setenv('DOCKER_HOST', 'unix:///unavailable/scheduler-independent.sock')
    _, iam_endpoint, _ = services('iam')
    services('sts')
    peer, endpoint, database = services('ecs')
    binary = os.environ.get('AWS_MOCK_SCHEDULER_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_SCHEDULER_BINARY to a Scheduler-only build')
    args = ['--service-endpoints', str(tmp_path/'endpoints.json')]
    process, source, state = emulator(*args, executable=binary)
    assert set(requests.get(source+'/health', timeout=5).json()['services']) == {'scheduler'}
    s = SimpleNamespace(root=tmp_path, process=process, endpoint=source, database=state, peer=peer,
        destination=endpoint, target_database=database, api=client(source,'scheduler'), ecs=client(endpoint,'ecs'), iam_endpoint=iam_endpoint)
    def restart(executable=None, discovery=True):
        if s.process.poll() is None: s.process.kill();s.process.wait(timeout=10)
        # A harmless explicit option clears the fixture's remembered arguments.
        s.process,_,_ = emulator(*(args if discovery else ['--endpoint',source]), executable=executable or binary)
    s.restart = restart
    return s


def target(s, name='job', *, account='test', region='us-east-1'):
    ecs = client(s.destination, 'ecs', account=account, region=region)
    cluster = ecs.create_cluster(clusterName='jobs')['cluster']['clusterArn']
    task = definition(ecs, family=name, networkMode='bridge', tags=[{'key':'source','value':'definition'}])
    request = config(name, target=cluster)
    request['Target']['RoleArn'] = execution_role(s.iam_endpoint, account, region)
    request['Target']['EcsParameters'] = {'TaskDefinitionArn':task['taskDefinitionArn'], 'TaskCount':2,
        'Group':'scheduled', 'PropagateTags':'TASK_DEFINITION', 'Tags':[{'key':'source','value':'schedule'}]}
    request['Target']['Input'] = json.dumps({'containerOverrides':[{'name':'web','environment':[
        {'name':'SCHEDULE','value':'<aws.scheduler.schedule-arn>'},
        {'name':'EXECUTION','value':'<aws.scheduler.execution-id>'},
        {'name':'ATTEMPT','value':'<aws.scheduler.attempt-number>'}]}]})
    return request


def tasks(s):
    return [json.loads(v[0]) for v in records(s.target_database,'SELECT document FROM ecs_tasks ORDER BY arn')]


def drained(s):
    until(lambda:not records(s.database,'SELECT id FROM scheduler_deliveries'))
    assert not records(s.database,'SELECT delivery FROM scheduler_remote_requests')


@pytest.mark.parametrize('account,region', [('test','us-east-1'),('111122223333','cn-north-1'),('111122223333','us-gov-west-1')])
def test_scoped_admission_overrides_defaults_and_independent_restarts(scheduled, services, account, region):
    s=scheduled;api=client(s.endpoint,'scheduler',account=account,region=region)
    request=target(s,account=account,region=region)
    arn=api.create_schedule(**request)['ScheduleArn']
    until(lambda:len(tasks(s))==2);drained(s)
    before=tasks(s)
    for task in before:
        assert task['group']=='scheduled'
        assert task['tags']==[{'key':'source','value':'schedule'}]
        env={v['name']:v['value'] for v in task['overrides']['containerOverrides'][0]['environment']}
        assert env['SCHEDULE']==arn and env['ATTEMPT']=='1' and len(env['EXECUTION'])==16
        assert task['taskArn'].split(':')[3:5]==arn.split(':')[3:5]
    assert not records(s.database,"SELECT name FROM sqlite_master WHERE name IN ('ecs_tasks','local_credentials','queues')")
    s.restart();s.peer.kill();s.peer.wait(timeout=10);s.peer,_,_=services('ecs')
    assert {t['taskArn'] for t in tasks(s)}=={t['taskArn'] for t in before}
    request['Name']='defaults';request['Target'].pop('Input')
    api.create_schedule(**request)
    until(lambda:len(tasks(s))==4);drained(s)
    assert sum(t['overrides']=={'containerOverrides':[]} for t in tasks(s))==2
    api.delete_schedule(Name='job');api.delete_schedule(Name='defaults')
    assert len(tasks(s))==4  # deleting a schedule does not stop admitted tasks


@pytest.mark.parametrize('failure',['lost-response','source-checkpoint','source-crash'])
def test_accepted_requests_replay_after_ambiguous_failures(scheduled, services, failure):
    s=scheduled;request=target(s)
    if failure=='source-checkpoint':
        execute(s.database,"CREATE TRIGGER fail_ack BEFORE DELETE ON scheduler_deliveries BEGIN SELECT RAISE(FAIL,'source acknowledgement failed'); END")
    with cw_delay(s,services,'RunTask',service='ecs',lose=failure=='lost-response',first_only=True) as (entered,release,calls):
        s.api.create_schedule(**request)
        assert entered.wait(10)
        before=tasks(s);assert len(before)==2
        saved=records(s.database,'SELECT request FROM scheduler_remote_requests')[0][0]
        # The remote request has no source database lock, and replay works even
        # after the original definition is deregistered and a new revision exists.
        s.api.create_schedule(**dict(request,Name='other',State='DISABLED'))
        s.ecs.deregister_task_definition(taskDefinition=request['Target']['EcsParameters']['TaskDefinitionArn'])
        definition(s.ecs,family='job',networkMode='bridge')
        if failure=='source-crash':
            s.process.kill();s.process.wait(timeout=10)
        release.set()
        if failure=='source-checkpoint':
            until(lambda:len(calls)>=2)
            assert records(s.database,'SELECT request FROM scheduler_remote_requests')==[(saved,)]
            execute(s.database,'DROP TRIGGER fail_ack')
        if failure=='source-crash':s.restart()
        drained(s)
        assert len(calls)>=2 and all(v==calls[0] for v in calls)
    assert {t['taskArn'] for t in tasks(s)}=={t['taskArn'] for t in before}
    assert records(s.target_database,'SELECT count(*) FROM ecs_requests')==[(1,)]


def test_source_staging_and_destination_batch_failures_are_atomic(scheduled):
    s=scheduled;request=target(s)
    execute(s.database,"CREATE TRIGGER fail_stage BEFORE INSERT ON scheduler_remote_requests BEGIN SELECT RAISE(FAIL,'stage failed'); END")
    s.api.create_schedule(**request)
    until(lambda:records(s.database,'SELECT id FROM scheduler_deliveries'))
    until(lambda:'stage failed' in (s.root/'server.log').read_text())
    assert not tasks(s)
    execute(s.target_database,"CREATE TRIGGER fail_batch BEFORE INSERT ON ecs_tasks WHEN (SELECT count(*) FROM ecs_tasks)>0 BEGIN SELECT RAISE(FAIL,'batch failed'); END")
    execute(s.database,'DROP TRIGGER fail_stage')
    until(lambda:records(s.database,'SELECT attempts FROM scheduler_deliveries WHERE attempts>0'))
    assert not tasks(s) and not records(s.target_database,'SELECT token FROM ecs_requests')
    execute(s.target_database,'DROP TRIGGER fail_batch')
    until(lambda:len(tasks(s))==2);drained(s)


def test_missing_discovery_and_destination_outage_preserve_pending_work(scheduled, services):
    s=scheduled;request=target(s)
    publish(s.root,{})
    s.api.create_schedule(**request)
    until(lambda:records(s.database,"SELECT id FROM scheduler_deliveries WHERE last_error LIKE 'ServiceDisabled:%'"))
    assert records(s.database,'SELECT attempts FROM scheduler_deliveries')==[(0,)]
    s.restart(discovery=False)
    assert not tasks(s)
    s.peer.kill();s.peer.wait(timeout=10)
    s.restart();publish(s.root,services.endpoints)
    until(lambda:records(s.database,'SELECT attempts FROM scheduler_deliveries WHERE attempts>0'))
    s.peer,_,_=services('ecs')
    until(lambda:len(tasks(s))==2);drained(s)


def test_remote_dead_letters_survive_outage_restart_and_schedule_updates(scheduled,services):
    s=scheduled;peer,endpoint,database=services('sqs');sqs=client(endpoint,'sqs')
    url,arn=queue(sqs,'dead');request=target(s)
    request['Target'].update(DeadLetterConfig={'Arn':arn},RetryPolicy={'MaximumRetryAttempts':0})
    request['Target']['Input']='{"containerOverrides":[{"name":"missing"}]}'
    peer.kill();peer.wait(timeout=10)
    s.api.create_schedule(**request)
    terminal=until(lambda:records(s.database,'SELECT terminal FROM scheduler_deliveries WHERE terminal IS NOT NULL'))
    assert not tasks(s)
    replacement=copy.deepcopy(request);replacement['Target']['Input']='{}'
    s.api.update_schedule(**replacement);s.restart()
    until(lambda:records(s.database,"SELECT last_error FROM scheduler_deliveries WHERE last_error LIKE 'InternalError:%'"))
    assert records(s.database,'SELECT terminal FROM scheduler_deliveries')==terminal
    services('sqs')
    result=messages(sqs,url)[0];drained(s)
    assert result['MessageAttributes']['ERROR_CODE']['StringValue']=='InvalidParameterException'
    assert json.loads(result['Body'])['overrides']['containerOverrides'][0]['name']=='missing'
    assert not tasks(s)


def test_expired_occurrence_goes_to_dead_letter_without_admission(scheduled,services):
    s=scheduled;_,endpoint,_=services('sqs');sqs=client(endpoint,'sqs');url,arn=queue(sqs,'expired')
    request=target(s);request['Target'].update(DeadLetterConfig={'Arn':arn},RetryPolicy={'MaximumEventAgeInSeconds':60})
    publish(s.root,{})
    s.api.create_schedule(**request)
    until(lambda:records(s.database,'SELECT delivery FROM scheduler_remote_requests'))
    execute(s.database,'UPDATE scheduler_deliveries SET created=created-61,available=0')
    publish(s.root,services.endpoints)
    result=messages(sqs,url)[0];drained(s)
    assert result['MessageAttributes']['ERROR_CODE']['StringValue']=='EventAgeExceeded'
    assert not tasks(s)


def test_delete_during_admission_does_not_recreate_schedule_or_cancel_accepted_tasks(scheduled,services):
    s=scheduled;request=target(s)
    with cw_delay(s,services,'RunTask',service='ecs',first_only=True) as (entered,release,calls):
        s.api.create_schedule(**request);assert entered.wait(10)
        before=tasks(s);assert len(before)==2
        s.api.delete_schedule(Name='job')
        release.set()
    drained(s)
    assert not s.api.list_schedules()['Schedules']
    assert {t['taskArn'] for t in tasks(s)}=={t['taskArn'] for t in before}


def test_adding_modules_preserves_remote_target_and_dead_letter_owners(scheduled,services):
    full=os.environ.get('AWS_MOCK_SCHEDULER_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_SCHEDULER_FULL_BINARY')
    s=scheduled;_,endpoint,_=services('sqs');sqs=client(endpoint,'sqs');url,arn=queue(sqs,'remote')
    request=target(s);request['State']='DISABLED';request['Target']['DeadLetterConfig']={'Arn':arn}
    s.api.create_schedule(**request);s.restart(executable=full)
    request['State']='ENABLED';s.api.update_schedule(**request)
    until(lambda:len(tasks(s))==2);drained(s)
    assert not records(s.database,'SELECT arn FROM ecs_tasks')
    request['Target']['Input']='{"containerOverrides":[{"name":"missing"}]}'
    request['Target']['RetryPolicy']={'MaximumRetryAttempts':0}
    # Reconfigure the existing remote schedule, retaining its service owners.
    request['Name']='job';request['ScheduleExpression']='rate(2 hours)'
    s.api.update_schedule(**request)
    assert messages(sqs,url)[0]['MessageAttributes']['ERROR_CODE']['StringValue']=='InvalidParameterException'
    drained(s)
    assert records(s.database,'SELECT target_source,dead_letter_source FROM scheduler_schedules')==[('ecs','sqs')]


def test_legacy_pending_work_stays_local_after_module_removal(services,emulator,monkeypatch,tmp_path):
    old=os.environ.get('AWS_MOCK_SCHEDULER_LEGACY_BINARY')
    full=os.environ.get('AWS_MOCK_SCHEDULER_FULL_BINARY')
    source=os.environ.get('AWS_MOCK_SCHEDULER_BINARY')
    if not old or not full or not source:pytest.skip('Set legacy, full and Scheduler-only builds')
    _, iam_endpoint, _ = services('iam')
    services('sts')
    monkeypatch.setenv('DOCKER_HOST','unix:///unavailable/scheduler-legacy.sock')
    _,destination,remote=services('ecs')
    args=['--service-endpoints',str(tmp_path/'endpoints.json')]
    process,endpoint,database=emulator(*args,executable=old)
    local=client(endpoint,'ecs');local.create_cluster(clusterName='jobs');definition(local,family='job',networkMode='bridge')
    s=SimpleNamespace(destination=destination, iam_endpoint=iam_endpoint)
    request=target(s);api=client(endpoint,'scheduler')
    execute(database,"CREATE TRIGGER fail_local BEFORE INSERT ON ecs_tasks BEGIN SELECT RAISE(FAIL,'local admission blocked'); END")
    api.create_schedule(**request)
    until(lambda:records(database,'SELECT attempts FROM scheduler_deliveries WHERE attempts>0'))
    process.kill();process.wait(timeout=10);execute(database,'DROP TRIGGER fail_local')
    process,_,_=emulator(*args,executable=source)
    until(lambda:records(database,"SELECT id FROM scheduler_deliveries WHERE last_error LIKE 'ServiceDisabled:%'"))
    assert records(database,'SELECT target_source FROM scheduler_deliveries')==[('local',)]
    assert not records(remote,'SELECT arn FROM ecs_tasks')
    process.kill();process.wait(timeout=10);emulator(*args,executable=full)
    until(lambda:len(records(database,'SELECT arn FROM ecs_tasks'))==2)
    until(lambda:not records(database,'SELECT id FROM scheduler_deliveries'))
    assert not records(remote,'SELECT arn FROM ecs_tasks')


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1' or not os.environ.get('AWS_MOCK_TEST_ECS_HOST'), reason='Requires the local native ECS runtime')
def test_independent_scheduler_runs_role_backed_tasks_with_sdk_traffic_and_logs(independent,services):
    from test_ecs_discovered_credentials import app, stopped, released
    from test_ecs_credentials import sdk
    from test_ecs_runtime import wait as task_status, docker
    from test_discovered_logs import events
    s=independent
    process,endpoint,database=services('scheduler');api=client(endpoint,'scheduler')
    task=app(s)
    request=config('native',target='arn:aws:ecs:us-east-1:000000000000:cluster/app')
    request['Target']['RoleArn']=execution_role(services.endpoints['iam'])
    request['Target']['EcsParameters']={'TaskDefinitionArn':task['taskDefinitionArn'],'TaskCount':2}
    request['Target']['Input']='{"containerOverrides":[{"name":"app","environment":[{"name":"SCHEDULE","value":"<aws.scheduler.schedule-arn>"}]}]}'
    schedule=api.create_schedule(**request)['ScheduleArn']
    until(lambda:len(s.api.list_tasks(cluster='app')['taskArns'])==2)
    arns=s.api.list_tasks(cluster='app')['taskArns'];before={}
    queue=s.sqs.create_queue(QueueName='scheduled-role')['QueueUrl']
    for arn in arns:
        native=task_status(s.api,arn,'RUNNING')['containers'][0]['runtimeId'];before[arn]=native
        assert sdk(native)['Arn'].endswith('/'+arn.rsplit('/',1)[1])
        command="import boto3,os;s=boto3.client('sqs');q=s.get_queue_url(QueueName='scheduled-role')['QueueUrl'];s.send_message(QueueUrl=q,MessageBody=os.environ['SCHEDULE'])"
        docker('exec',native,'python3','-c',command)
        message=s.sqs.receive_message(QueueUrl=queue)['Messages'][0]
        assert message['Body']==schedule
        s.sqs.delete_message(QueueUrl=queue,ReceiptHandle=message['ReceiptHandle'])
    until(lambda:not records(database,'SELECT id FROM scheduler_deliveries'))
    process.kill();process.wait(timeout=10);services('scheduler');s.restart()
    for arn,native in before.items():assert task_status(s.api,arn,'RUNNING')['containers'][0]['runtimeId']==native
    until(lambda:sum('independent-role-start' in e['message'] for e in events(s.logs,'/aws/ecs/app'))==2)
    api.delete_schedule(Name='native')
    for arn in arns:stopped(s,arn)
    released(s,arns)
    assert not records(database,"SELECT name FROM sqlite_master WHERE name IN ('ecs_tasks','iam_resources','local_credentials','queues')")
    s.sqs.delete_queue(QueueUrl=queue)


def test_public_ip_requires_fargate_on_create_and_update(scheduled):
    from botocore.exceptions import ClientError
    s=scheduled;request=target(s);request['State']='DISABLED'
    parameters=request['Target']['EcsParameters']
    parameters['LaunchType']='EC2'
    parameters['NetworkConfiguration']={'awsvpcConfiguration':{'Subnets':['subnet-local'],'AssignPublicIp':'ENABLED'}}
    with pytest.raises(ClientError,match='ValidationException'):
        s.api.create_schedule(**request)
    assert not s.api.list_schedules()['Schedules']
    parameters['NetworkConfiguration']['awsvpcConfiguration']['AssignPublicIp']='DISABLED'
    s.api.create_schedule(**request)
    before=s.api.get_schedule(Name='job');before.pop('ResponseMetadata')
    parameters['NetworkConfiguration']['awsvpcConfiguration']['AssignPublicIp']='ENABLED'
    with pytest.raises(ClientError,match='ValidationException'):
        s.api.update_schedule(**request)
    after=s.api.get_schedule(Name='job');after.pop('ResponseMetadata');assert after==before
    parameters['LaunchType']='FARGATE';s.api.update_schedule(**request)
    assert s.api.get_schedule(Name='job')['Target']['EcsParameters']['LaunchType']=='FARGATE'
    # Omitted launch type delegates to the cluster capacity-provider strategy.
    parameters.pop('LaunchType');s.api.update_schedule(**request)
    assert 'LaunchType' not in s.api.get_schedule(Name='job')['Target']['EcsParameters']


def test_placement_failure_retries_then_dead_letters_last_attempt(scheduled, services, monkeypatch):
    s = scheduled
    _, endpoint, _ = services('sqs')
    sqs = client(endpoint, 'sqs')
    url, arn = queue(sqs, 'placement')
    request = target(s)
    request['Target'].update(DeadLetterConfig={'Arn': arn}, RetryPolicy={'MaximumRetryAttempts': 1})
    original = requests.post

    def reject(url, **kwargs):
        if url == s.destination and kwargs['headers']['x-amz-target'].endswith('.RunTask'):
            reply = requests.Response()
            reply.status_code = 200
            reply._content = b'{"failures":[{"reason":"RESOURCE:MEMORY"}]}'
            return reply
        return original(url, **kwargs)

    monkeypatch.setattr(requests, 'post', reject)
    with cw_delay(s, services, 'RunTask', service='ecs', first_only=True) as (_, release, calls):
        release.set()
        s.api.create_schedule(**request)
        message = messages(sqs, url)[0]
        drained(s)
    assert len(calls) == 2 and calls[0]['clientToken'] != calls[1]['clientToken']
    assert not tasks(s)
    attributes = message['MessageAttributes']
    assert attributes['ERROR_CODE']['StringValue'] == 'TaskAdmissionFailed'
    assert 'RESOURCE:MEMORY' in attributes['ERROR_MESSAGE']['StringValue']
    assert attributes['RETRY_ATTEMPTS']['StringValue'] == '1'
    assert json.loads(message['Body']) == calls[1]
