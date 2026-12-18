"""ECS workflow ownership and ambiguous replies across independent processes."""
import json
import os
from types import SimpleNamespace

import pytest

from test_autoscaling_discovered_tracking import cw_delay
from test_discovered_logs import services, until
from test_ecs import definition
from test_scheduler import execute, records
from test_service_discovery import publish
from test_sns import client as service
from test_stepfunctions import client, machine, start, finished, wait_for_history
from test_stepfunctions_ecs import task, admitted, observe_stop, statistics


@pytest.fixture
def workflow(services, emulator, monkeypatch, tmp_path):
    monkeypatch.setenv('DOCKER_HOST','unix:///unavailable/workflow-peer.sock')
    peer,destination,target_database=services('ecs')
    binary=os.environ.get('AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    args=['--service-endpoints',str(tmp_path/'endpoints.json')]
    process,endpoint,database=emulator(*args,executable=binary)
    ecs=service(destination,'ecs');ecs.create_cluster(clusterName='jobs');definition(ecs,networkMode='bridge')
    s=SimpleNamespace(root=tmp_path,process=process,peer=peer,endpoint=endpoint,destination=destination,database=database,target_database=target_database,api=client(endpoint),ecs=ecs)
    def restart(executable=None):
        if s.process.poll() is None:s.process.kill();s.process.wait(timeout=10)
        s.process,_,_=emulator(*args,executable=executable or binary)
    s.restart=restart
    return s


@pytest.mark.parametrize('failure',['lost-response','source-crash','source-checkpoint'])
def test_ambiguous_admission_does_not_duplicate_tasks(workflow,services,failure):
    s=workflow
    arn=machine(s.api,{'Cleanup':task()})['stateMachineArn']
    if failure=='source-checkpoint':
        execute(s.database,"CREATE TRIGGER fail_ack BEFORE UPDATE OF response ON stepfunctions_ecs BEGIN SELECT RAISE(FAIL,'response checkpoint failed'); END")
    with cw_delay(s,services,'RunTask',service='ecs',lose=failure=='lost-response',first_only=True) as (entered,release,calls):
        execution=start(s.api,arn)
        assert entered.wait(10)
        before=admitted(s.target_database)
        assert len(before)==1
        saved=records(s.database,'SELECT request FROM stepfunctions_ecs')
        # API calls still work while the destination response is held.
        machine(s.api,name='other')
        s.ecs.deregister_task_definition(taskDefinition='app:1')
        definition(s.ecs,networkMode='bridge')
        if failure=='lost-response':
            # The replay now returns only ARN and statuses. Resolve the original
            # cluster and recover the detailed container result via DescribeTasks.
            observe_stop(s.target_database,before[0]['taskArn'])
        if failure=='source-crash':s.process.kill();s.process.wait(timeout=10)
        release.set()
        if failure=='source-crash':s.restart()
        if failure=='source-checkpoint':
            until(lambda:len(calls)>=2)
            assert records(s.database,'SELECT request FROM stepfunctions_ecs')==saved
            execute(s.database,'DROP TRIGGER fail_ack')
        wait_for_history(s.api,execution,'TaskSubmitted')
        assert len(calls)>=2 and all(v==calls[0] for v in calls)
        if failure!='lost-response':
            observe_stop(s.target_database,before[0]['taskArn'])
        output=json.loads(finished(s.api,execution)['output'])
        assert output['TaskArn']==before[0]['taskArn']
        assert output['Containers'][0]['ExitCode']==0
    assert len(admitted(s.target_database))==1
    assert records(s.target_database,'SELECT count(*) FROM ecs_requests')==[(1,)]


def test_cancel_during_admission_survives_crash_and_stops_admitted_task(workflow,services):
    s=workflow
    arn=machine(s.api,{'Cleanup':task()})['stateMachineArn']
    with cw_delay(s,services,'RunTask',service='ecs',first_only=True) as (entered,release,calls):
        execution=start(s.api,arn)
        assert entered.wait(10)
        task_arn=admitted(s.target_database)[0]['taskArn']
        s.api.stop_execution(executionArn=execution)
        s.process.kill();s.process.wait(timeout=10);release.set();s.restart()
        until(lambda:s.ecs.describe_tasks(cluster='jobs',tasks=[task_arn])['tasks'][0]['desiredStatus']=='STOPPED')
        until(lambda:not records(s.database,'SELECT id FROM stepfunctions_ecs'))
        assert len(admitted(s.target_database))==1
    finished(s.api,execution,'ABORTED')


def test_destination_outage_and_added_module_keep_original_owner(workflow,services):
    s=workflow
    arn=machine(s.api,{'Cleanup':task()})['stateMachineArn']
    publish(s.root,{})
    execution=start(s.api,arn)
    until(lambda:records(s.database,"SELECT id FROM stepfunctions_ecs WHERE last_error LIKE 'ServiceDisabled:%'"))
    s.restart(os.environ['AWS_MOCK_BINARY'])
    publish(s.root,services.endpoints)
    value=until(lambda:admitted(s.target_database))[0]
    assert not admitted(s.database)
    s.peer.kill();s.peer.wait(timeout=10)
    assert s.api.describe_execution(executionArn=execution)['status']=='RUNNING'
    s.peer,_,_=services('ecs')
    observe_stop(s.target_database,value['taskArn'])
    finished(s.api,execution)
    assert len(admitted(s.target_database))==1


@pytest.mark.parametrize('failure',['lost-response','source-checkpoint'])
def test_execution_metrics_replay_without_double_counting(workflow,services,failure):
    s=workflow
    _,endpoint,_=services('cloudwatch')
    cw=service(endpoint,'cloudwatch')
    if failure=='source-checkpoint':
        execute(s.database,"CREATE TRIGGER fail_metric_ack BEFORE DELETE ON service_metric_pending BEGIN SELECT RAISE(FAIL,'metric checkpoint failed'); END")
    with cw_delay(s,services,'PublishMetricBatch',lose=failure=='lost-response',first_only=True) as (entered,release,calls):
        arn=machine(s.api,name='metrics')['stateMachineArn']
        execution=start(s.api,arn)
        assert entered.wait(10)
        finished(s.api,execution)
        release.set()
        until(lambda:len(calls)>=2)
        if failure=='source-checkpoint':execute(s.database,'DROP TRIGGER fail_metric_ack')
        until(lambda:not records(s.database,'SELECT id FROM service_metric_pending'))
    dimensions=[{'Name':'StateMachineArn','Value':arn}]
    assert statistics(cw,'AWS/States','ExecutionsStarted',dimensions)=={'Sum':1,'SampleCount':2}
    assert statistics(cw,'AWS/States','ExecutionsSucceeded',dimensions)['Sum']==1


def reject_first_run(s, monkeypatch, include_tasks):
    import requests
    original = requests.post
    payload = {'failures': [{'arn': 'app', 'reason': 'RESOURCE:MEMORY'}]}
    if include_tasks:
        payload['tasks'] = []

    def response(url, **kwargs):
        if url == s.destination and kwargs['headers']['x-amz-target'].endswith('.RunTask'):
            monkeypatch.setattr(requests, 'post', original)
            reply = requests.Response()
            reply.status_code = 200
            reply._content = json.dumps(payload).encode()
            return reply
        return original(url, **kwargs)

    monkeypatch.setattr(requests, 'post', response)


@pytest.mark.parametrize('resource',['ecs:runTask','aws-sdk:ecs:runTask','ecs:runTask.sync','ecs:runTask.waitForTaskToken'])
@pytest.mark.parametrize('include_tasks',[False,True])
def test_http_success_with_admission_failures_matches_integration_pattern(workflow,services,monkeypatch,resource,include_tasks):
    s = workflow
    reject_first_run(s, monkeypatch, include_tasks)
    with cw_delay(s,services,'RunTask',service='ecs',first_only=True) as (_,release,_):
        release.set()
        arn=machine(s.api,{'Cleanup':task(resource)})['stateMachineArn']
        execution=start(s.api,arn)
        if resource.endswith(('.sync','.waitForTaskToken')):
            assert finished(s.api,execution,'FAILED')['error']=='AmazonECS.Unknown'
        else:
            output=json.loads(finished(s.api,execution)['output'])
            expected={'Failures':[{'Arn':'app','Reason':'RESOURCE:MEMORY'}]}
            if include_tasks:expected['Tasks']=[]
            assert output==expected
    assert not admitted(s.target_database)


@pytest.mark.parametrize('include_tasks',[False,True])
def test_http_admission_failure_retry_uses_a_new_attempt_token(workflow,services,monkeypatch,include_tasks):
    s = workflow
    reject_first_run(s, monkeypatch, include_tasks)
    state=task(Retry=[{'ErrorEquals':['AmazonECS.Unknown'],'IntervalSeconds':1,'MaxAttempts':1}])
    arn=machine(s.api,{'Cleanup':state})['stateMachineArn']
    with cw_delay(s,services,'RunTask',service='ecs',first_only=True) as (_,release,calls):
        release.set()
        execution=start(s.api,arn)
        wait_for_history(s.api,execution,'TaskSubmitted')
        values=admitted(s.target_database)
        assert len(values)==1
        assert len(calls)==2
        assert calls[0]['clientToken'] and calls[1]['clientToken']
        assert calls[0]['clientToken']!=calls[1]['clientToken']
        observe_stop(s.target_database,values[0]['taskArn'])
        assert json.loads(finished(s.api,execution)['output'])['TaskArn']==values[0]['taskArn']
    assert len(admitted(s.target_database))==1
    assert records(s.target_database,'SELECT count(*) FROM ecs_requests')==[(1,)]


def test_metric_destination_survives_adding_cloudwatch_to_source(workflow,services):
    s=workflow
    _,endpoint,_=services('cloudwatch')
    cw=service(endpoint,'cloudwatch')
    arn=machine(s.api,{'Pause':{'Type':'Wait','Seconds':60,'End':True}})['stateMachineArn']
    execution=start(s.api,arn)
    dimensions=[{'Name':'StateMachineArn','Value':arn}]
    until(lambda:statistics(cw,'AWS/States','ExecutionsStarted',dimensions)['Sum']==1)
    s.restart(os.environ['AWS_MOCK_BINARY'])
    s.api.stop_execution(executionArn=execution)
    until(lambda:statistics(cw,'AWS/States','ExecutionsAborted',dimensions)['Sum']==1)
    assert statistics(cw,'AWS/States','ExecutionsStarted',dimensions)=={'Sum':1,'SampleCount':2}
    assert statistics(service(s.endpoint,'cloudwatch'),'AWS/States','ExecutionsAborted',dimensions)['Sum']==0


def test_history_limit_after_admission_fails_and_stops_the_task(workflow,services):
    import time
    s=workflow
    arn=machine(s.api,{'Cleanup':task()})['stateMachineArn']
    with cw_delay(s,services,'RunTask',service='ecs',first_only=True) as (entered,release,_):
        execution=start(s.api,arn)
        assert entered.wait(10)
        value=admitted(s.target_database)[0]
        execute(s.database,'INSERT INTO stepfunctions_history(execution,id,document) VALUES(?,24999,?)',(execution,json.dumps({'id':24999,'type':'TaskStarted','timestamp':time.time(),'previousEventId':24998})))
        release.set()
        assert finished(s.api,execution,'FAILED')['error']=='States.HistoryLimitExceeded'
        until(lambda:s.ecs.describe_tasks(cluster='jobs',tasks=[value['taskArn']])['tasks'][0]['desiredStatus']=='STOPPED')
    assert len(admitted(s.target_database))==1


@pytest.mark.parametrize('code', ['ClusterNotFoundException', 'ServerException'])
def test_cancel_retries_transient_stop_errors_only(workflow, services, monkeypatch, code):
    import requests
    s = workflow
    original = requests.post

    def response(url, **kwargs):
        if url == s.destination and kwargs['headers']['x-amz-target'].endswith('.StopTask'):
            monkeypatch.setattr(requests, 'post', original)
            reply = requests.Response()
            reply.status_code = 500 if code == 'ServerException' else 400
            reply._content = json.dumps({'__type': code, 'message': 'StopTask failed'}).encode()
            return reply
        return original(url, **kwargs)

    monkeypatch.setattr(requests, 'post', response)
    arn = machine(s.api, {'Cleanup': task()})['stateMachineArn']
    with cw_delay(s, services, 'StopTask', service='ecs', first_only=True) as (_, release, calls):
        release.set()
        execution = start(s.api, arn)
        wait_for_history(s.api, execution, 'TaskSubmitted')
        task_arn = admitted(s.target_database)[0]['taskArn']
        s.api.stop_execution(executionArn=execution)
        finished(s.api, execution, 'ABORTED')
        until(lambda: not records(s.database, 'SELECT id FROM stepfunctions_ecs'))
        assert [call['task'] for call in calls] == [task_arn] * (2 if code == 'ServerException' else 1)
