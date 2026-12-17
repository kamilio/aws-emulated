"""Durable ECS integration; deterministic task observations complement the native test."""
import datetime as dt
import json
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError

from test_ecs import definition
from test_scheduler import config, execute, execution_role, records, wait
from test_sns import client as service, queue, messages
from test_stepfunctions import client, machine, start, finished, history, wait_for_history


@pytest.fixture
def stack(emulator, monkeypatch):
    monkeypatch.setenv('DOCKER_HOST', 'unix:///unavailable/workflow-ecs.sock')
    process, endpoint, database = emulator()
    ecs = service(endpoint, 'ecs')
    ecs.create_cluster(clusterName='jobs')
    definition(ecs, networkMode='bridge')
    return process, endpoint, database, client(endpoint), ecs


def task(resource='ecs:runTask.sync', **changes):
    return dict(Type='Task', Resource='arn:aws:states:::'+resource,
        Parameters={'Cluster':'jobs', 'TaskDefinition':'app'}, End=True, **changes)


def admitted(database):
    return [json.loads(row[0]) for row in records(database, 'SELECT document FROM ecs_tasks ORDER BY rowid')]


def observe_stop(database, arn, exit_code=0, stop_code='EssentialContainerExited'):
    # Inject the same durable observation the runtime records on container exit.
    with sqlite3.connect(database) as db:
        document = json.loads(db.execute('SELECT document FROM ecs_tasks WHERE arn=?', (arn,)).fetchone()[0])
        document.update(lastStatus='STOPPED', desiredStatus='STOPPED', stopCode=stop_code, stoppedAt=time.time())
        for container in document['containers']:
            container.update(lastStatus='STOPPED', exitCode=exit_code)
        db.execute('UPDATE ecs_tasks SET document=? WHERE arn=?', (json.dumps(document), arn))


@pytest.mark.parametrize('resource', ['ecs:runTask', 'aws-sdk:ecs:runTask'])
def test_request_response_and_sdk_operations(stack, resource):
    _, _, database, api, ecs = stack
    run = task(resource)
    run['Parameters']['Overrides'] = {'ContainerOverrides':[{'Name':'web','Environment':[{'Name':'KeepCase','Value':'MixedVALUE'}]}]}
    arn = machine(api, {'Launch':run})['stateMachineArn']
    output = json.loads(finished(api, start(api, arn))['output'])
    assert output['Failures'] == []
    value = output['Tasks'][0]
    assert value['Overrides']['ContainerOverrides'][0]['Environment'] == [{'Name':'KeepCase','Value':'MixedVALUE'}]
    state = task('aws-sdk:ecs:describeTasks')
    state['Parameters'] = {'Cluster':'jobs','Tasks':[value['TaskArn']]}
    describe = machine(api, {'Describe':state}, name='describe')['stateMachineArn']
    assert json.loads(finished(api,start(api,describe))['output'])['Tasks'][0]['TaskArn'] == value['TaskArn']
    state = task('aws-sdk:ecs:stopTask')
    state['Parameters'] = {'Cluster':'jobs','Task':value['TaskArn'],'Reason':'finished test'}
    stop = machine(api, {'Stop':state}, name='stop')['stateMachineArn']
    assert json.loads(finished(api,start(api,stop))['output'])['Task']['DesiredStatus'] == 'STOPPED'
    assert len(admitted(database)) == 1


def test_sync_completion_and_restart_reuses_admitted_task(stack, emulator):
    process, _, database, api, _ = stack
    arn = machine(api, {'Cleanup':task()})['stateMachineArn']
    execution = start(api, arn)
    wait_for_history(api, execution, 'TaskSubmitted')
    before = admitted(database)
    assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
    process.kill(); process.wait(timeout=10); emulator()
    observe_stop(database, before[0]['taskArn'])
    output = json.loads(finished(api,execution)['output'])
    assert output['TaskArn'] == before[0]['taskArn'] and output['LastStatus'] == 'STOPPED'
    assert output['Containers'][0]['ExitCode'] == 0
    assert len(admitted(database)) == 1
    assert len([v for v in history(api,execution) if v['type']=='TaskSubmitted']) == 1
    wait(lambda:not records(database,'SELECT id FROM stepfunctions_ecs'))


def test_failure_retry_is_durable_and_uses_a_new_attempt_token(stack, emulator):
    process, _, database, api, _ = stack
    state = task(Retry=[{'ErrorEquals':['States.TaskFailed'],'IntervalSeconds':2,'MaxAttempts':1,'BackoffRate':2}])
    arn = machine(api, {'Cleanup':state})['stateMachineArn']
    execution = start(api,arn)
    first = wait(lambda:admitted(database))[0]
    observe_stop(database,first['taskArn'],exit_code=17)
    wait_for_history(api,execution,'TaskFailed')
    process.kill();process.wait(timeout=10);emulator()
    wait(lambda:len(admitted(database))==2)
    second = admitted(database)[1]
    assert second['taskArn'] != first['taskArn']
    observe_stop(database,second['taskArn'])
    assert json.loads(finished(api,execution)['output'])['TaskArn'] == second['taskArn']
    assert records(database,'SELECT count(*) FROM ecs_requests') == [(2,)]


@pytest.mark.parametrize('reason', ['task-timeout','workflow-timeout','stop','parallel-failure'])
def test_cancellation_stops_only_owned_tasks_and_survives_restart(stack, emulator, reason):
    process, _, database, api, ecs = stack
    unrelated = ecs.run_task(cluster='jobs',taskDefinition='app')['tasks'][0]['taskArn']
    state = task(**({'TimeoutSeconds':1} if reason=='task-timeout' else {}))
    states = {'Cleanup':state}
    if reason == 'parallel-failure':
        states = {'Both':{'Type':'Parallel','Branches':[
            {'StartAt':'Cleanup','States':states},
            {'StartAt':'Wait','States':{'Wait':{'Type':'Wait','Seconds':1,'Next':'Fail'},'Fail':{'Type':'Fail','Error':'SiblingFailed'}}}
        ],'End':True}}
    arn = machine(api,states)['stateMachineArn']
    if reason == 'workflow-timeout':
        api.update_state_machine(stateMachineArn=arn,definition=json.dumps({'StartAt':'Cleanup','States':states,'TimeoutSeconds':1}))
    execution = start(api,arn)
    wait_for_history(api,execution,'TaskSubmitted')
    owned = next(v['taskArn'] for v in admitted(database) if v['taskArn'] != unrelated)
    process.kill();process.wait(timeout=10);emulator()
    if reason == 'stop': api.stop_execution(executionArn=execution,error='Cancelled')
    expected = {'stop':'ABORTED','workflow-timeout':'TIMED_OUT'}.get(reason,'FAILED')
    finished(api,execution,expected)
    wait(lambda:ecs.describe_tasks(cluster='jobs',tasks=[owned])['tasks'][0]['desiredStatus']=='STOPPED')
    assert ecs.describe_tasks(cluster='jobs',tasks=[unrelated])['tasks'][0]['desiredStatus']=='RUNNING'
    wait(lambda:not records(database,'SELECT id FROM stepfunctions_ecs'))


def test_checkpoint_failure_does_not_launch_uncommitted_work(stack):
    _, _, database, api, _ = stack
    execute(database,"CREATE TRIGGER fail_stage BEFORE INSERT ON stepfunctions_ecs BEGIN SELECT RAISE(FAIL,'staging failed'); END")
    arn = machine(api, {'Cleanup':task()})['stateMachineArn']
    execution = start(api,arn)
    wait(lambda:'staging failed' in (database.parent/'server.log').read_text())
    assert not admitted(database)
    execute(database,'DROP TRIGGER fail_stage')
    value = wait(lambda:admitted(database))[0]
    execute(database,"CREATE TRIGGER fail_finish BEFORE UPDATE OF outcome ON stepfunctions_tasks BEGIN SELECT RAISE(FAIL,'outcome checkpoint failed'); END")
    observe_stop(database,value['taskArn'])
    wait(lambda:records(database,"SELECT last_error FROM stepfunctions_ecs WHERE attempts>0"))
    assert api.describe_execution(executionArn=execution)['status']=='RUNNING'
    execute(database,'DROP TRIGGER fail_finish')
    finished(api,execution)
    assert len(admitted(database))==1


def test_map_bounds_concurrency_and_catches_failed_cleanup(stack):
    _, _, database, api, _ = stack
    state = task(ResultPath='$.task',Catch=[{'ErrorEquals':['States.TaskFailed'],'ResultPath':'$.failure','Next':'Caught'}])
    state['Parameters']['StartedBy.$']='$.item'
    state.pop('End'); state['Next']='Caught'
    arn = machine(api, {'Batch':{'Type':'Map','MaxConcurrency':2,'Iterator':{'StartAt':'Cleanup','States':{'Cleanup':state,'Caught':{'Type':'Pass','End':True}}},'End':True}})['stateMachineArn']
    execution = start(api,arn,[{'item':name} for name in ['first','second','third']])
    wait(lambda:len(admitted(database))==2)
    time.sleep(.3)
    assert len(admitted(database))==2
    initial={value['startedBy']:value for value in admitted(database)}
    assert set(initial)=={'first','second'}
    observe_stop(database,initial['first']['taskArn'],exit_code=1)
    wait(lambda:len(admitted(database))==3)
    assert {value['startedBy'] for value in admitted(database)}=={'first','second','third'}
    for value in admitted(database):
        if value['startedBy']!='first':observe_stop(database,value['taskArn'])
    output=json.loads(finished(api,execution)['output'])
    assert [value['item'] for value in output]==['first','second','third']
    assert output[0]['failure']['Error']=='States.TaskFailed'
    assert json.loads(output[0]['failure']['Cause'])['TaskArn']==initial['first']['taskArn']
    assert all(value['task']['LastStatus']=='STOPPED' and value['task']['StartedBy']==value['item'] for value in output[1:])


def statistics(cw, namespace, name, dimensions):
    result=cw.get_metric_statistics(Namespace=namespace,MetricName=name,Dimensions=dimensions,
        StartTime=dt.datetime.now(dt.timezone.utc)-dt.timedelta(minutes=5),EndTime=dt.datetime.now(dt.timezone.utc)+dt.timedelta(minutes=1),
        Period=60,Statistics=['Sum','SampleCount'])['Datapoints']
    return {key:sum(v[key] for v in result) for key in ['Sum','SampleCount']}


def test_scheduled_execution_metrics_failure_deadline_and_missing_completion_alarms(stack):
    _, endpoint, database, api, _ = stack
    scheduler,cw,sns,sqs=[service(endpoint,s) for s in ['scheduler','cloudwatch','sns','sqs']]
    execution_role(endpoint)
    arn=machine(api,{'Cleanup':task(TimeoutSeconds=1)})['stateMachineArn']
    request=config('cleanup',target=arn)
    scheduler.create_schedule(**request)
    execution=wait(lambda:api.list_executions(stateMachineArn=arn)['executions'])[0]['executionArn']
    result=finished(api,execution,'FAILED')
    assert result['error']=='States.Timeout'
    wait(lambda:not records(database,'SELECT id FROM service_metric_pending'))
    dimensions=[{'Name':'StateMachineArn','Value':arn}]
    assert statistics(cw,'AWS/States','ExecutionsStarted',dimensions)=={'Sum':1,'SampleCount':2}
    assert statistics(cw,'AWS/States','ExecutionsFailed',dimensions)['Sum']==1
    assert statistics(cw,'AWS/States','ExecutionTime',dimensions)['Sum']>=1000
    assert statistics(cw,'AWS/Scheduler','InvocationAttemptCount',[{'Name':'ScheduleGroup','Value':'default'}])['Sum']==1
    assert statistics(cw,'AWS/Scheduler','InvocationAttemptCount',[])['Sum']==1
    topic=sns.create_topic(Name='cleanup-alarms')['TopicArn']
    url,queue_arn=queue(sqs,'cleanup-alarms')
    sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=queue_arn)
    cw.put_metric_alarm(AlarmName='failed',Namespace='AWS/States',MetricName='ExecutionsFailed',Dimensions=dimensions,
        Statistic='Sum',Period=60,EvaluationPeriods=1,Threshold=0,ComparisonOperator='GreaterThanThreshold',AlarmActions=[topic])
    cw.put_metric_alarm(AlarmName='overdue',Namespace='Cleanup',MetricName='Completed',
        Statistic='Sum',Period=60,EvaluationPeriods=1,Threshold=1,ComparisonOperator='LessThanThreshold',TreatMissingData='breaching',AlarmActions=[topic])
    wait(lambda:all(v['StateValue']=='ALARM' for v in cw.describe_alarms()['MetricAlarms']),timeout=75)
    received=[]
    deadline=time.monotonic()+10
    while len(received)<2 and time.monotonic()<deadline:
        received.extend(messages(sqs,url,wait=1))
    assert {json.loads(json.loads(v['Body'])['Message'])['AlarmName'] for v in received}=={'failed','overdue'}
    missing=config('missing',target=arn.rsplit(':',1)[0]+':absent')
    missing['Target'].update(RetryPolicy={'MaximumRetryAttempts':0},DeadLetterConfig={'Arn':queue_arn})
    scheduler.create_schedule(**missing)
    wait(lambda:not records(database,'SELECT id FROM scheduler_deliveries'))
    wait(lambda:statistics(cw,'AWS/Scheduler','InvocationDroppedCount',[])['Sum']==1)
    assert statistics(cw,'AWS/Scheduler','TargetErrorCount',[])['Sum']==1
    wait(lambda:statistics(cw,'AWS/Scheduler','InvocationsSentToDeadLetterCount',[])['Sum']==1)


def test_express_rejects_sync_and_sdk_does_not_accept_optimized_suffix(stack):
    _, _, _, api, _ = stack
    with pytest.raises(ClientError): machine(api,{'Cleanup':task()},type='EXPRESS')
    with pytest.raises(ClientError): machine(api,{'Cleanup':task('aws-sdk:ecs:runTask.sync')})
    with pytest.raises(ClientError): machine(api,{'Cleanup':task('ecs:stopTask')})


@pytest.mark.parametrize('stop_code',['TaskFailedToStart','UserInitiated'])
def test_unsuccessful_stop_is_not_reported_as_completion(stack,stop_code):
    _,_,database,api,_=stack
    arn=machine(api,{'Cleanup':task()})['stateMachineArn']
    execution=start(api,arn)
    value=wait(lambda:admitted(database))[0]
    observe_stop(database,value['taskArn'],stop_code=stop_code)
    assert finished(api,execution,'FAILED')['error']=='States.TaskFailed'


def test_terminal_execution_metrics_and_restart_do_not_double_count(stack,emulator):
    process,endpoint,database,api,_=stack
    cw=service(endpoint,'cloudwatch')
    arn=machine(api,{'Wait':{'Type':'Wait','Seconds':60,'End':True}})['stateMachineArn']
    execution=start(api,arn)
    api.stop_execution(executionArn=execution)
    finished(api,execution,'ABORTED')
    api.update_state_machine(stateMachineArn=arn,definition=json.dumps({'StartAt':'Wait','TimeoutSeconds':1,'States':{'Wait':{'Type':'Wait','Seconds':60,'End':True}}}))
    finished(api,start(api,arn),'TIMED_OUT')
    wait(lambda:not records(database,'SELECT id FROM service_metric_pending'))
    process.kill();process.wait(timeout=10);emulator()
    dimensions=[{'Name':'StateMachineArn','Value':arn}]
    assert statistics(cw,'AWS/States','ExecutionsStarted',dimensions)=={'Sum':2,'SampleCount':4}
    assert statistics(cw,'AWS/States','ExecutionsTimedOut',dimensions)['Sum']==1
    assert statistics(cw,'AWS/States','ExecutionsAborted',dimensions)['Sum']==1


def test_completed_task_survives_task_definition_deletion(stack):
    _,_,database,api,ecs=stack
    arn=machine(api,{'Cleanup':task()})['stateMachineArn']
    execution=start(api,arn)
    value=wait(lambda:admitted(database))[0]
    # Hold observation until the original definition becomes unavailable.
    execute(database,'UPDATE stepfunctions_ecs SET available=?',(time.time()+60,))
    ecs.deregister_task_definition(taskDefinition='app:1')
    ecs.delete_task_definitions(taskDefinitions=['app:1'])
    observe_stop(database,value['taskArn'])
    def gone():
        try:ecs.describe_task_definition(taskDefinition='app:1')
        except ClientError:return True
    wait(gone)
    execute(database,'UPDATE stepfunctions_ecs SET available=0')
    assert json.loads(finished(api,execution)['output'])['TaskArn']==value['taskArn']


def test_history_limit_before_dispatch_fails_without_launch(stack):
    _,_,database,api,_=stack
    execute(database,"CREATE TRIGGER hold_ecs AFTER INSERT ON stepfunctions_ecs BEGIN UPDATE stepfunctions_ecs SET available=9999999999 WHERE id=NEW.id; END")
    arn=machine(api,{'Cleanup':task()})['stateMachineArn']
    execution=start(api,arn)
    wait(lambda:records(database,'SELECT id FROM stepfunctions_ecs'))
    execute(database,'INSERT INTO stepfunctions_history(execution,id,document) VALUES(?,24999,?)',(execution,json.dumps({'id':24999,'type':'TaskScheduled','timestamp':time.time(),'previousEventId':24998})))
    execute(database,'UPDATE stepfunctions_ecs SET available=0')
    assert finished(api,execution,'FAILED')['error']=='States.HistoryLimitExceeded'
    assert not admitted(database)


def test_qualified_execution_metrics_keep_original_routing(emulator):
    _, endpoint, _ = emulator()
    api, cw = client(endpoint), service(endpoint, 'cloudwatch')
    created = machine(api, {'Pause': {'Type': 'Wait', 'Seconds': 1, 'End': True}}, publish=True)
    arn, first = created['stateMachineArn'], created['stateMachineVersionArn']
    alias = api.create_state_machine_alias(name='live', routingConfiguration=[
        {'stateMachineVersionArn': first, 'weight': 100}])['stateMachineAliasArn']
    running = start(api, alias)
    failure = {'StartAt': 'Fail', 'States': {'Fail': {'Type': 'Fail'}}}
    second = api.update_state_machine(stateMachineArn=arn, definition=json.dumps(failure),
                                      publish=True)['stateMachineVersionArn']
    api.update_state_machine_alias(stateMachineAliasArn=alias, routingConfiguration=[
        {'stateMachineVersionArn': second, 'weight': 100}])
    finished(api, running)
    for target in (alias, second, arn):
        finished(api, start(api, target), 'FAILED')

    def metric(name, **extra):
        dimensions = [{'Name': 'StateMachineArn', 'Value': arn}]
        dimensions.extend({'Name': k, 'Value': v} for k, v in extra.items())
        return statistics(cw, 'AWS/States', name, dimensions)

    wait(lambda: metric('ExecutionsFailed')['Sum'] == 3)
    for dimensions, successes, failures in [
        ({}, 1, 3), ({'Alias': 'live'}, 1, 1), ({'Version': '1'}, 1, 0), ({'Version': '2'}, 0, 2)
    ]:
        count = successes + failures
        assert metric('ExecutionsStarted', **dimensions) == {'Sum': count, 'SampleCount': 2 * count}
        assert metric('ExecutionsSucceeded', **dimensions)['Sum'] == successes
        assert metric('ExecutionsFailed', **dimensions)['Sum'] == failures
        assert metric('ExecutionTime', **dimensions)['SampleCount'] == count
    assert metric('ExecutionsStarted', Alias='live', Version='1')['SampleCount'] == 0


def test_qualified_abort_and_timeout_metrics_drive_alias_alarm(emulator):
    _, endpoint, _ = emulator()
    api, cw = client(endpoint), service(endpoint, 'cloudwatch')
    arn = machine(api)['stateMachineArn']
    definition = {'TimeoutSeconds': 2, 'StartAt': 'Pause',
                  'States': {'Pause': {'Type': 'Wait', 'Seconds': 60, 'End': True}}}
    version = api.update_state_machine(stateMachineArn=arn, definition=json.dumps(definition),
                                       publish=True)['stateMachineVersionArn']
    alias = api.create_state_machine_alias(name='cleanup', routingConfiguration=[
        {'stateMachineVersionArn': version, 'weight': 100}])['stateMachineAliasArn']
    base = [{'Name': 'StateMachineArn', 'Value': arn}]
    by_alias = base + [{'Name': 'Alias', 'Value': 'cleanup'}]
    by_version = base + [{'Name': 'Version', 'Value': version.rsplit(':', 1)[1]}]
    cw.put_metric_alarm(AlarmName='cleanup-timeout', Namespace='AWS/States',
                        MetricName='ExecutionsTimedOut', Dimensions=by_alias,
                        Statistic='Sum', Period=60, EvaluationPeriods=1,
                        Threshold=0, ComparisonOperator='GreaterThanThreshold')
    api.stop_execution(executionArn=start(api, alias))
    finished(api, start(api, alias), 'TIMED_OUT')
    wait(lambda: statistics(cw, 'AWS/States', 'ExecutionsTimedOut', by_alias)['Sum'] == 1)
    for dimensions in (base, by_alias, by_version):
        for name in ('ExecutionsAborted', 'ExecutionsTimedOut'):
            assert statistics(cw, 'AWS/States', name, dimensions) == {'Sum': 1, 'SampleCount': 1}
    wait(lambda: cw.describe_alarms(AlarmNames=['cleanup-timeout'])['MetricAlarms'][0]['StateValue'] == 'ALARM',
         timeout=75)
