"""Real ECS workloads use an independent STS issuer without storing its secrets."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
import sqlite3
import time
from types import SimpleNamespace

import pytest
import requests
from botocore.exceptions import ClientError

from test_autoscaling_discovered_tracking import cw_delay
from test_discovered_logs import services, until, events
from test_ecs import client, definition
from test_ecs_credentials import api, role, stored, endpoint_credentials, sdk, released_bridge
from test_ecs_runtime import docker, wait, IMAGE
from test_ecs_services import settled
from test_firehose_discovered_s3 import rows
from test_scheduler import config as schedule
from test_service_discovery import publish

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1' or not os.environ.get('AWS_MOCK_TEST_ECS_HOST'), reason='Requires the local ECS Docker runtime and its reachable host address')


@pytest.fixture
def independent(services, emulator, tmp_path):
    peers = {name:services(name) for name in ['iam','sts','sqs','logs']}
    binary = os.environ.get('AWS_MOCK_ECS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_ECS_BINARY to an ECS-only executable')
    process, endpoint, database = emulator(executable=binary)
    process.kill();process.wait(timeout=15)
    advertised = endpoint.replace('127.0.0.1',os.environ['AWS_MOCK_TEST_ECS_HOST'])
    process, _, _ = emulator('--endpoint',advertised,'--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
    assert set(requests.get(endpoint+'/health',timeout=5).json()['services']) == {'ecs'}
    services.endpoints['ecs'] = endpoint;publish(tmp_path,services.endpoints)
    iam = api(peers['iam'][1],'iam')
    s = SimpleNamespace(process=process,endpoint=endpoint,database=database,root=tmp_path,
        owner=hashlib.sha256(str(database.resolve()).encode()).hexdigest(),peers=peers,api=client(endpoint),
        iam=iam,role=role(iam),sts=api(peers['sts'][1],'sts'),sqs=api(peers['sqs'][1],'sqs'),logs=api(peers['logs'][1],'logs'))
    def restart(executable=None,discovery=True):
        if s.process.poll() is None:s.process.kill();s.process.wait(timeout=15)
        args=['--endpoint',advertised]
        if discovery:args+=['--service-endpoints',str(tmp_path/'endpoints.json')]
        s.process,_,_=emulator(*args,executable=executable or binary)
    s.restart=restart
    s.api.create_cluster(clusterName='app')
    try:yield s
    finally:
        emulator.stop()
        for kind,listing,remove in [('container',['ps','-aq'],['rm','-fv']),('network',['network','ls','-q'],['network','rm']),('volume',['volume','ls','-q'],['volume','rm'])]:
            ids=docker(*listing,'--filter','label=aws-emulated.ecs.owner='+s.owner).split()
            if ids:docker(*remove,*ids)


def app(s,mode='bridge',family='app',**changes):
    container={'name':'app','image':IMAGE,'memory':64,'stopTimeout':2,'entryPoint':['python3','-u','-c'],
        'command':['import time;print("independent-role-start",flush=True);time.sleep(600)']}
    container.update(changes)
    return definition(s.api,family=family,networkMode=mode,taskRoleArn=s.role,containerDefinitions=[container])


def run(s,**changes):
    return s.api.run_task(**dict(dict(cluster='app',taskDefinition='app'),**changes))['tasks']


def stopped(s,arn):
    s.api.stop_task(cluster='app',task=arn)
    wait(s.api,arn,'STOPPED')


def released(s,arns):
    def done():
        entries=rows(s.database,"SELECT arn,json_extract(internal,'$.credentials.released') FROM ecs_tasks")
        return all((arn,1) in entries for arn in arns)
    until(done,timeout=30)


def test_real_sdk_default_endpoints_refresh_restart_and_revocation(independent,services):
    s=independent
    s.iam.put_role_policy(RoleName='task-app',PolicyName='queue-test',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':['sqs:GetQueueUrl','sqs:SendMessage'],'Resource':'arn:aws:sqs:us-east-1:000000000000:role-traffic'}]}))
    queue=s.sqs.create_queue(QueueName='role-traffic')['QueueUrl']
    tasks=[]
    for mode in ['bridge','host']:
        revision=app(s,mode,family=mode)
        arn=run(s,taskDefinition=revision['taskDefinitionArn'],clientToken=mode)[0]['taskArn']
        native=wait(s.api,arn,'RUNNING')['containers'][0]['runtimeId']
        tasks.append((arn,native,stored(s.database,arn)))
        identity=sdk(native)
        assert identity['Arn']=='arn:aws:sts::000000000000:assumed-role/task-app/'+arn.rsplit('/',1)[1]
        command="import boto3;s=boto3.client('sqs');q=s.get_queue_url(QueueName='role-traffic')['QueueUrl'];s.send_message(QueueUrl=q,MessageBody='from-independent-task');print(boto3.Session().get_credentials().method)"
        assert docker('exec',native,'python3','-c',command).strip()=='container-role'
        assert s.sqs.receive_message(QueueUrl=queue)['Messages'][0]['Body']=='from-independent-task'
        env=json.loads(docker('inspect',native))[0]['Config']['Env']
        assert not any(v.startswith('AWS_ACCESS_KEY_ID=') for v in env)
        assert any(v.startswith('AWS_ENDPOINT_URL_STS=http://'+os.environ['AWS_MOCK_TEST_ECS_HOST']+':') for v in env)
        assert requests.get(s.endpoint+'/__aws-emulated/ecs/credentials/'+tasks[-1][2]['id'],timeout=5).status_code==403
    arn,native,saved=tasks[0]
    first=endpoint_credentials(s.endpoint,saved).json()
    assert first['AccessKeyId'].startswith('ASIA')
    with sqlite3.connect(s.peers['sts'][2]) as db:
        db.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?",[int(time.time())+200,first['AccessKeyId']])
    second=endpoint_credentials(s.endpoint,saved).json();assert second['AccessKeyId']!=first['AccessKeyId']
    assert api(s.peers['sts'][1],'sts',credentials=first).get_caller_identity()['Arn'].endswith('/'+arn.rsplit('/',1)[1])
    s.restart()
    for peer in ['iam','sts']:
        s.peers[peer][0].kill();s.peers[peer][0].wait(timeout=10);services(peer)
    assert endpoint_credentials(s.endpoint,saved).json()==second
    for arn,native,saved in tasks:
        assert wait(s.api,arn,'RUNNING')['containers'][0]['runtimeId']==native
        assert sdk(native)['Arn'].endswith('/'+arn.rsplit('/',1)[1])
        assert saved['source']=='sts' and 'key' not in saved
    assert not rows(s.database,"SELECT name FROM sqlite_master WHERE name IN ('local_credentials','iam_resources','sts_ecs_credentials')")
    for path in [s.database,s.database.with_name(s.database.name+'-wal'),s.database.with_name('server.log')]:
        if path.exists():
            for value in [first,second]:
                for field in ['SecretAccessKey','Token']:assert value[field].encode() not in path.read_bytes()
    for arn,_,_ in tasks:stopped(s,arn)
    released(s,[v[0] for v in tasks]);released_bridge(s.database,s.owner)
    for value in [first,second]:
        with pytest.raises(ClientError,match='InvalidClientTokenId'):api(s.peers['sts'][1],'sts',credentials=value).get_caller_identity()
    assert any('independent-role-start' in e['message'] for e in events(s.logs,'/aws/ecs/bridge'))


def test_invalid_roles_and_failed_batch_commit_do_not_leak_sessions(independent):
    s=independent;good=s.role
    for selected in [good.replace('task-app','missing'),good.replace('000000000000','111111111111')]:
        s.role=selected;app(s)
        with pytest.raises(ClientError):run(s)
    s.role=good
    s.iam.update_assume_role_policy(RoleName='task-app',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[]}))
    app(s)
    with pytest.raises(ClientError,match='AccessDenied'):run(s)
    assert not rows(s.database,'SELECT arn FROM ecs_tasks')
    assert not rows(s.peers['sts'][2],'SELECT id FROM local_credentials')
    s.iam.delete_role(RoleName='task-app');s.role=role(s.iam);app(s)
    with sqlite3.connect(s.database) as db:
        db.execute("CREATE TRIGGER fail_second BEFORE INSERT ON ecs_tasks WHEN (SELECT count(*) FROM ecs_tasks)>0 BEGIN SELECT RAISE(FAIL,'task admission failed'); END")
    with pytest.raises(ClientError,match='InternalError'):run(s,count=2,clientToken='atomic')
    assert not rows(s.database,'SELECT arn FROM ecs_tasks')
    assert not rows(s.database,'SELECT token FROM ecs_requests')
    assert not rows(s.peers['sts'][2],'SELECT id FROM local_credentials')
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_second')
    admitted=run(s,count=2,clientToken='atomic')
    for task in admitted:wait(s.api,task['taskArn'],'RUNNING');stopped(s,task['taskArn'])
    released(s,[v['taskArn'] for v in admitted])


def test_admission_pins_revision_and_replay_does_not_need_issuer(independent,services):
    s=independent;original=app(s)
    with cw_delay(s,services,'ValidateEcsTaskRole',service='sts',first_only=True) as (entered,resume,_):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(run,s,clientToken='same')
            assert entered.wait(10)
            newer=app(s,command=['import time;time.sleep(601)'])
            assert newer['revision']!=original['revision']
            resume.set();arn=pending.result(timeout=10)[0]['taskArn']
    assert wait(s.api,arn,'RUNNING')['taskDefinitionArn']==original['taskDefinitionArn']
    s.peers['sts'][0].kill();s.peers['sts'][0].wait(timeout=10)
    s.api.deregister_task_definition(taskDefinition=original['taskDefinitionArn'])
    assert run(s,clientToken='same')[0]['taskArn']==arn
    with pytest.raises(ClientError,match='ConflictException'):run(s,clientToken='same',count=2)
    services('sts');stopped(s,arn);released(s,[arn])


def test_cancel_during_first_issuance_never_starts_application(independent,services):
    s=independent;app(s)
    with cw_delay(s,services,'GetEcsTaskCredentials',service='sts',first_only=True) as (entered,resume,_):
        arn=run(s)[0]['taskArn'];assert entered.wait(15)
        began=time.monotonic()
        s.api.stop_task(cluster='app',task=arn,reason='cancel pending credentials')
        s.api.tag_resource(resourceArn=arn,tags=[{'key':'concurrent','value':'kept'}])
        assert time.monotonic()-began<2
        resume.set();task=wait(s.api,arn,'STOPPED')
    assert 'startedAt' not in task
    assert task['stoppedReason']=='cancel pending credentials'
    assert s.api.list_tags_for_resource(resourceArn=arn)['tags']==[{'key':'concurrent','value':'kept'}]
    released(s,[arn]);released_bridge(s.database,s.owner)
    assert rows(s.peers['sts'][2],"SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.Status')='Active'")==[(0,)]


def test_credential_response_cannot_escape_after_task_stops(independent,services):
    s=independent;app(s);arn=run(s)[0]['taskArn'];wait(s.api,arn,'RUNNING');saved=stored(s.database,arn)
    original=endpoint_credentials(s.endpoint,saved).json()
    with sqlite3.connect(s.peers['sts'][2]) as db:
        db.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?)",[int(time.time())+200])
    with cw_delay(s,services,'GetEcsTaskCredentials',service='sts',first_only=True) as (entered,resume,_):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(endpoint_credentials,s.endpoint,saved)
            assert entered.wait(10)
            stopped(s,arn);released(s,[arn]);resume.set()
            assert pending.result(timeout=10).status_code==403
    assert rows(s.peers['sts'][2],"SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.Status')='Active'")==[(0,)]
    with pytest.raises(ClientError):api(s.peers['sts'][1],'sts',credentials=original).get_caller_identity()


def test_outage_revoke_survives_cleanup_restart_and_missing_discovery(independent,services):
    s=independent;app(s);arn=run(s)[0]['taskArn'];wait(s.api,arn,'RUNNING');saved=stored(s.database,arn)
    credentials=endpoint_credentials(s.endpoint,saved).json()
    s.peers['sts'][0].kill();s.peers['sts'][0].wait(timeout=10)
    stopped(s,arn);released_bridge(s.database,s.owner)
    assert not stored(s.database,arn).get('released')
    s.restart(discovery=False);services('sts');time.sleep(.5)
    assert not stored(s.database,arn).get('released')
    assert endpoint_credentials(s.endpoint,saved).status_code==403
    s.restart();released(s,[arn])
    with pytest.raises(ClientError,match='InvalidClientTokenId'):api(s.peers['sts'][1],'sts',credentials=credentials).get_caller_identity()


def test_service_scheduler_uses_remote_roles_and_revokes_scaled_tasks(independent):
    s=independent;app(s)
    s.api.create_service(cluster='app',serviceName='web',taskDefinition='app',desiredCount=1)
    settled(s.api)
    first=s.api.list_tasks(cluster='app',serviceName='web')['taskArns']
    assert len(first)==1
    s.api.update_service(cluster='app',service='web',desiredCount=2);settled(s.api)
    arns=s.api.list_tasks(cluster='app',serviceName='web')['taskArns'];assert len(arns)==2
    for arn in arns:
        native=wait(s.api,arn,'RUNNING')['containers'][0]['runtimeId']
        assert sdk(native)['Arn'].endswith('/'+arn.rsplit('/',1)[1])
    s.restart();settled(s.api)
    assert set(s.api.list_tasks(cluster='app',serviceName='web')['taskArns'])==set(arns)
    s.api.update_service(cluster='app',service='web',desiredCount=0);settled(s.api)
    released(s,arns);s.api.delete_service(cluster='app',service='web');settled(s.api,inactive=True)
    assert rows(s.peers['sts'][2],"SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.Status')='Active'")==[(0,)]


def test_colocated_scheduler_keeps_remote_role_batch_admission_atomic(independent):
    s=independent
    binary=os.environ.get('AWS_MOCK_ECS_SCHEDULER_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_ECS_SCHEDULER_BINARY')
    s.restart(executable=binary);revision=app(s)
    scheduler=api(s.endpoint,'scheduler')
    config=schedule('role-jobs',target='arn:aws:ecs:us-east-1:000000000000:cluster/app')
    config['Target'].pop('Input')
    config['Target']['EcsParameters']={'TaskDefinitionArn':revision['taskDefinitionArn'],'TaskCount':2}
    with sqlite3.connect(s.database) as db:
        db.execute("CREATE TRIGGER fail_second BEFORE INSERT ON ecs_tasks WHEN (SELECT count(*) FROM ecs_tasks)>0 BEGIN SELECT RAISE(FAIL,'task admission failed'); END")
    scheduler.create_schedule(**config)
    until(lambda:rows(s.database,'SELECT attempts FROM scheduler_deliveries WHERE attempts>0'))
    assert not rows(s.database,'SELECT arn FROM ecs_tasks')
    assert not rows(s.peers['sts'][2],'SELECT id FROM local_credentials')
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_second')
    arns=until(lambda:s.api.list_tasks(cluster='app')['taskArns'])
    assert len(arns)==2
    for arn in arns:
        native=wait(s.api,arn,'RUNNING')['containers'][0]['runtimeId']
        assert sdk(native)['Arn'].endswith('/'+arn.rsplit('/',1)[1])
    assert not rows(s.database,'SELECT id FROM scheduler_deliveries')
    scheduler.delete_schedule(Name='role-jobs')
    for arn in arns:stopped(s,arn)
    released(s,arns)


def test_issuer_owner_survives_added_modules_and_discovery_removal(independent):
    s=independent;app(s)
    full=os.environ.get('AWS_MOCK_ECS_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_ECS_FULL_BINARY')
    arn=run(s,clientToken='owned')[0]['taskArn'];native=wait(s.api,arn,'RUNNING')['containers'][0]['runtimeId']
    saved=stored(s.database,arn);original=endpoint_credentials(s.endpoint,saved).json()
    s.restart(executable=full)
    local=api(s.endpoint,'iam');role(local)
    assert endpoint_credentials(s.endpoint,saved).json()==original
    assert rows(s.database,'SELECT credential_source FROM ecs_task_definitions')==[('sts',)]
    assert rows(s.database,'SELECT id FROM local_credentials')==[]
    s.restart(executable=full,discovery=False)
    assert run(s,clientToken='owned')[0]['taskArn']==arn
    with pytest.raises(ClientError,match='service discovery'):run(s)
    assert endpoint_credentials(s.endpoint,saved).json()['Code']=='ServiceDisabled'
    assert wait(s.api,arn,'RUNNING')['containers'][0]['runtimeId']==native
    s.restart(executable=full)
    assert endpoint_credentials(s.endpoint,saved).json()==original
    stopped(s,arn);released(s,[arn])
    assert rows(s.database,'SELECT id FROM local_credentials')==[]


def test_local_sts_with_independent_iam_serves_sdk_and_revokes_without_discovery(independent,services):
    s=independent
    binary=os.environ.get('AWS_MOCK_ECS_STS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_ECS_STS_BINARY')
    s.restart(executable=binary)
    services.endpoints['sts']=s.endpoint;publish(s.root,services.endpoints)
    app(s)
    assert rows(s.database,'SELECT credential_source FROM ecs_task_definitions')==[('sts-local',)]
    arn=run(s)[0]['taskArn'];native=wait(s.api,arn,'RUNNING')['containers'][0]['runtimeId']
    assert sdk(native)['Arn'].endswith('/'+arn.rsplit('/',1)[1])
    saved=stored(s.database,arn);credentials=endpoint_credentials(s.endpoint,saved).json()
    s.iam.put_role_policy(RoleName='task-app',PolicyName='queue-test',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':'sqs:GetQueueAttributes','Resource':'arn:aws:sqs:us-east-1:000000000000:local-issuer'}]}))
    queue=s.sqs.create_queue(QueueName='local-issuer')['QueueUrl']
    assert api(s.peers['sqs'][1],'sqs',credentials=credentials).get_queue_attributes(QueueUrl=queue)['ResponseMetadata']['HTTPStatusCode']==200
    assert not rows(s.database,"SELECT name FROM sqlite_master WHERE name='iam_resources'")
    assert len(rows(s.database,'SELECT id FROM local_credentials'))==1
    s.restart(executable=binary,discovery=False)
    assert endpoint_credentials(s.endpoint,saved).json()['Code']=='ServiceDisabled'
    stopped(s,arn);released(s,[arn])
    assert rows(s.database,'SELECT released FROM sts_ecs_credentials')==[(1,)]
    with pytest.raises(ClientError,match='InvalidClientTokenId'):api(s.endpoint,'sts',credentials=credentials).get_caller_identity()


def test_cancelled_role_validation_and_recreated_role_cannot_start_task(independent,services):
    s=independent;original=app(s)
    with cw_delay(s,services,'ValidateEcsTaskRole',service='sts',first_only=True) as (entered,resume,_):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(run,s)
            assert entered.wait(10)
            s.api.deregister_task_definition(taskDefinition=original['taskDefinitionArn'])
            resume.set()
            with pytest.raises(ClientError,match='ACTIVE'):pending.result(timeout=10)
    assert not rows(s.database,'SELECT arn FROM ecs_tasks')
    assert not rows(s.peers['sts'][2],'SELECT id FROM local_credentials')
    app(s)
    with cw_delay(s,services,'ValidateEcsTaskRole',service='sts',first_only=True) as (entered,resume,_):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(run,s)
            assert entered.wait(10)
            s.iam.delete_role(RoleName='task-app');role(s.iam)
            resume.set();arn=pending.result(timeout=10)[0]['taskArn']
    task=wait(s.api,arn,'STOPPED');released(s,[arn])
    assert task['stopCode']=='TaskFailedToStart' and 'startedAt' not in task
    assert not rows(s.peers['sts'][2],'SELECT id FROM local_credentials')


def test_concurrent_run_replay_and_lost_release_ack_do_not_duplicate_sessions(independent,services):
    s=independent;app(s)
    with cw_delay(s,services,'ValidateEcsTaskRole',service='sts',first_only=True) as (entered,resume,_):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(run,s,clientToken='concurrent')
            assert entered.wait(10)
            second=run(s,clientToken='concurrent')[0]['taskArn']
            resume.set();assert pending.result(timeout=10)[0]['taskArn']==second
    wait(s.api,second,'RUNNING')
    assert len(rows(s.peers['sts'][2],'SELECT id FROM local_credentials'))==1
    with cw_delay(s,services,'ReleaseEcsTaskCredentials',service='sts',first_only=True,lose=True) as (entered,resume,calls):
        stopped(s,second);assert entered.wait(10)
        assert rows(s.peers['sts'][2],'SELECT released FROM sts_ecs_credentials')==[(1,)]
        assert not stored(s.database,second).get('released')
        resume.set();released(s,[second])
        assert len(calls)>=2
    assert rows(s.peers['sts'][2],"SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.Status')='Active'")==[(0,)]


def test_legacy_local_tasks_keep_their_issuer_after_upgrade_and_module_removal(independent):
    s=independent
    legacy=os.environ.get('AWS_MOCK_ECS_LEGACY_BINARY');full=os.environ.get('AWS_MOCK_ECS_FULL_BINARY')
    if not legacy or not full:pytest.skip('Set AWS_MOCK_ECS_LEGACY_BINARY and AWS_MOCK_ECS_FULL_BINARY')
    s.restart(executable=legacy)
    role(api(s.endpoint,'iam'));app(s)
    arn=run(s)[0]['taskArn'];native=wait(s.api,arn,'RUNNING')['containers'][0]['runtimeId']
    saved=stored(s.database,arn);original=endpoint_credentials(s.endpoint,saved).json()
    assert rows(s.database,'SELECT credential_source FROM ecs_task_definitions')==[('local',)]
    assert 'source' not in saved
    s.restart(executable=full)
    assert endpoint_credentials(s.endpoint,saved).json()==original
    assert wait(s.api,arn,'RUNNING')['containers'][0]['runtimeId']==native
    assert sdk(native)['Arn'].endswith('/'+arn.rsplit('/',1)[1])
    s.restart()
    with pytest.raises(ClientError,match='local STS module'):run(s)
    stopped(s,arn);released_bridge(s.database,s.owner)
    assert rows(s.database,"SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.Status')='Active'")==[(0,)]
    assert not rows(s.peers['sts'][2],'SELECT id FROM local_credentials')


def test_missing_endpoint_publication_keeps_new_task_pending_until_restored(independent,services):
    s=independent
    definition(s.api,containerDefinitions=[{'name':'app','image':IMAGE,'memory':64,'stopTimeout':2,
        'entryPoint':['python3','-c'],'command':['import time;time.sleep(600)']}])
    (s.root/'endpoints.json').unlink()
    arn=run(s)[0]['taskArn']
    def observed():
        return s.api.describe_tasks(cluster='app',tasks=[arn])['tasks'][0]['lastStatus']=='STOPPED' or 'Local service discovery is not available' in (s.root/'server.log').read_text()
    until(observed)
    task=s.api.describe_tasks(cluster='app',tasks=[arn])['tasks'][0]
    assert task['lastStatus']=='PENDING' and 'runtimeId' not in task['containers'][0]
    s.restart()
    publish(s.root,services.endpoints)
    wait(s.api,arn,'RUNNING');stopped(s,arn)
    released_bridge(s.database,s.owner)
