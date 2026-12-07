import json
import os
import sqlite3
import subprocess
import time

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError
from test_ecs import client
from test_ecs_runtime import runtime, docker, wait
from test_ecs_network import app, configuration, ec2_client, network, released

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1' or not os.environ.get('AWS_MOCK_TEST_ECS_HOST'), reason='Set AWS_MOCK_TEST_ECS=1 and AWS_MOCK_TEST_ECS_HOST to the emulator host address reachable from Docker')


def api(endpoint, service, account='000000000000', credentials=None):
    options = dict(aws_access_key_id=account, aws_secret_access_key='test') if credentials is None else dict(aws_access_key_id=credentials['AccessKeyId'], aws_secret_access_key=credentials['SecretAccessKey'], aws_session_token=credentials['Token'])
    return boto3.client(service, endpoint_url=endpoint, region_name='us-east-1', config=Config(retries={'max_attempts':0}), **options)


def role(iam, service='ecs-tasks.amazonaws.com'):
    policy={'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'Service':service},'Action':'sts:AssumeRole','Condition':{'StringEquals':{'aws:SourceAccount':'000000000000'},'ArnLike':{'aws:SourceArn':'arn:aws:ecs:us-east-1:000000000000:task/app/*'}}}]}
    return iam.create_role(RoleName='task-app', AssumeRolePolicyDocument=json.dumps(policy))['Role']['Arn']


def start(runtime, emulator):
    process, endpoint, database, owner = runtime
    process.kill(); process.wait(timeout=15)
    advertised=endpoint.replace('127.0.0.1',os.environ['AWS_MOCK_TEST_ECS_HOST'])
    process, _, _ = emulator('--endpoint',advertised)
    return process, endpoint, database, owner


def stored(database, arn):
    with sqlite3.connect(database) as db:
        return json.loads(db.execute('SELECT internal FROM ecs_tasks WHERE arn=?',[arn]).fetchone()[0])['credentials']


def endpoint_credentials(endpoint, credential):
    return requests.get(endpoint+'/__aws-emulated/ecs/credentials/'+credential['id'], headers={'Authorization':credential['token']}, timeout=5)


def sdk(native):
    command="import boto3,json;print(json.dumps(boto3.client('sts').get_caller_identity()))"
    try:
        return json.loads(docker('exec',native,'python3','-c',command))
    except subprocess.CalledProcessError as error:
        raise AssertionError(error.output) from error


def test_real_sdk_role_discovery_sqs_refresh_restart_and_revocation(runtime, emulator):
    process, endpoint, database, owner = start(runtime,emulator)
    ecs=client(endpoint); ec2=ec2_client(endpoint); iam=api(endpoint,'iam')
    vpc,subnet,group=network(ec2); ecs.create_cluster(clusterName='app')
    role_arn=role(iam); app(ecs,taskRoleArn=role_arn)
    request=dict(cluster='app',taskDefinition='app',launchType='FARGATE',networkConfiguration=configuration(subnet,group),clientToken='role-task')
    arn=ecs.run_task(**request)['tasks'][0]['taskArn']; task=wait(ecs,arn,'RUNNING'); native=task['containers'][0]['runtimeId']
    first=sdk(native)
    assert first['Arn']=='arn:aws:sts::000000000000:assumed-role/task-app/'+arn.rsplit('/',1)[1]
    credential=stored(database,arn)
    uri=endpoint+'/__aws-emulated/ecs/credentials/'+credential['id']
    assert requests.get(uri,timeout=5).status_code==403
    assert requests.get(uri,headers={'Authorization':'wrong'},timeout=5).status_code==403
    original=endpoint_credentials(endpoint,credential).json()
    assert original['RoleArn']==role_arn and original['AccessKeyId'].startswith('ASIA')
    assert api(endpoint,'sts',credentials=original).get_caller_identity()['Arn']==first['Arn']
    iam.put_role_policy(RoleName='task-app',PolicyName='queue-test',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':['sqs:GetQueueUrl','sqs:SendMessage'],'Resource':'arn:aws:sqs:us-east-1:000000000000:task-messages'}]}))
    queue=api(endpoint,'sqs').create_queue(QueueName='task-messages')['QueueUrl']
    command="import boto3;s=boto3.client('sqs');q=s.get_queue_url(QueueName='task-messages')['QueueUrl'];s.send_message(QueueUrl=q,MessageBody='from-task-role');print('sent')"
    assert docker('exec',native,'python3','-c',command).strip()=='sent'
    assert api(endpoint,'sqs').receive_message(QueueUrl=queue)['Messages'][0]['Body']=='from-task-role'
    assert ecs.run_task(**request)['tasks'][0]['taskArn']==arn
    process.kill(); process.wait(timeout=15); process,_,_=emulator()
    assert wait(ecs,arn,'RUNNING')['containers'][0]['runtimeId']==native
    assert endpoint_credentials(endpoint,credential).json()==original
    assert sdk(native)['Arn']==first['Arn']
    assert docker('exec',native,'python3','-c',"import boto3;print(boto3.Session().get_credentials().method)").strip()=='container-role'
    proxies=[v for v in docker('ps','--format','{{.Names}}','--filter','label=aws-emulated.ecs.owner='+owner).split() if v.endswith('-credentials')]
    assert len(proxies)==1
    docker('rm','-fv',proxies[0])
    assert sdk(native)['Arn']==first['Arn']
    assert wait(ecs,arn,'RUNNING')['containers'][0]['runtimeId']==native
    with sqlite3.connect(database) as db:
        db.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?",[int(time.time())+200,original['AccessKeyId']])
    refreshed=endpoint_credentials(endpoint,credential).json()
    assert refreshed['AccessKeyId']!=original['AccessKeyId']
    assert api(endpoint,'sts',credentials=original).get_caller_identity()['Arn']==first['Arn']
    with sqlite3.connect(database) as db:
        db.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?",[int(time.time())-1,refreshed['AccessKeyId']])
    newest=endpoint_credentials(endpoint,credential).json()
    assert newest['AccessKeyId']!=refreshed['AccessKeyId']
    assert sdk(native)['Arn']==first['Arn']
    ecs.stop_task(cluster='app',task=arn)
    assert endpoint_credentials(endpoint,credential).status_code==200
    for value in [original,newest]:
        assert api(endpoint,'sts',credentials=value).get_caller_identity()['Arn']==first['Arn']
    wait(ecs,arn,'STOPPED'); released(ec2,owner,subnet)
    assert endpoint_credentials(endpoint,credential).status_code==403
    for value in [original,newest]:
        with pytest.raises(ClientError): api(endpoint,'sts',credentials=value).get_caller_identity()
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.SessionSourceArn')=? AND json_extract(document,'$.Status')!='Inactive'",[arn]).fetchone()[0]==0
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)


def test_task_role_validation_is_atomic_and_recreated_roles_cannot_get_old_task_credentials(runtime,emulator):
    _,endpoint,database,owner=start(runtime,emulator)
    ecs=client(endpoint); ec2=ec2_client(endpoint); iam=api(endpoint,'iam')
    vpc,subnet,group=network(ec2); ecs.create_cluster(clusterName='app')
    request=dict(cluster='app',taskDefinition='app',launchType='FARGATE',networkConfiguration=configuration(subnet,group))
    wrong=role(iam,service='ec2.amazonaws.com')
    for selected in [wrong,'arn:aws:iam::000000000000:role/missing','arn:aws:iam::111111111111:role/task-app']:
        app(ecs,taskRoleArn=selected)
        with pytest.raises(ClientError): ecs.run_task(**request)
        assert not ecs.list_tasks(cluster='app')['taskArns']
        assert not ec2.describe_network_interfaces()['NetworkInterfaces']
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM local_credentials').fetchone()[0]==0
    iam.delete_role(RoleName='task-app'); selected=role(iam); app(ecs,taskRoleArn=selected)
    arn=ecs.run_task(**request)['tasks'][0]['taskArn']; wait(ecs,arn,'RUNNING'); credential=stored(database,arn)
    assert endpoint_credentials(endpoint,credential).status_code==200
    iam.delete_role(RoleName='task-app')
    assert endpoint_credentials(endpoint,credential).status_code!=200
    assert role(iam)==selected
    assert endpoint_credentials(endpoint,credential).status_code==403
    ecs.stop_task(cluster='app',task=arn); wait(ecs,arn,'STOPPED'); released(ec2,owner,subnet)
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)


def test_explicit_environment_credentials_override_task_role_discovery(runtime,emulator):
    _,endpoint,_,owner=start(runtime,emulator)
    ecs=client(endpoint); ec2=ec2_client(endpoint)
    vpc,subnet,group=network(ec2); ecs.create_cluster(clusterName='app'); app(ecs,taskRoleArn=role(api(endpoint,'iam')))
    arn=ecs.run_task(cluster='app',taskDefinition='app',launchType='FARGATE',networkConfiguration=configuration(subnet,group),overrides={'containerOverrides':[{'name':'web','environment':[{'name':'AWS_ACCESS_KEY_ID','value':'111111111111'},{'name':'AWS_SECRET_ACCESS_KEY','value':'test'}]}]})['tasks'][0]['taskArn']
    task=wait(ecs,arn,'RUNNING')
    assert sdk(task['containers'][0]['runtimeId'])['Arn']=='arn:aws:iam::111111111111:root'
    extra=ecs.run_task(cluster='app',taskDefinition='app',launchType='FARGATE',networkConfiguration=configuration(subnet,group),overrides={'containerOverrides':[{'name':'web','environment':[{'name':'AWS_CONTAINER_CREDENTIALS_FULL_URI','value':'http://127.0.0.1:12345/custom'},{'name':'AWS_ENDPOINT_URL','value':'http://127.0.0.1:12346'}]}]})['tasks'][0]['taskArn']
    other=wait(ecs,extra,'RUNNING')
    env=json.loads(docker('inspect',other['containers'][0]['runtimeId']))[0]['Config']['Env']
    assert 'AWS_CONTAINER_CREDENTIALS_FULL_URI=http://127.0.0.1:12345/custom' in env
    assert 'AWS_ENDPOINT_URL=http://127.0.0.1:12346' in env
    assert 'AWS_EXECUTION_ENV=AWS_ECS_FARGATE' in env
    assert not any(v.startswith(('AWS_CONTAINER_CREDENTIALS_RELATIVE_URI=','AWS_CONTAINER_AUTHORIZATION_TOKEN=','AWS_ACCESS_KEY_ID=','AWS_SECRET_ACCESS_KEY=')) for v in env)
    ecs.stop_task(cluster='app',task=extra); wait(ecs,extra,'STOPPED')
    ecs.stop_task(cluster='app',task=arn); wait(ecs,arn,'STOPPED'); released(ec2,owner,subnet)
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)


def test_failed_native_launch_revokes_task_role_and_cleans_proxy(runtime,emulator):
    _,endpoint,database,owner=start(runtime,emulator)
    ecs=client(endpoint); ec2=ec2_client(endpoint)
    vpc,subnet,group=network(ec2); ecs.create_cluster(clusterName='app')
    app(ecs,taskRoleArn=role(api(endpoint,'iam')),containerDefinitions=[{'name':'web','image':'INVALID///image','memory':128}])
    arn=ecs.run_task(cluster='app',taskDefinition='app',launchType='FARGATE',networkConfiguration=configuration(subnet,group))['tasks'][0]['taskArn']
    task=wait(ecs,arn,'STOPPED')
    assert task['stopCode']=='TaskFailedToStart'
    assert endpoint_credentials(endpoint,stored(database,arn)).status_code==403
    with sqlite3.connect(database) as db:
        values=[json.loads(v[0]) for v in db.execute("SELECT document FROM local_credentials WHERE json_extract(document,'$.SessionSourceArn')=?",[arn])]
    assert values and all(v['Status']=='Inactive' for v in values)
    released(ec2,owner,subnet)
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)


def test_role_task_cleanup_and_session_revocation_with_iam_sts_ec2_disabled(runtime,emulator):
    binary=os.environ.get('AWS_MOCK_ECS_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_ECS_ONLY_BINARY to verify modular credential cleanup')
    process,endpoint,database,owner=start(runtime,emulator)
    ecs=client(endpoint); ec2=ec2_client(endpoint)
    vpc,subnet,group=network(ec2); ecs.create_cluster(clusterName='app'); app(ecs,taskRoleArn=role(api(endpoint,'iam')))
    arn=ecs.run_task(cluster='app',taskDefinition='app',launchType='FARGATE',networkConfiguration=configuration(subnet,group))['tasks'][0]['taskArn']
    wait(ecs,arn,'RUNNING'); credential=stored(database,arn)
    session=endpoint_credentials(endpoint,credential).json()
    process.kill(); process.wait(timeout=15)
    process,_,_=emulator(executable=binary)
    assert requests.get(endpoint+'/health',timeout=5).json()['services']=={'ecs':'running'}
    assert endpoint_credentials(endpoint,credential).status_code==501
    ecs.stop_task(cluster='app',task=arn); wait(ecs,arn,'STOPPED')
    from test_ecs_runtime import empty
    empty(owner)
    assert docker('network','ls','-q','--filter','label=aws-emulated.ecs.owner='+owner).strip()==''
    from test_ecs_logs import until
    def interfaces_released():
        with sqlite3.connect(database) as db:
            return db.execute("SELECT count(*) FROM ec2_resources WHERE kind='network-interface'").fetchone()[0] == 0
    until(interfaces_released)
    process.kill(); process.wait(timeout=15); emulator()
    with pytest.raises(ClientError): api(endpoint,'sts',credentials=session).get_caller_identity()
    assert not ec2.describe_network_interfaces()['NetworkInterfaces']
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)


def released_bridge(database,owner):
    from test_ecs_runtime import empty
    deadline=time.monotonic()+25
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:
            pending=db.execute("SELECT count(*) FROM ecs_tasks WHERE json_extract(internal,'$.cleaned')=0").fetchone()[0]
        if not pending:
            empty(owner)
            assert not docker('network','ls','-q','--filter','label=aws-emulated.ecs.owner='+owner).strip()
            return
        time.sleep(.1)
    raise AssertionError('Native task cleanup did not finish')


@pytest.mark.parametrize('modes',[('bridge','bridge'),('host','host'),('bridge','host')])
def test_bridge_and_host_roles_share_recoverable_proxy_with_distinct_container_addresses(runtime,emulator,modes):
    from test_ecs import definition
    from test_ecs_runtime import IMAGE
    process,endpoint,database,owner=start(runtime,emulator)
    ecs=client(endpoint); ecs.create_cluster(clusterName='app'); role_arn=role(api(endpoint,'iam'))
    arns=[]
    for index,mode in enumerate(modes):
        value=definition(ecs,family='app-'+str(index),networkMode=mode,taskRoleArn=role_arn,containerDefinitions=[{'name':name,'image':IMAGE,'memory':64,'stopTimeout':2,'entryPoint':['python3','-u','-c'],'command':['import time;time.sleep(600)']} for name in ['app','worker']])
        arns.append(ecs.run_task(cluster='app',taskDefinition=value['taskDefinitionArn'])['tasks'][0]['taskArn'])
    tasks=[wait(ecs,arn,'RUNNING') for arn in arns]
    natives={c['runtimeId'] for t in tasks for c in t['containers']}
    addresses=[];ports=set()
    for task,mode in zip(tasks,modes):
        saved=stored(database,task['taskArn']);ports.add(saved['proxyPort'])
        for container in task['containers']:
            assert sdk(container['runtimeId'])['Arn']=='arn:aws:sts::000000000000:assumed-role/task-app/'+task['taskArn'].rsplit('/',1)[1]
            actual=json.loads(docker('inspect',container['runtimeId']))[0]
            assert actual['HostConfig']['NetworkMode']==('host' if mode=='host' else saved['network']['name'])
            env=actual['Config']['Env']
            assert 'AWS_EXECUTION_ENV=AWS_ECS_EC2' in env
            if mode=='bridge':
                addresses.append(saved['containerAddresses'][container['name']])
                assert any(v.startswith('AWS_CONTAINER_CREDENTIALS_RELATIVE_URI=') for v in env)
            else:
                assert f"AWS_CONTAINER_CREDENTIALS_FULL_URI=http://127.0.0.1:{saved['proxyPort']}/v2/credentials/{saved['id']}-{saved['token']}" in env
    assert len(addresses)==len(set(addresses)) and len(ports)==1
    proxies=[v for v in docker('ps','--format','{{.Names}}','--filter','label=aws-emulated.ecs.owner='+owner).split() if v.endswith('-credentials')]
    assert len(proxies)==1
    docker('rm','-fv',proxies[0])
    assert sdk(tasks[1]['containers'][0]['runtimeId'])['Arn'].endswith('/'+arns[1].rsplit('/',1)[1])
    assert stored(database,arns[1])['proxyPort']==next(iter(ports))
    process.kill(); process.wait(timeout=15); process,_,_=emulator()
    restored=[wait(ecs,arn,'RUNNING') for arn in arns]
    assert {c['runtimeId'] for t in restored for c in t['containers']}==natives
    ecs.stop_task(cluster='app',task=arns[0]); wait(ecs,arns[0],'STOPPED')
    assert sdk(restored[1]['containers'][1]['runtimeId'])['Arn'].endswith('/'+arns[1].rsplit('/',1)[1])
    ecs.stop_task(cluster='app',task=arns[1]); wait(ecs,arns[1],'STOPPED'); released_bridge(database,owner)
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.Status')='Active'").fetchone()[0]==0


def test_proxy_port_commit_failure_retries_before_starting_containers(runtime,emulator,tmp_path):
    from test_ecs import definition
    from test_ecs_runtime import IMAGE
    process,endpoint,database,owner=start(runtime,emulator)
    ecs=client(endpoint); ecs.create_cluster(clusterName='app')
    definition(ecs,taskRoleArn=role(api(endpoint,'iam')),containerDefinitions=[{'name':'app','image':IMAGE,'memory':64,'entryPoint':['python3','-c'],'command':['import time;time.sleep(600)']}])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_credential_port BEFORE UPDATE OF internal ON ecs_tasks WHEN json_type(NEW.internal,'$.credentials.proxyPort')='integer' BEGIN SELECT RAISE(ABORT,'injected credential port write failure'); END")
    arn=ecs.run_task(cluster='app',taskDefinition='app')['tasks'][0]['taskArn']
    deadline=time.monotonic()+30
    while time.monotonic()<deadline:
        if 'TaskCredentialStateUnavailable' in (tmp_path/'server.log').read_text(): break
        time.sleep(.1)
    else: raise AssertionError((tmp_path/'server.log').read_text())
    task=ecs.describe_tasks(cluster='app',tasks=[arn])['tasks'][0]
    assert task['lastStatus']=='PENDING' and task['desiredStatus']=='RUNNING'
    proxies=docker('ps','-q','--filter','label=aws-emulated.ecs.owner='+owner).split()
    assert len(proxies)==1
    process.kill(); process.wait(timeout=15); emulator()
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_credential_port')
    task=wait(ecs,arn,'RUNNING')
    assert proxies[0] in docker('ps','-q','--filter','label=aws-emulated.ecs.owner='+owner).split()
    assert sdk(task['containers'][0]['runtimeId'])['Arn'].endswith('/'+arn.rsplit('/',1)[1])
    assert stored(database,arn)['proxyPort']>0
    ecs.stop_task(cluster='app',task=arn); wait(ecs,arn,'STOPPED'); released_bridge(database,owner)


def test_bridge_and_host_roles_without_ec2_feature(runtime,emulator):
    from test_ecs import definition
    from test_ecs_runtime import IMAGE
    binary=os.environ.get('AWS_MOCK_ECS_ROLE_CORE_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_ECS_ROLE_CORE_BINARY to a cli,ecs,iam,sts build')
    process,endpoint,database,owner=runtime
    process.kill();process.wait(timeout=15)
    process,_,_=emulator('--endpoint',endpoint.replace('127.0.0.1',os.environ['AWS_MOCK_TEST_ECS_HOST']),executable=binary)
    assert set(requests.get(endpoint+'/health',timeout=5).json()['services'])=={'ecs','iam','sts'}
    ecs=client(endpoint);ecs.create_cluster(clusterName='app');role_arn=role(api(endpoint,'iam'))
    tasks=[]
    for mode in ['bridge','host']:
        value=definition(ecs,family=mode,networkMode=mode,taskRoleArn=role_arn,containerDefinitions=[{'name':'app','image':IMAGE,'memory':64,'entryPoint':['python3','-c'],'command':['import time;time.sleep(600)']}])
        arn=ecs.run_task(cluster='app',taskDefinition=value['taskDefinitionArn'])['tasks'][0]['taskArn']
        tasks.append(wait(ecs,arn,'RUNNING'))
    process.kill();process.wait(timeout=15);emulator(executable=binary)
    for task in tasks:
        restored=wait(ecs,task['taskArn'],'RUNNING')
        assert restored['containers'][0]['runtimeId']==task['containers'][0]['runtimeId']
        assert sdk(restored['containers'][0]['runtimeId'])['Arn'].endswith('/'+task['taskArn'].rsplit('/',1)[1])
        ecs.stop_task(cluster='app',task=task['taskArn']);wait(ecs,task['taskArn'],'STOPPED')
    released_bridge(database,owner)
