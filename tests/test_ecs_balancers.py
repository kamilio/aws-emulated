import base64
import json
import os
import sqlite3
import time

import pytest
import requests
from botocore.exceptions import ClientError

from test_ecs import client, definition, start
from test_ecs_dependencies import container
from test_ecs_network import ec2_client, configuration, released
from test_ecs_runtime import docker, runtime, wait
from test_ecs_services import service, describe, settled
from test_ecs_logs import until
from test_elbv2 import client as elb_client, free_port

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires Docker and the Python 3.11 image')
SERVER = '''import http.server,json,os,base64,time
class Handler(http.server.BaseHTTPRequestHandler):
 def do_GET(self):
  if self.path=='/health':
   self.send_response(503 if os.path.exists('/unhealthy') else 200);self.end_headers();return
  if self.path=='/slow':
   open('/request-started','w').close();time.sleep(3)
  body=self.rfile.read(int(self.headers.get('Content-Length',0)))
  data=json.dumps({'label':os.environ['LABEL'],'body':base64.b64encode(body).decode(),'headers':dict(self.headers)}).encode()
  self.send_response(200);self.send_header('Content-Length',str(len(data)));self.end_headers();self.wfile.write(data)
 do_POST=do_GET
 def log_message(self,*args):pass
http.server.ThreadingHTTPServer(('0.0.0.0',8080),Handler).serve_forever()
'''


def app(api, label='first', **kwargs):
    return definition(api, networkMode='awsvpc', cpu='256', memory='512', requiresCompatibilities=['FARGATE'], containerDefinitions=[container('web', SERVER, memory=128, environment=[{'name': 'LABEL', 'value': label}], portMappings=[{'containerPort': 8080}], **kwargs)])


def setup(endpoint, count=1, drain=2, grace=0, launch='FARGATE', network_balancer=False, **kwargs):
    api, ec2, elb = client(endpoint), ec2_client(endpoint), elb_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.241.0.0/16')['Vpc']['VpcId']
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.241.{i}.0/24', AvailabilityZone='us-east-1' + zone)['Subnet']['SubnetId'] for i, zone in enumerate(['a','b'], 1)]
    sg = ec2.create_security_group(VpcId=vpc, GroupName='tasks', Description='tasks')['GroupId']
    lb = elb.create_load_balancer(Name='tasks', Subnets=subnets, Type='network' if network_balancer else 'application')['LoadBalancers'][0]
    group = elb.create_target_group(Name='tasks', Protocol='TCP' if network_balancer else 'HTTP', Port=80, VpcId=vpc, TargetType='ip', HealthCheckProtocol='HTTP', HealthCheckPath='/health', HealthCheckIntervalSeconds=5, HealthCheckTimeoutSeconds=4, HealthyThresholdCount=2, UnhealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
    elb.modify_target_group_attributes(TargetGroupArn=group, Attributes=[{'Key':'deregistration_delay.timeout_seconds','Value':str(drain)}])
    port = free_port()
    listener = elb.create_listener(LoadBalancerArn=lb['LoadBalancerArn'], Protocol='TCP' if network_balancer else 'HTTP', Port=port, DefaultActions=[{'Type':'forward','TargetGroupArn':group}])['Listeners'][0]['ListenerArn']
    api.create_cluster(clusterName='app'); app(api, **kwargs)
    bindings = [{'targetGroupArn':group,'containerName':'web','containerPort':8080}]
    service(api, desiredCount=count, launchType=launch, networkConfiguration=configuration(subnets[0], sg), loadBalancers=bindings, healthCheckGracePeriodSeconds=grace)
    session = requests.Session(); session.trust_env=False
    return api, ec2, elb, vpc, subnets, sg, lb['LoadBalancerArn'], group, listener, f'http://{lb["DNSName"]}:{port}', session


def tasks(api):
    arns = api.list_tasks(cluster='app', serviceName='web')['taskArns']
    return api.describe_tasks(cluster='app', tasks=arns)['tasks'] if arns else []


def health(elb, group):
    return elb.describe_target_health(TargetGroupArn=group)['TargetHealthDescriptions']


def cleanup(state, owner):
    api, ec2, elb, vpc, subnets, sg, lb, group, _, _, session = state
    api.delete_service(cluster='app', service='web', force=True); settled(api, inactive=True)
    until(lambda: not health(elb, group))
    released(ec2, owner, subnets[0])
    elb.delete_load_balancer(LoadBalancerArn=lb); elb.delete_target_group(TargetGroupArn=group)
    api.delete_cluster(cluster='app'); ec2.delete_security_group(GroupId=sg)
    for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc); session.close()


@pytest.mark.parametrize('network_balancer', [False, True])
def test_service_registers_real_private_targets_routes_binary_traffic_and_adopts_after_crash(runtime, emulator, network_balancer):
    process, endpoint, _, owner = runtime
    state = setup(endpoint, count=2, network_balancer=network_balancer)
    api, _, elb, _, _, _, _, group, _, url, session = state
    settled(api)
    original = tasks(api); assert len(original) == 2
    addresses = {t['containers'][0]['networkInterfaces'][0]['privateIpv4Address'] for t in original}
    assert {t['Target']['Id'] for t in health(elb, group)} == addresses
    assert all(t['Target']['Port'] == 8080 and t['TargetHealth']['State'] == 'healthy' for t in health(elb, group))
    payload = b'\x00\xffbinary\n' * 4096
    response = session.post(url+'/echo', data=payload, headers={'X-Test':'native'}, timeout=15)
    assert response.status_code == 200, response.text
    result = response.json(); assert result['label'] == 'first' and base64.b64decode(result['body']) == payload
    headers = {k.lower():v for k,v in result['headers'].items()}
    assert headers['x-test'] == 'native'
    assert headers.get('x-forwarded-proto') == (None if network_balancer else 'http')
    ids = {t['taskArn']: t['containers'][0]['runtimeId'] for t in original}
    process.kill(); process.wait(timeout=15); start(emulator)
    settled(api)
    assert {t['taskArn']: t['containers'][0]['runtimeId'] for t in tasks(api)} == ids
    assert session.get(url, timeout=15).json()['label'] == 'first'
    assert len(health(elb, group)) == 2
    cleanup(state, owner)


def test_load_balancer_health_waits_replaces_failed_tasks_and_drains_before_stop(runtime):
    from concurrent.futures import ThreadPoolExecutor
    _, endpoint, _, owner = runtime
    state = setup(endpoint, drain=5)
    api, _, elb, _, _, _, _, group, _, url, session = state
    settled(api); original, = tasks(api)
    docker('exec', original['containers'][0]['runtimeId'], 'touch', '/unhealthy')
    until(lambda: any(t['TargetHealth']['State'] == 'unhealthy' for t in health(elb, group)), timeout=30)
    until(lambda: any(t['taskArn'] != original['taskArn'] for t in tasks(api)))
    settled(api); replacement, = tasks(api)
    assert replacement['taskArn'] != original['taskArn']
    stopped = wait(api, original['taskArn'], 'STOPPED')
    assert stopped['stoppedReason'] == 'Task failed load balancer health checks'
    native = replacement['containers'][0]['runtimeId']
    with ThreadPoolExecutor(max_workers=1) as pool:
        response = pool.submit(session.get, url+'/slow', timeout=15)
        until(lambda: docker('exec', native, 'sh', '-c', 'test -f /request-started && echo ready || true').strip() == 'ready')
        api.update_service(cluster='app', service='web', desiredCount=0)
        until(lambda: any(t['TargetHealth']['State']=='draining' for t in health(elb, group)))
        assert json.loads(docker('inspect', native))[0]['State']['Running']
        assert response.result(timeout=15).status_code == 200
    settled(api)
    assert health(elb, group) == []
    cleanup(state, owner)


def test_target_group_updates_roll_new_tasks_and_retain_old_registration_until_replacement_ready(runtime):
    _, endpoint, _, owner = runtime
    state = setup(endpoint, healthCheck={'command':['CMD','python3','-c','pass'],'interval':5,'timeout':4,'retries':1})
    api, _, elb, vpc, _, _, lb, old, _, url, session = state
    settled(api); initial, = tasks(api)
    new = elb.create_target_group(Name='replacement', Protocol='HTTP', Port=90, VpcId=vpc, TargetType='ip', HealthCheckPath='/health', HealthCheckIntervalSeconds=5, HealthCheckTimeoutSeconds=4, HealthyThresholdCount=2, UnhealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
    elb.modify_target_group_attributes(TargetGroupArn=new, Attributes=[{'Key':'deregistration_delay.timeout_seconds','Value':'2'}])
    port = free_port()
    new_listener = elb.create_listener(LoadBalancerArn=lb, Protocol='HTTP', Port=port, DefaultActions=[{'Type':'forward','TargetGroupArn':new}])['Listeners'][0]['ListenerArn']
    new_url = url.rsplit(':',1)[0] + ':' + str(port)
    deployment = describe(api)['deployments'][0]['id']
    api.update_service(cluster='app', service='web', loadBalancers=[{'targetGroupArn':new,'containerName':'web','containerPort':8080}])
    assert describe(api)['deployments'][0]['id'] != deployment
    assert session.get(url, timeout=15).json()['label'] == 'first'
    settled(api); replacement, = tasks(api)
    assert replacement['taskArn'] != initial['taskArn'] and health(elb, old) == []
    assert session.get(new_url, timeout=15).json()['label'] == 'first'
    app(api, label='updated', healthCheck={'command':['CMD','python3','-c','pass'],'interval':5,'timeout':4,'retries':1})
    api.update_service(cluster='app', service='web', taskDefinition='app')
    settled(api)
    assert session.get(new_url, timeout=15).json()['label'] == 'updated'
    api.update_service(cluster='app', service='web', loadBalancers=[])
    settled(api)
    assert health(elb, new) == []
    elb.delete_listener(ListenerArn=new_listener); elb.delete_target_group(TargetGroupArn=new)
    cleanup(state, owner)


def test_registration_commit_failure_adopts_native_tasks_and_registers_once(runtime, emulator):
    from test_ecs_logs import failure
    process, endpoint, database, owner = runtime
    state = setup(endpoint, count=0)
    api, _, elb, _, _, _, _, group, _, url, session = state
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_registration BEFORE UPDATE ON elbv2_resources WHEN new.kind='targetgroup' AND json_array_length(new.internal,'$.targets')>0 BEGIN SELECT RAISE(FAIL,'injected ECS registration failure'); END")
    api.update_service(cluster='app', service='web', desiredCount=1)
    failure(database, 'injected ECS registration failure')
    assert health(elb, group) == []
    with sqlite3.connect(database) as db:
        doc, internal = map(json.loads, db.execute('SELECT document,internal FROM ecs_tasks').fetchone())
    assert doc['lastStatus'] == 'PENDING' and 'runtimeId' not in doc['containers'][0]
    name = internal['names'][0]; native = json.loads(docker('inspect', name))[0]['Id']
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_registration')
    start(emulator); settled(api)
    task, = tasks(api)
    assert task['taskArn'] == doc['taskArn'] and task['containers'][0]['runtimeId'] == native
    assert len(health(elb, group)) == 1 and session.get(url, timeout=15).status_code == 200
    cleanup(state, owner)


def test_deregistration_deadline_survives_emulator_restart(runtime, emulator):
    process, endpoint, database, owner = runtime
    state = setup(endpoint, drain=8)
    api, _, elb, _, _, _, _, group, _, _, _ = state
    settled(api); original, = tasks(api)
    api.update_service(cluster='app', service='web', desiredCount=0)
    until(lambda: any(t['TargetHealth']['State']=='draining' for t in health(elb, group)))
    def deadline():
        with sqlite3.connect(database) as db:
            return json.loads(db.execute("SELECT internal FROM elbv2_resources WHERE arn=?",(group,)).fetchone()[0])['targets'][0]['removeAt']
    expires = deadline()
    process.kill(); process.wait(timeout=15); start(emulator)
    assert deadline() == expires
    assert json.loads(docker('inspect', original['containers'][0]['runtimeId']))[0]['State']['Running']
    settled(api)
    stopped = wait(api, original['taskArn'], 'STOPPED')
    assert stopped['stoppedAt'].timestamp()*1000 >= expires
    assert stopped['stoppedAt'].timestamp()*1000 < expires + 8000
    cleanup(state, owner)


def test_invalid_bindings_are_atomic_and_service_references_protect_target_groups(runtime):
    _, endpoint, _, owner = runtime
    state = setup(endpoint, count=0)
    api, _, elb, vpc, _, _, _, group, listener, _, _ = state
    before = settled(api)
    valid = {'targetGroupArn':group,'containerName':'web','containerPort':8080}
    for bindings in [[dict(valid,containerName='missing')],[dict(valid,containerPort=9000)],[dict(valid,targetGroupArn=group+'-missing')],[valid,valid],[valid]*6]:
        with pytest.raises(ClientError): api.update_service(cluster='app', service='web', loadBalancers=bindings)
        assert describe(api) == before
    for other in [client(endpoint,account='111111111111'),client(endpoint,region='eu-west-1')]:
        with pytest.raises(ClientError): other.update_service(cluster='app',service=before['serviceArn'],loadBalancers=[valid])
    elb.delete_listener(ListenerArn=listener)
    with pytest.raises(ClientError) as error: elb.delete_target_group(TargetGroupArn=group)
    assert error.value.response['Error']['Code'] == 'ResourceInUse'
    with pytest.raises(ClientError): api.update_service(cluster='app',service='web',desiredCount=1)
    assert describe(api) == before
    cleanup(state, owner)


def test_service_requires_both_container_and_target_health_and_honors_grace(runtime):
    _, endpoint, _, owner = runtime
    check = {'command':['CMD','python3','-c',"import os;exit(0 if os.path.exists('/container-ready') else 1)"],'interval':5,'timeout':4,'retries':1}
    state = setup(endpoint, grace=120, healthCheck=check)
    api, _, elb, _, _, _, _, group, _, url, session = state
    until(lambda: health(elb, group) and all(t['TargetHealth']['State']=='healthy' for t in health(elb, group)), timeout=45)
    original, = tasks(api)
    assert original['healthStatus'] != 'HEALTHY'
    assert describe(api)['deployments'][0]['rolloutState'] == 'IN_PROGRESS'
    native = original['containers'][0]['runtimeId']; docker('exec', native, 'touch', '/container-ready')
    settled(api)
    docker('exec', native, 'touch', '/unhealthy')
    until(lambda: health(elb, group)[0]['TargetHealth']['State']=='unhealthy',timeout=30)
    time.sleep(2)
    assert [t['taskArn'] for t in tasks(api)] == [original['taskArn']]
    # Recover within grace without replacing the application.
    docker('exec', native, 'rm', '/unhealthy')
    until(lambda: health(elb, group)[0]['TargetHealth']['State']=='healthy',timeout=30)
    settled(api)
    assert tasks(api)[0]['taskArn'] == original['taskArn'] and session.get(url,timeout=15).status_code == 200
    cleanup(state, owner)


def test_service_targets_survive_module_removal_and_ecs_only_can_drain_and_clean(runtime, emulator):
    ecs_logs = os.environ.get('AWS_MOCK_ECS_NO_ELBV2_LOGS_BINARY')
    ecs_binary, s3_binary = ecs_logs or os.environ.get('AWS_MOCK_ECS_ONLY_BINARY'), os.environ.get('AWS_MOCK_S3_BINARY')
    if not ecs_binary or not s3_binary: pytest.skip('Set ECS-only and S3-only executables')
    process, endpoint, database, owner = runtime
    state = setup(endpoint)
    api, _, elb, _, _, _, _, group, _, url, session = state
    settled(api); original, = tasks(api); native = original['containers'][0]['runtimeId']
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator(executable=s3_binary)
    assert requests.get(endpoint+'/health',timeout=5).json()['services'] == {'s3':'running'}
    assert json.loads(docker('inspect', native))[0]['State']['Running']
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator(executable=ecs_binary)
    assert requests.get(endpoint+'/health',timeout=5).json()['services'] == ({'ecs':'running','logs':'running'} if ecs_logs else {'ecs':'running'})
    assert tasks(api)[0]['containers'][0]['runtimeId'] == native
    api.delete_service(cluster='app',service='web',force=True)
    settled(api,inactive=True)
    def cleaned():
        with sqlite3.connect(database) as db:
            return db.execute("SELECT json_extract(internal,'$.cleaned') FROM ecs_tasks").fetchone()[0] == 1
    until(cleaned)
    assert not docker('ps','-aq','--filter','label=aws-emulated.ecs.owner='+owner).strip()
    assert not docker('network','ls','-q','--filter','label=aws-emulated.ecs.owner='+owner).strip()
    process.kill(); process.wait(timeout=15); start(emulator)
    assert health(elb,group) == [] and wait(api,original['taskArn'],'STOPPED')['stopCode'] == 'ServiceSchedulerInitiated'
    cleanup(state,owner)


def test_elb_only_preserves_ecs_target_health_and_service_references(runtime, emulator):
    binary = os.environ.get('AWS_MOCK_ELBV2_ONLY_BINARY')
    if not binary: pytest.skip('Set ELBv2-only executable')
    process, endpoint, database, owner = runtime
    state = setup(endpoint)
    api, _, elb, _, _, _, _, group, listener, url, session = state
    settled(api); original, = tasks(api)
    def saved():
        with sqlite3.connect(database) as db:
            return json.loads(db.execute('SELECT internal FROM elbv2_resources WHERE arn=?',(group,)).fetchone()[0])['targets'][0]
    before = saved()
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator(executable=binary)
    # Let several scheduled probes run while forwarding through ECS is unavailable.
    until(lambda: saved()['nextCheck'] >= before['nextCheck'] + 10000, timeout=25)
    after = saved()
    assert (after['health'], after['failures'], after['successes']) == (before['health'], before['failures'], before['successes'])
    response = session.get(url,timeout=5)
    assert response.status_code == 503 and 'ECS module' in response.text
    elb.delete_listener(ListenerArn=listener)
    with pytest.raises(ClientError) as error: elb.delete_target_group(TargetGroupArn=group)
    assert error.value.response['Error']['Code'] == 'ResourceInUse'
    # Restore the listener while the ECS scheduler is still disabled.
    lb = state[6]; port = int(url.rsplit(':',1)[1])
    elb.create_listener(LoadBalancerArn=lb,Protocol='HTTP',Port=port,DefaultActions=[{'Type':'forward','TargetGroupArn':group}])
    process.kill(); process.wait(timeout=15); start(emulator)
    settled(api)
    assert tasks(api)[0]['containers'][0]['runtimeId'] == original['containers'][0]['runtimeId']
    cleanup(state,owner)


def test_https_listener_and_https_task_targets_forward_through_docker(runtime):
    from test_acm import certificate, material, client as acm_client
    from test_elbv2_tls import POLICY, request as tls_request, http2_request
    _, endpoint, _, owner = runtime
    state = list(setup(endpoint, count=0))
    api, _, elb, vpc, _, _, lb, old, listener, url, _ = state
    backend = material(certificate('backend.local'))
    setup_tls = "import ssl;open('/cert.pem','wb').write(" + repr(backend['Certificate']) + ");open('/key.pem','wb').write(" + repr(backend['PrivateKey']) + ");context=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER);context.load_cert_chain('/cert.pem','/key.pem');server=http.server.ThreadingHTTPServer(('0.0.0.0',8080),Handler);server.socket=context.wrap_socket(server.socket,server_side=True);server.serve_forever()"
    code = SERVER.replace("http.server.ThreadingHTTPServer(('0.0.0.0',8080),Handler).serve_forever()", setup_tls)
    definition(api,networkMode='awsvpc',cpu='256',memory='512',requiresCompatibilities=['FARGATE'],containerDefinitions=[container('web',code,memory=128,environment=[{'name':'LABEL','value':'tls-task'}],portMappings=[{'containerPort':8080}])])
    group = elb.create_target_group(Name='tls-tasks',Protocol='HTTPS',Port=8080,VpcId=vpc,TargetType='ip',HealthCheckProtocol='HTTPS',HealthCheckPath='/health',HealthCheckIntervalSeconds=5,HealthCheckTimeoutSeconds=4,HealthyThresholdCount=2,UnhealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
    elb.modify_target_group_attributes(TargetGroupArn=group,Attributes=[{'Key':'deregistration_delay.timeout_seconds','Value':'2'}])
    root = certificate('Local ECS root',ca=True)
    acm = acm_client(endpoint); cert = acm.import_certificate(**material(certificate(issuer=root),[root]))['CertificateArn']
    elb.modify_listener(ListenerArn=listener,Protocol='HTTPS',SslPolicy=POLICY,Certificates=[{'CertificateArn':cert}],DefaultActions=[{'Type':'forward','TargetGroupArn':group}])
    api.update_service(cluster='app',service='web',taskDefinition='app',desiredCount=1,loadBalancers=[{'targetGroupArn':group,'containerName':'web','containerPort':8080}])
    elb.delete_target_group(TargetGroupArn=old); state[7] = group
    settled(api)
    host, port = url.removeprefix('http://').split(':'); port = int(port)
    headers, body, _, _ = tls_request(host,port,root)
    assert headers.startswith(b'HTTP/1.1 200') and json.loads(body)['label'] == 'tls-task'
    assert json.loads(http2_request(host,port,root))['label'] == 'tls-task'
    cleanup(state,owner); acm.delete_certificate(CertificateArn=cert)


@pytest.mark.parametrize('foreign', [False, True])
def test_forwarding_helper_loss_recovers_and_foreign_collisions_are_preserved(runtime, foreign):
    import signal
    process, endpoint, database, owner = runtime
    state = setup(endpoint, grace=120)
    api, _, elb, _, _, _, _, group, _, url, session = state
    settled(api); original, = tasks(api)
    with sqlite3.connect(database) as db:
        internal = json.loads(db.execute('SELECT internal FROM ecs_tasks WHERE arn=?',(original['taskArn'],)).fetchone()[0])
    helper = internal['names'][0] + '-forward'
    previous = json.loads(docker('inspect',helper))[0]['Id']
    process.send_signal(signal.SIGSTOP)
    try:
        docker('rm','-fv',helper)
        if foreign:
            from test_ecs_runtime import IMAGE
            docker('create','--name',helper,'--label','caller=external','--entrypoint','sleep',IMAGE,'600')
    finally:
        process.send_signal(signal.SIGCONT)
    try:
        if foreign:
            stopped = wait(api,original['taskArn'],'STOPPED')
            assert stopped['stopCode']=='TaskFailedToStart' and 'another owner' in stopped['stoppedReason']
            settled(api)
            assert tasks(api)[0]['taskArn'] != original['taskArn']
            native = json.loads(docker('inspect',helper))[0]
            assert native['Config']['Labels']['caller']=='external' and native['State']['Status']=='created'
        else:
            def replaced():
                ids = docker('ps','-aq','--filter','name=^/'+helper+'$').split()
                return ids and not previous.startswith(ids[0])
            until(replaced)
            until(lambda: session.get(url,timeout=15).status_code==200)
            assert tasks(api)[0]['containers'][0]['runtimeId'] == original['containers'][0]['runtimeId']
        assert session.get(url,timeout=15).json()['label']=='first'
        cleanup(state,owner)
    finally:
        if foreign: docker('rm','-fv',helper)


def test_ec2_service_waits_for_all_container_target_groups(runtime):
    _, endpoint, _, owner = runtime
    state = setup(endpoint,count=0,grace=120,launch='EC2')
    api, ec2, elb, vpc, subnets, _, _, first, listener, url, session = state
    second = elb.create_target_group(Name='worker',Protocol='HTTP',Port=90,VpcId=vpc,TargetType='ip',HealthCheckPath='/health',HealthCheckIntervalSeconds=5,HealthCheckTimeoutSeconds=4,HealthyThresholdCount=2,UnhealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
    elb.modify_target_group_attributes(TargetGroupArn=second,Attributes=[{'Key':'deregistration_delay.timeout_seconds','Value':'2'}])
    rule = elb.create_rule(ListenerArn=listener,Priority=10,Conditions=[{'Field':'path-pattern','Values':['/worker']}],Actions=[{'Type':'forward','TargetGroupArn':second}])['Rules'][0]['RuleArn']
    definition(api,networkMode='awsvpc',containerDefinitions=[
        container('web',SERVER,environment=[{'name':'LABEL','value':'web'}],portMappings=[{'containerPort':8080}]),
        container('worker',"open('/unhealthy','w').close();\n"+SERVER.replace('8080','9090'),environment=[{'name':'LABEL','value':'worker'}],portMappings=[{'containerPort':9090}]),
    ])
    api.update_service(cluster='app',service='web',taskDefinition='app',desiredCount=1,loadBalancers=[{'targetGroupArn':first,'containerName':'web','containerPort':8080},{'targetGroupArn':second,'containerName':'worker','containerPort':9090}])
    until(lambda: health(elb,first) and health(elb,first)[0]['TargetHealth']['State']=='healthy' and health(elb,second)[0]['TargetHealth']['State']=='unhealthy',timeout=45)
    assert describe(api)['deployments'][0]['rolloutState']=='IN_PROGRESS'
    task, = tasks(api); assert task['launchType']=='EC2'
    worker = next(c for c in task['containers'] if c['name']=='worker')['runtimeId']
    docker('exec',worker,'rm','/unhealthy'); settled(api)
    assert session.get(url,timeout=15).json()['label']=='web'
    assert session.get(url+'/worker',timeout=15).json()['label']=='worker'
    assert health(elb,first)[0]['Target']['Id']==health(elb,second)[0]['Target']['Id']
    assert health(elb,second)[0]['Target']['Port']==9090
    api.delete_service(cluster='app',service='web',force=True); settled(api,inactive=True)
    released(ec2,owner,subnets[0])
    elb.delete_rule(RuleArn=rule); elb.delete_target_group(TargetGroupArn=second)
    cleanup(state,owner)
