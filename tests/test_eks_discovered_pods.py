"""Real pods use ordinary SDK credential chains and discovered service endpoints."""
import json
import os
import shutil
import socket
import sqlite3
import sys
from urllib.parse import urlsplit

import pytest
from test_discovered_logs import services
from test_eks import runtime, start, client, network, wait, kubernetes
from test_eks_oidc import create_account, setup_role
from test_eks_nodegroups import eventually
from test_eks_pod_identity import annotate, workload, create, logs, finished
from test_service_discovery import publish


def admission_ready(database):
    with sqlite3.connect(database) as db:
        port = db.execute("SELECT json_extract(internal,'$.admission.port') FROM eks_clusters").fetchone()[0]
    def ready():
        try:
            with socket.create_connection(('127.0.0.1',port), timeout=1): return True
        except OSError: return False
    eventually(ready)


@pytest.fixture(autouse=True)
def runtime_environment(request, monkeypatch, tmp_path):
    if getattr(request, 'param', 'address') != 'docker-host': return
    # Remote test daemons may need a different host-gateway IP. Keep Docker's
    # real node-only hosts alias, using the supplied reachable test-host address.
    address = os.environ.get('AWS_MOCK_EKS_RUNTIME_HOST')
    monkeypatch.delenv('AWS_MOCK_EKS_RUNTIME_HOST', raising=False)
    if address and os.environ.get('AWS_MOCK_EKS_NATIVE') != 'true':
        binary = shutil.which(os.environ.get('AWS_MOCK_DOCKER', 'docker'))
        assert binary
        wrapper = tmp_path/'docker-host-gateway'
        wrapper.write_text(f"#!{sys.executable}\nimport os,sys\na=[{binary!r}]+[{'host.docker.internal:'+address!r} if v=='host.docker.internal:host-gateway' else v for v in sys.argv[1:]]\nos.execv(a[0],a)\n")
        wrapper.chmod(0o755)
        monkeypatch.setenv('AWS_MOCK_DOCKER', str(wrapper))


@pytest.fixture
def independent(runtime, emulator, services, tmp_path):
    process, endpoint, db, _ = runtime
    processes = {}
    for name in ['iam','sts','sqs','s3','logs']: processes[name] = services(name, bind='0.0.0.0')[0]
    services.endpoints['eks'] = endpoint
    publish(tmp_path, services.endpoints)
    process.kill(); process.wait(timeout=15)
    process, _, _ = start(emulator, '--service-endpoints', str(tmp_path/'endpoints.json'))
    eks = client(endpoint)
    eks.create_cluster(**network(endpoint))
    active = wait(eks, 'ACTIVE', timeout=600)
    admin, server = kubernetes(endpoint, tmp_path)
    create_account(admin, server, 'app')
    iam, provider, role = setup_role(services.endpoints['iam'], active['identity']['oidc']['issuer'])
    annotate(admin, server, role)
    return process, eks, db, admin, server, iam, provider, role, processes


CODE = """import boto3,json,time
s=boto3.Session()
identity=s.client('sts').get_caller_identity()
q=s.client('sqs');u=q.create_queue(QueueName='independent-pod')['QueueUrl']
q.send_message(QueueUrl=u,MessageBody='from-independent-pod')
assert q.receive_message(QueueUrl=u)['Messages'][0]['Body']=='from-independent-pod'
b=s.client('s3');b.create_bucket(Bucket='independent-pod')
b.put_object(Bucket='independent-pod',Key='proof',Body=b'actual pod bytes')
assert b.get_object(Bucket='independent-pod',Key='proof')['Body'].read()==b'actual pod bytes'
l=s.client('logs');l.create_log_group(logGroupName='/pod/independent');l.create_log_stream(logGroupName='/pod/independent',logStreamName='app')
l.put_log_events(logGroupName='/pod/independent',logStreamName='app',logEvents=[{'timestamp':int(time.time()*1000),'message':'independent log API'}])
print(json.dumps({'arn':identity['Arn'],'method':s.get_credentials().method,'endpoints':{n:s.client(n).meta.endpoint_url for n in ['sts','sqs','s3','logs']}}),flush=True)
"""


@pytest.mark.parametrize("runtime_environment", ["address", "docker-host"], indirect=True)
def test_real_sdk_pod_calls_separate_sts_sqs_s3_and_logs(independent, services, emulator, tmp_path, runtime_environment):
    process, eks, database, admin, server, iam, _, role, processes = independent
    iam.put_role_policy(RoleName='pod-role',PolicyName='workload',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[
        {'Effect':'Allow','Action':['sqs:CreateQueue','sqs:GetQueueUrl','sqs:SendMessage','sqs:ReceiveMessage'],'Resource':[f'arn:aws:sqs:us-east-1:000000000000:{name}' for name in ['independent-pod','after-restart']]},
        {'Effect':'Allow','Action':['logs:CreateLogGroup','logs:CreateLogStream','logs:PutLogEvents'],'Resource':[f'arn:aws:logs:us-east-1:000000000000:log-group:/pod/{name}{suffix}' for name in ['independent','after-restart'] for suffix in ['',':*']]}
    ]}))
    pod = create(admin, server, workload('independent', CODE))
    finished(admin, server, 'independent')
    result = json.loads(logs(admin, server, 'independent'))
    assert result['method'] == 'assume-role-with-web-identity'
    assert result['arn'].startswith('arn:aws:sts::000000000000:assumed-role/pod-role/')
    env = {e['name']:e.get('value') for e in pod['spec']['containers'][0]['env']}
    assert env['AWS_ROLE_ARN'] == role
    for name, key in [('sts','STS'),('sqs','SQS'),('s3','S3'),('logs','CLOUDWATCH_LOGS')]:
        assert result['endpoints'][name] == env['AWS_ENDPOINT_URL_'+key]
        assert urlsplit(result['endpoints'][name]).port == urlsplit(services.endpoints[name]).port
    assert client(services.endpoints['s3'],'s3').get_object(Bucket='independent-pod',Key='proof')['Body'].read()==b'actual pod bytes'
    assert client(services.endpoints['logs'],'logs').get_log_events(logGroupName='/pod/independent',logStreamName='app')['events'][0]['message']=='independent log API'
    # Previously injected pods keep their endpoints across independent restarts.
    before = dict(services.endpoints)
    for name, source in processes.items():
        source.kill(); source.wait(timeout=15)
        processes[name] = services(name, bind='0.0.0.0')[0]
    assert services.endpoints == before
    process.kill(); process.wait(timeout=15)
    start(emulator, '--service-endpoints', str(tmp_path/'endpoints.json'))
    admission_ready(database)
    eventually(lambda: admin.get(server+'/readyz', timeout=10).status_code == 200)
    eventually(lambda: not eks.describe_cluster(name='app')['cluster']['health']['issues'])
    again = create(admin, server, workload('after-restart', CODE.replace('independent-pod', 'after-restart').replace('/pod/independent', '/pod/after-restart')))
    finished(admin, server, 'after-restart')
    assert json.loads(logs(admin, server, 'after-restart'))['method'] == 'assume-role-with-web-identity'
    assert again['spec']['containers'][0]['env'] == pod['spec']['containers'][0]['env']
    previous = admin.get(server+'/api/v1/namespaces/default/pods/independent', timeout=15)
    previous.raise_for_status()
    assert previous.json()['metadata']['uid'] == pod['metadata']['uid']
    # A live pod can acquire credentials after an independent STS outage ends.
    processes['sts'].kill(); processes['sts'].wait(timeout=15)
    recovery = """import boto3,json,time
from botocore.exceptions import BotoCoreError,ClientError
while True:
    try:
        session=boto3.Session()
        identity=session.client('sts').get_caller_identity()
        q=session.client('sqs');url=q.get_queue_url(QueueName='independent-pod')['QueueUrl']
        q.send_message(QueueUrl=url,MessageBody='recovered-after-sts-outage')
        print(json.dumps({'arn':identity['Arn']}),flush=True)
        break
    except (BotoCoreError,ClientError):
        print('waiting-for-sts',flush=True);time.sleep(.5)
"""
    recovering = workload('sts-recovery', recovery)
    recovering['spec']['containers'][0]['env'] = [{'name':'AWS_MAX_ATTEMPTS','value':'1'}]
    create(admin, server, recovering)
    def waiting():
        response = admin.get(server+'/api/v1/namespaces/default/pods/sts-recovery/log', timeout=15)
        return response.status_code == 200 and 'waiting-for-sts' in response.text
    eventually(waiting)
    services('sts', bind='0.0.0.0')
    finished(admin, server, 'sts-recovery')
    assert json.loads(logs(admin, server, 'sts-recovery').splitlines()[-1])['arn'].startswith('arn:aws:sts::000000000000:assumed-role/pod-role/')
    eks.delete_cluster(name='app');wait(eks,'DELETED')


def test_admission_endpoint_overrides_discovery_changes_and_failures(independent, services, tmp_path):
    import copy
    import boto3
    import botocore.session
    _, eks, _, admin, server, _, _, _, _ = independent
    def pending(name):
        pod = workload(name, 'print("not scheduled")')
        pod['spec']['nodeSelector'] = {'absent':'node'}
        return pod
    def env(container):
        return {e['name']:e for e in container.get('env', [])}
    pod = pending('endpoint-choices')
    base = copy.deepcopy(pod['spec']['containers'][0])
    pod['spec']['containers'] += [dict(base, name='global', env=[{'name':'AWS_ENDPOINT_URL','value':'http://custom.invalid'}]),
        dict(base, name='specific', env=[{'name':'AWS_ENDPOINT_URL_STS','valueFrom':{'configMapKeyRef':{'name':'custom','key':'sts'}}}]),
        dict(base, name='from-config', envFrom=[{'configMapRef':{'name':'custom'}}]),
        dict(base, name='skip')]
    pod['spec']['initContainers'] = [dict(base, name='init'), dict(base, name='init-skip')]
    pod['metadata']['annotations'] = {'eks.amazonaws.com/skip-containers':'skip,init-skip'}
    actual = create(admin, server, pod)
    containers = {c['name']:c for c in actual['spec']['containers']+actual['spec']['initContainers']}
    for name in ['skip','init-skip']: assert not env(containers[name])
    for name in ['app','init']:
        assert env(containers[name])['AWS_ENDPOINT_URL_STS']['value'] == env(containers['app'])['AWS_ENDPOINT_URL_STS']['value']
    for name in ['global','from-config']:
        assert not any(k.startswith('AWS_ENDPOINT_URL_') for k in env(containers[name]))
    assert env(containers['global'])['AWS_ENDPOINT_URL']['value'] == 'http://custom.invalid'
    assert 'AWS_ENDPOINT_URL' not in env(containers['from-config'])
    assert env(containers['specific'])['AWS_ENDPOINT_URL_STS'] == pod['spec']['containers'][2]['env'][0]
    assert 'AWS_ENDPOINT_URL_SQS' in env(containers['specific'])

    # Validate endpoint names against the SDK's own service models and resolver.
    models = botocore.session.get_session()
    names = ['s3','sqs','sts','iam','ec2','eks','ecs','ecr','autoscaling','application-autoscaling',
        'elbv2','cognito-idp','logs','cloudwatch','events','stepfunctions','scheduler','dynamodb',
        'dynamodbstreams','kinesis','firehose','lambda','sns','ssm','secretsmanager','kms','rds',
        'elasticache','kafka','route53','acm','servicediscovery','apigateway','apigatewayv2','ses','sesv2','xray']
    signing = {'elbv2':'elasticloadbalancing','stepfunctions':'states','dynamodbstreams':'dynamodb','sesv2':'ses'}
    publication = {signing.get(n,n):'http://127.0.0.1:45678' for n in names}
    publish(tmp_path, publication)
    latest = create(admin, server, pending('all-service-endpoints'))
    variables = env(latest['spec']['containers'][0])
    for name in names:
        key = 'AWS_ENDPOINT_URL_'+models.get_service_model(name).service_id.upper().replace(' ', '_')
        expected = variables[key]['value']
        with pytest.MonkeyPatch.context() as patch:
            patch.setenv(key, expected)
            sdk = boto3.client(name, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test')
            assert sdk.meta.endpoint_url == expected
            assert urlsplit(expected).port == 45678
            sdk.close()
    saved = admin.get(server+'/api/v1/namespaces/default/pods/endpoint-choices', timeout=15)
    saved.raise_for_status()
    assert saved.json()['spec']['containers'] == actual['spec']['containers']

    publish(tmp_path, {})
    fallback = env(create(admin, server, pending('local-fallback'))['spec']['containers'][0])
    assert fallback['AWS_ENDPOINT_URL_STS']['value'] == fallback['AWS_ENDPOINT_URL']['value']
    assert 'AWS_ENDPOINT_URL_SQS' not in fallback

    # Invalid discovery denies only pods that need automatic endpoint injection.
    path = tmp_path/'endpoints.json'
    for i, content in enumerate([None, '{broken', json.dumps({'services':{'sts':'https://sts.amazonaws.com'}})]):
        if content is None: path.unlink()
        else: path.write_text(content)
        rejected = admin.post(server+'/api/v1/namespaces/default/pods', json=pending('bad-'+str(i)), timeout=30)
        assert rejected.status_code == 400, rejected.text
        assert admin.get(server+'/api/v1/namespaces/default/pods/bad-'+str(i), timeout=15).status_code == 404
        explicit = pending('explicit-'+str(i))
        explicit['spec']['containers'][0]['env'] = [{'name':'AWS_ENDPOINT_URL','value':'http://custom.invalid'}]
        assert 'AWS_ENDPOINT_URL_STS' not in env(create(admin, server, explicit)['spec']['containers'][0])
        plain = pending('unannotated-'+str(i)); plain['spec']['serviceAccountName'] = 'default'
        assert not env(create(admin, server, plain)['spec']['containers'][0])
        skipped = pending('skipped-'+str(i)); skipped['metadata']['annotations'] = {'eks.amazonaws.com/skip-containers':'app'}
        assert not env(create(admin, server, skipped)['spec']['containers'][0])
    publish(tmp_path, services.endpoints)
    assert env(create(admin, server, pending('restored'))['spec']['containers'][0])['AWS_ENDPOINT_URL_STS'] == env(containers['app'])['AWS_ENDPOINT_URL_STS']
    eks.delete_cluster(name='app'); wait(eks,'DELETED')
