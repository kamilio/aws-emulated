import copy
import json
import os
import socket
import sqlite3
from urllib.parse import urlsplit

import requests
import pytest
from test_eks import client, runtime, network, wait, kubernetes, start
from test_eks_oidc import create_account, setup_role
from test_eks_nodegroups import eventually


IMAGE='public.ecr.aws/lambda/python:3.11'


def annotate(admin,server,role,**extra):
    response=admin.patch(server+'/api/v1/namespaces/default/serviceaccounts/app',headers={'Content-Type':'application/merge-patch+json'},json={'metadata':{'annotations':{'eks.amazonaws.com/role-arn':role,**extra}}},timeout=15)
    response.raise_for_status()


def workload(name,code):
    return {'apiVersion':'v1','kind':'Pod','metadata':{'name':name},'spec':{'serviceAccountName':'app','restartPolicy':'Never','terminationGracePeriodSeconds':1,'containers':[{'name':'app','image':IMAGE,'command':['/var/lang/bin/python3.11','-c',code]}]}}


def create(admin,server,pod):
    response=admin.post(server+'/api/v1/namespaces/default/pods',json=pod,timeout=30)
    assert response.status_code==201,response.text
    return response.json()


def logs(admin,server,name,container='app'):
    response=admin.get(server+'/api/v1/namespaces/default/pods/'+name+'/log',params={'container':container},timeout=15)
    response.raise_for_status();return response.text



def finished(admin,server,name):
    def check():
        response=admin.get(server+'/api/v1/namespaces/default/pods/'+name,timeout=15);response.raise_for_status()
        pod=response.json()
        assert pod['status']['phase']!='Failed',logs(admin,server,name)+'\n'+json.dumps(pod['status'])
        return pod if pod['status']['phase']=='Succeeded' else None
    return eventually(check,timeout=900 if os.environ.get("AWS_MOCK_EKS_NATIVE") == "true" else 300)


def test_real_sdk_credentials_injected_restarted_and_cleaned_up(runtime,emulator,tmp_path):
    process,endpoint,database,_=runtime
    api=client(endpoint);api.create_cluster(**network(endpoint));active=wait(api,'ACTIVE')
    admin,server=kubernetes(endpoint,tmp_path)
    create_account(admin,server,'app');iam,provider,role=setup_role(endpoint,active['identity']['oidc']['issuer'])
    iam.put_role_policy(RoleName='pod-role',PolicyName='queue-test',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':'sqs:*','Resource':'arn:aws:sqs:us-east-1:000000000000:pod-identity'}]}))
    annotate(admin,server,role,**{'eks.amazonaws.com/sts-regional-endpoints':'true'})
    code="""import boto3,json
s=boto3.Session()
identity=s.client('sts').get_caller_identity()
q=s.client('sqs');u=q.create_queue(QueueName='pod-identity')['QueueUrl']
q.send_message(QueueUrl=u,MessageBody='from-real-pod')
assert q.receive_message(QueueUrl=u)['Messages'][0]['Body']=='from-real-pod'
q.delete_queue(QueueUrl=u)
print(json.dumps({'arn':identity['Arn'],'method':s.get_credentials().method}),flush=True)
"""
    created=create(admin,server,workload('identity-first',code))
    env={v['name']:v.get('value') for v in created['spec']['containers'][0]['env']}
    assert env['AWS_ROLE_ARN']==role and env['AWS_REGION']=='us-east-1' and env['AWS_STS_REGIONAL_ENDPOINTS']=='regional'
    assert env['AWS_WEB_IDENTITY_TOKEN_FILE']=='/var/run/secrets/eks.amazonaws.com/serviceaccount/token'
    assert urlsplit(env['AWS_ENDPOINT_URL']).port==urlsplit(endpoint).port
    volume=next(v for v in created['spec']['volumes'] if v['name']=='aws-iam-token')
    assert volume['projected']['sources'][0]['serviceAccountToken']['audience']=='sts.amazonaws.com'
    finished(admin,server,'identity-first')
    result=json.loads(logs(admin,server,'identity-first'))
    assert result['method']=='assume-role-with-web-identity'
    assert result['arn'].startswith('arn:aws:sts::000000000000:assumed-role/pod-role/')
    with sqlite3.connect(database) as db:before=json.loads(db.execute("SELECT json_extract(internal,'$.admission') FROM eks_clusters").fetchone()[0])
    process.kill();process.wait(timeout=15);start(emulator)
    # Wait for the real Kubernetes endpoint and restored webhook before submitting another pod.
    eventually(lambda: admin.get(server+'/readyz',timeout=10).status_code==200)
    create(admin,server,workload('identity-after-restart',code));finished(admin,server,'identity-after-restart')
    assert json.loads(logs(admin,server,'identity-after-restart'))['method']=='assume-role-with-web-identity'
    with sqlite3.connect(database) as db: assert json.loads(db.execute("SELECT json_extract(internal,'$.admission') FROM eks_clusters").fetchone()[0])==before
    # A role annotation cannot bypass the role's federated subject condition.
    policy={'Version':'2012-10-17','Statement':[{'Effect':'Deny','Principal':{'Federated':provider},'Action':'sts:AssumeRoleWithWebIdentity'}]}
    iam.update_assume_role_policy(RoleName='pod-role',PolicyDocument=json.dumps(policy))
    denied="""import boto3
from botocore.exceptions import ClientError
try:boto3.client('sts').get_caller_identity()
except ClientError as e:assert e.response['Error']['Code']=='AccessDenied';print('denied')
else:raise AssertionError('Unexpected credentials')
"""
    create(admin,server,workload('identity-denied',denied));finished(admin,server,'identity-denied')
    assert logs(admin,server,'identity-denied').strip()=='denied'
    api.delete_cluster(name='app');wait(api,'DELETED')
    with pytest.raises(OSError):socket.create_connection(('127.0.0.1',before['port']),timeout=1)


def test_injection_preserves_overrides_skips_and_existing_volumes(runtime,tmp_path):
    _,endpoint,_,_=runtime
    api=client(endpoint);api.create_cluster(**network(endpoint));active=wait(api,'ACTIVE')
    admin,server=kubernetes(endpoint,tmp_path);create_account(admin,server,'app')
    _,_,role=setup_role(endpoint,active['identity']['oidc']['issuer'])
    # Unannotated service accounts do not receive credentials or endpoint overrides.
    plain=workload('plain','print("plain")');plain['spec']['nodeSelector']={'absent':'node'}
    assert 'env' not in create(admin,server,plain)['spec']['containers'][0]
    annotate(admin,server,'arn:aws:iam::000000000000:role/skipped')
    plain['metadata']={'name':'label-skipped','labels':{'eks.amazonaws.com/skip-pod-identity-webhook':'true'}}
    assert 'env' not in create(admin,server,plain)['spec']['containers'][0]
    annotate(admin,server,role,**{'eks.amazonaws.com/token-expiration':'1200','eks.amazonaws.com/audience':'custom'})
    pod=workload('overrides','print("not scheduled")');pod['spec']['nodeSelector']={'absent':'node'}
    pod['metadata']['annotations']={'eks.amazonaws.com/skip-containers':'skip, init-skip','eks.amazonaws.com/token-expiration':'600'}
    base={'image':'public.ecr.aws/docker/library/busybox:1.37','command':['true']}
    pod['spec']['initContainers']=[{'name':'init',**base},{'name':'init-skip',**base}]
    pod['spec']['containers'] += [{'name':'skip',**base},{'name':'explicit',**base,'env':[{'name':'AWS_ROLE_ARN','value':'explicit-role'},{'name':'AWS_REGION','value':'eu-west-1'},{'name':'AWS_ENDPOINT_URL','value':'http://explicit.invalid'},{'name':'AWS_STS_REGIONAL_ENDPOINTS','value':'legacy'}]}]
    actual=create(admin,server,pod)
    containers={c['name']:c for c in actual['spec']['containers']+actual['spec']['initContainers']}
    for name in ['skip','init-skip']:assert 'env' not in containers[name] and not any(v['name']=='aws-iam-token' for v in containers[name].get('volumeMounts',[]))
    for name in ['app','init']:assert any(e['name']=='AWS_ROLE_ARN' and e['value']==role for e in containers[name]['env'])
    assert containers['explicit']['env']==pod['spec']['containers'][2]['env']
    projection=next(v for v in actual['spec']['volumes'] if v['name']=='aws-iam-token')['projected']['sources'][0]['serviceAccountToken']
    assert projection=={'audience':'custom','expirationSeconds':600,'path':'token'}
    # Recreating an already-mutated specification must not duplicate env, mounts or volumes.
    replay=copy.deepcopy(actual);replay['metadata']={'name':'replayed','annotations':pod['metadata']['annotations']};replay.pop('status',None)
    again=create(admin,server,replay)
    assert again['spec']['containers']==actual['spec']['containers'] and again['spec']['volumes']==actual['spec']['volumes']
    # Explicit mounts/volumes are preserved, including user-provided projected token settings.
    existing=workload('existing','print("not scheduled")');existing['spec']['nodeSelector']={'absent':'node'}
    existing['spec']['volumes']=[{'name':'aws-iam-token','emptyDir':{}}]
    existing['spec']['containers'][0]['volumeMounts']=[{'name':'aws-iam-token','mountPath':'/custom'}]
    saved=create(admin,server,existing)
    assert next(v for v in saved['spec']['volumes'] if v['name']=='aws-iam-token')=={'name':'aws-iam-token','emptyDir':{}}
    assert next(v for v in saved['spec']['containers'][0]['volumeMounts'] if v['name']=='aws-iam-token')['mountPath']=='/custom'
    existing['metadata']['name']='custom-path'
    existing['spec']['volumes']=[{'name':'custom','emptyDir':{}}]
    existing['spec']['containers'][0]['volumeMounts']=[{'name':'custom','mountPath':'/var/run/secrets/eks.amazonaws.com/serviceaccount/'}]
    saved=create(admin,server,existing)
    assert not any(v['name']=='aws-iam-token' for v in saved['spec']['volumes'])
    assert any(v['name']=='custom' and v['mountPath'].endswith('/serviceaccount/') for v in saved['spec']['containers'][0]['volumeMounts'])

    api.delete_cluster(name='app');wait(api,'DELETED')


def test_admission_checkpoint_port_conflict_and_foreign_webhook(runtime,emulator,tmp_path):
    import subprocess
    from test_eks import docker
    process,endpoint,database,owner=runtime
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_admission_ready BEFORE UPDATE OF document ON eks_clusters WHEN json_extract(NEW.document,'$.status')='ACTIVE' BEGIN SELECT RAISE(FAIL,'injected admission completion failure'); END")
    api=client(endpoint);api.create_cluster(**network(endpoint))
    def checkpoint():
        with sqlite3.connect(database) as db:
            row=db.execute("SELECT internal FROM eks_clusters").fetchone()
        value=json.loads(row[0])
        return value['admission'] if value.get('kubeconfig') and 'injected admission completion failure' in (tmp_path/'server.log').read_text() else None
    original=eventually(checkpoint)
    assert api.describe_cluster(name='app')['cluster']['status']=='CREATING'
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_admission_ready')
    wait(api,'ACTIVE');admin,server=kubernetes(endpoint,tmp_path)
    create_account(admin,server,'app');annotate(admin,server,'arn:aws:iam::000000000000:role/test')
    resource=server+'/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations/aws-emulated-pod-identity'
    response=admin.get(resource,timeout=15);response.raise_for_status();before=response.json()['webhooks']
    # A resource whose ownership was changed must not be overwritten by reconciliation.
    response=admin.patch(resource,headers={'Content-Type':'application/merge-patch+json'},json={'metadata':{'labels':{'aws-emulated.eks.id':'foreign'}}},timeout=15);response.raise_for_status()
    eventually(lambda:any('owned by another' in x['message'] for x in api.describe_cluster(name='app')['cluster']['health']['issues']))
    assert admin.get(resource,timeout=15).json()['metadata']['labels']['aws-emulated.eks.id']=='foreign'
    response=admin.delete(resource,timeout=15);response.raise_for_status()
    eventually(lambda:not api.describe_cluster(name='app')['cluster']['health']['issues'])
    assert admin.get(resource,timeout=15).json()['webhooks']==before
    containers=docker('ps','-q','--filter','label=aws-emulated.eks.owner='+owner).split()
    control=next(c for c in containers if not json.loads(docker('inspect',c))[0]['Name'].endswith('-forward'))
    process.kill();process.wait(timeout=15)
    occupied=socket.socket();occupied.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1);occupied.bind(('0.0.0.0',original['port']));occupied.listen()
    try:
        start(emulator)
        eventually(lambda:any('Cannot bind EKS admission' in x['message'] for x in api.describe_cluster(name='app')['cluster']['health']['issues']))
        result=subprocess.run([os.environ['AWS_MOCK_DOCKER'],'exec',control,'/bin/kubectl','--kubeconfig','/etc/rancher/k3s/k3s.yaml','run','unavailable','--image=public.ecr.aws/docker/library/busybox:1.37','--restart=Never','--overrides='+json.dumps({'spec':{'serviceAccountName':'app','nodeSelector':{'absent':'node'}}})],text=True,capture_output=True,timeout=30)
        assert result.returncode==0,result.stdout+result.stderr
        created=json.loads(docker('exec',control,'/bin/kubectl','--kubeconfig','/etc/rancher/k3s/k3s.yaml','get','pod','unavailable','-o','json'))
        assert 'env' not in created['spec']['containers'][0]
    finally:occupied.close()
    eventually(lambda:not api.describe_cluster(name='app')['cluster']['health']['issues'])
    assert admin.get(resource,timeout=15).json()['webhooks']==before
    with sqlite3.connect(database) as db:assert json.loads(db.execute("SELECT json_extract(internal,'$.admission') FROM eks_clusters").fetchone()[0])==original
    pod=workload('recovered','print("not scheduled")');pod['spec']['nodeSelector']={'absent':'node'}
    assert any(e['name']=='AWS_ROLE_ARN' for e in create(admin,server,pod)['spec']['containers'][0]['env'])
    api.delete_cluster(name='app');wait(api,'DELETED')


def test_upgrade_adds_injection_without_replacing_existing_pods(runtime,emulator,tmp_path):
    from test_eks import docker
    old=os.environ.get('AWS_MOCK_EKS_PRE_ADMISSION_BINARY')
    if not old:pytest.skip('Set AWS_MOCK_EKS_PRE_ADMISSION_BINARY to the preceding committed build')
    process,endpoint,_,owner=runtime
    process.kill();process.wait(timeout=15);process,_,_=emulator(executable=old)
    api=client(endpoint);api.create_cluster(**network(endpoint));active=wait(api,'ACTIVE')
    admin,server=kubernetes(endpoint,tmp_path);create_account(admin,server,'app')
    _,_,role=setup_role(endpoint,active['identity']['oidc']['issuer']);annotate(admin,server,role)
    pod=workload('before-upgrade','print("not scheduled")');pod['spec']['nodeSelector']={'absent':'node'}
    before=create(admin,server,pod);assert 'env' not in before['spec']['containers'][0]
    containers=set(docker('ps','-q','--filter','label=aws-emulated.eks.owner='+owner).split())
    process.kill();process.wait(timeout=15);start(emulator)
    path=server+'/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations/aws-emulated-pod-identity'
    eventually(lambda:admin.get(path,timeout=15).status_code==200 and not api.describe_cluster(name='app')['cluster']['health']['issues'])
    previous=admin.get(server+'/api/v1/namespaces/default/pods/before-upgrade',timeout=15).json()
    assert previous['metadata']['uid']==before['metadata']['uid'] and previous['spec']==before['spec']
    assert set(docker('ps','-q','--filter','label=aws-emulated.eks.owner='+owner).split())==containers
    pod['metadata']['name']='after-upgrade'
    assert any(e['name']=='AWS_ROLE_ARN' and e['value']==role for e in create(admin,server,pod)['spec']['containers'][0]['env'])
    api.delete_cluster(name='app');wait(api,'DELETED')
