import base64
import json
import os
import sqlite3

import pytest
import requests
from botocore.exceptions import ClientError
from test_eks import client, runtime, network, wait, kubernetes, start
from test_eks_auth import session_client
from test_eks_nodegroups import eventually


def token(admin, server, account='app', audience='sts.amazonaws.com'):
    response = admin.post(server+'/api/v1/namespaces/default/serviceaccounts/'+account+'/token', json={'apiVersion':'authentication.k8s.io/v1','kind':'TokenRequest','spec':{'audiences':[audience],'expirationSeconds':3600}}, timeout=15)
    response.raise_for_status()
    return response.json()['status']['token']


def create_account(admin, server, name):
    response = admin.post(server+'/api/v1/namespaces/default/serviceaccounts', json={'apiVersion':'v1','kind':'ServiceAccount','metadata':{'name':name}}, timeout=15)
    response.raise_for_status()


def setup_role(endpoint, issuer):
    iam = client(endpoint,'iam')
    provider = iam.create_open_id_connect_provider(Url=issuer,ClientIDList=['sts.amazonaws.com'])['OpenIDConnectProviderArn']
    prefix = issuer.split('://',1)[1]
    policy = {'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'Federated':provider},'Action':'sts:AssumeRoleWithWebIdentity','Condition':{'StringEquals':{prefix+':aud':'sts.amazonaws.com',prefix+':sub':'system:serviceaccount:default:app'}}}]}
    role = iam.create_role(RoleName='pod-role',AssumeRolePolicyDocument=json.dumps(policy))['Role']['Arn']
    return iam, provider, role


def assume(endpoint, role, jwt):
    return client(endpoint,'sts').assume_role_with_web_identity(RoleArn=role,RoleSessionName='pod-session',WebIdentityToken=jwt)


def test_real_service_account_oidc_federation_and_restart(runtime, emulator, tmp_path):
    process, endpoint, database, _ = runtime
    api = client(endpoint); api.create_cluster(**network(endpoint)); active = wait(api,'ACTIVE')
    admin, server = kubernetes(endpoint,tmp_path)
    issuer = active['identity']['oidc']['issuer']
    assert issuer == server
    public = requests.Session(); public.trust_env=False; public.verify=admin.verify
    def discovery():
        response = public.get(issuer+'/.well-known/openid-configuration',timeout=10)
        return response.json() if response.status_code==200 else None
    document = eventually(discovery)
    assert document['issuer']==issuer
    keys = public.get(document['jwks_uri'],timeout=10); keys.raise_for_status()
    assert keys.json()['keys'] and all('d' not in key for key in keys.json()['keys'])
    assert public.get(server+'/api/v1/pods',timeout=10).status_code==401
    for name in ['app','other']:create_account(admin,server,name)
    jwt = token(admin,server)
    claims = json.loads(base64.urlsafe_b64decode(jwt.split('.')[1]+'=='))
    assert claims['iss']==issuer and claims['aud']==['sts.amazonaws.com']
    iam, provider, role = setup_role(endpoint,issuer)
    result = assume(endpoint,role,jwt)
    assert result['SubjectFromWebIdentityToken']=='system:serviceaccount:default:app'
    assert result['Audience']=='sts.amazonaws.com'
    assert session_client(endpoint,'sts',result['Credentials']).get_caller_identity()['Arn']=='arn:aws:sts::000000000000:assumed-role/pod-role/pod-session'
    with sqlite3.connect(database) as db: before=db.execute('SELECT COUNT(*) FROM local_credentials').fetchone()[0]
    signature=jwt.split('.')[2];parts=jwt.split('.');parts[2]=('A' if signature[0]!='A' else 'B')+signature[1:]
    for invalid,code in [(token(admin,server,'other'),'AccessDenied'),(token(admin,server,audience='wrong'),'InvalidIdentityToken'),('.'.join(parts),'InvalidIdentityToken')]:
        with pytest.raises(ClientError) as error:assume(endpoint,role,invalid)
        assert error.value.response['Error']['Code']==code,error.value
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM local_credentials').fetchone()[0]==before
    process.kill();process.wait(timeout=15);start(emulator)
    assert api.describe_cluster(name='app')['cluster']['identity']['oidc']['issuer']==issuer
    assert assume(endpoint,role,jwt)['Provider']==issuer
    iam.delete_open_id_connect_provider(OpenIDConnectProviderArn=provider)
    with pytest.raises(ClientError):assume(endpoint,role,jwt)
    api.delete_cluster(name='app');wait(api,'DELETED')


def test_upgrade_keeps_legacy_service_account_tokens(runtime, emulator, tmp_path):
    old = os.environ.get('AWS_MOCK_EKS_PRE_OIDC_BINARY')
    if not old:pytest.skip('Set AWS_MOCK_EKS_PRE_OIDC_BINARY to the preceding committed build')
    process, endpoint, _, _ = runtime
    process.kill();process.wait(timeout=15)
    process, _, _ = emulator(executable=old)
    api = client(endpoint);api.create_cluster(**network(endpoint));wait(api,'ACTIVE')
    admin, server = kubernetes(endpoint,tmp_path)
    create_account(admin,server,'app')
    legacy = token(admin,server,audience='https://kubernetes.default.svc.cluster.local')
    original = json.loads(base64.urlsafe_b64decode(legacy.split('.')[1]+'=='))
    assert original['iss']=='https://kubernetes.default.svc.cluster.local'
    process.kill();process.wait(timeout=15);start(emulator)
    def upgraded():
        cluster=api.describe_cluster(name='app')['cluster']
        return cluster if cluster.get('identity',{}).get('oidc',{}).get('issuer')==server else None
    eventually(upgraded)
    response=admin.post(server+'/apis/authentication.k8s.io/v1/tokenreviews',json={'apiVersion':'authentication.k8s.io/v1','kind':'TokenReview','spec':{'token':legacy}},timeout=15)
    response.raise_for_status();assert response.json()['status']['authenticated']
    assert response.json()['status']['user']['username']=='system:serviceaccount:default:app'
    iam, provider, role=setup_role(endpoint,server)
    assert assume(endpoint,role,token(admin,server))['Provider']==server
    api.delete_cluster(name='app');wait(api,'DELETED')


def test_sts_verifies_cluster_keys_without_eks_module(runtime, emulator, tmp_path):
    omitted = os.environ.get('AWS_MOCK_EKS_STS_BINARY')
    if not omitted:pytest.skip('Set AWS_MOCK_EKS_STS_BINARY to a cli,sts build')
    process, endpoint, _, _ = runtime
    api=client(endpoint);api.create_cluster(**network(endpoint));active=wait(api,'ACTIVE')
    admin, server=kubernetes(endpoint,tmp_path);create_account(admin,server,'app')
    _, _, role=setup_role(endpoint,active['identity']['oidc']['issuer'])
    jwt=token(admin,server)
    process.kill();process.wait(timeout=15)
    process, _, _=emulator(executable=omitted)
    assert assume(endpoint,role,jwt)['Provider']==server
    with pytest.raises(ClientError) as error:api.describe_cluster(name='app')
    assert error.value.response['Error']['Code']=='InvalidAction'
    process.kill();process.wait(timeout=15);start(emulator)
    assert assume(endpoint,role,jwt)['Provider']==server
    api.delete_cluster(name='app')
    with pytest.raises(ClientError):assume(endpoint,role,jwt)
    wait(api,'DELETED')


def projected_token(admin, server):
    pod={'apiVersion':'v1','kind':'Pod','metadata':{'name':'projected-identity'},'spec':{
        'serviceAccountName':'app','restartPolicy':'Never','terminationGracePeriodSeconds':1,
        'volumes':[{'name':'identity','projected':{'sources':[{'serviceAccountToken':{'audience':'sts.amazonaws.com','expirationSeconds':3600,'path':'token'}}]}}],
        'containers':[{'name':'app','image':'public.ecr.aws/docker/library/busybox:1.37','command':['cat','/identity/token'],'volumeMounts':[{'name':'identity','mountPath':'/identity','readOnly':True}]}]}}
    response=admin.post(server+'/api/v1/namespaces/default/pods',json=pod,timeout=15);response.raise_for_status()
    uid=response.json()['metadata']['uid']
    def complete():
        response=admin.get(server+'/api/v1/namespaces/default/pods/projected-identity',timeout=15);response.raise_for_status()
        value=response.json();assert value['status']['phase']!='Failed',value
        return value['status']['phase']=='Succeeded'
    eventually(complete)
    response=admin.get(server+'/api/v1/namespaces/default/pods/projected-identity/log',timeout=15);response.raise_for_status()
    jwt=response.text.strip();claims=json.loads(base64.urlsafe_b64decode(jwt.split('.')[1]+'=='))
    assert claims['kubernetes.io']['pod']['uid']==uid
    return jwt
