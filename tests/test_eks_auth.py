import base64
import datetime
import json
import sqlite3
import time
from unittest.mock import patch

import boto3
import pytest
import requests
from botocore.auth import SigV4QueryAuth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.credentials import Credentials
from botocore.exceptions import ClientError
from test_eks import client, runtime, network, wait, kubernetes, start


def token(cluster='app', credentials=None, endpoint='https://sts.us-east-1.amazonaws.com', region='us-east-1', age=0, expires=60):
    credentials = credentials or {'AccessKeyId':'000000000000','SecretAccessKey':'test'}
    request = AWSRequest(method='GET', url=endpoint+'/?Action=GetCallerIdentity&Version=2011-06-15', headers={'x-k8s-aws-id':cluster})
    signer = SigV4QueryAuth(Credentials(credentials['AccessKeyId'],credentials['SecretAccessKey'],credentials.get('SessionToken')),'sts',region,expires=expires)
    date = datetime.datetime.now(datetime.timezone.utc)-datetime.timedelta(seconds=age)
    with patch('botocore.auth.get_current_datetime',return_value=date): signer.add_auth(request)
    return 'k8s-aws-v1.'+base64.urlsafe_b64encode(request.url.encode()).decode().rstrip('=')


def session_client(endpoint, service, credentials):
    return boto3.client(service,endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id=credentials['AccessKeyId'],aws_secret_access_key=credentials['SecretAccessKey'],aws_session_token=credentials.get('SessionToken'),config=Config(retries={'max_attempts':0}))


def test_eks_resolves_issued_control_plane_credentials(emulator):
    _, endpoint, database = start(emulator, '--docker', '/nonexistent/eks-auth-test')
    iam = client(endpoint,'iam')
    user = iam.create_user(UserName='creator')['User']
    credentials = iam.create_access_key(UserName='creator')['AccessKey']
    request = network(endpoint)
    api = session_client(endpoint,'eks',credentials)
    api.create_cluster(**request)
    with sqlite3.connect(database) as db:
        creator = json.loads(db.execute("SELECT json_extract(internal,'$.creator') FROM eks_clusters").fetchone()[0])
    assert creator['arn'] == user['Arn'] and creator['id'] == user['UserId']
    iam.update_access_key(UserName='creator',AccessKeyId=credentials['AccessKeyId'],Status='Inactive')
    with pytest.raises(ClientError) as error: api.describe_cluster(name='app')
    assert error.value.response['Error']['Code'] == 'InvalidClientTokenId'


def test_signed_tokens_configmap_rbac_and_session_revocation(runtime, emulator, tmp_path):
    process, endpoint, database, _ = runtime
    api = client(endpoint); api.create_cluster(**network(endpoint)); wait(api,'ACTIVE')
    admin, server = kubernetes(endpoint,tmp_path)
    bearer = requests.Session(); bearer.trust_env = False; bearer.verify = admin.verify
    def call(method, path, value=None, credential=None):
        return bearer.request(method,server+path,headers={'Authorization':'Bearer '+(credential or token())},json=value,timeout=20)
    path = '/api/v1/namespaces/default/configmaps'
    def eventually_denied(value):
        deadline = time.monotonic()+20
        while time.monotonic() < deadline:
            response = call('GET',path,credential=value)
            if response.status_code == 401: return
            time.sleep(.2)
        raise AssertionError(response.text)
    with sqlite3.connect(database) as db:
        internal = json.loads(db.execute('SELECT internal FROM eks_clusters').fetchone()[0])
    review = requests.post(endpoint+'/_aws/eks/auth/'+internal['id']+'/'+internal['authSecret'],json={'apiVersion':'authentication.k8s.io/v1','kind':'TokenReview','spec':{'token':token()}},timeout=10)
    assert review.status_code == 200 and review.json()['status']['authenticated'], review.text
    for value in [token(),token(endpoint=endpoint),token(age=120),token(region='us-west-2',endpoint='https://sts.us-west-2.amazonaws.com')]:
        response = call('GET',path,credential=value); assert response.status_code == 200, response.text
    invalid = [token(cluster='wrong'),token(age=901),token(age=-601),token(expires=901),token(credentials={'AccessKeyId':'000000000000','SecretAccessKey':'wrong'}),token(credentials={'AccessKeyId':'111111111111','SecretAccessKey':'test'}),token(endpoint='https://example.invalid')]
    raw = base64.urlsafe_b64decode(token().split('.',1)[1]+'===').decode()
    for text in [raw+'&Action=GetCallerIdentity',raw.replace('X-Amz-Signature=', 'X-Amz-Signature=f'),raw.replace('GetCallerIdentity','AssumeRole'),raw.replace('sts.us-east-1.amazonaws.com','sts.us-east-1.amazonaws.com.evil.invalid'),raw.replace('https://','http://')]:
        invalid.append('k8s-aws-v1.'+base64.urlsafe_b64encode(text.encode()).decode().rstrip('='))
    for value in invalid:
        response = call('GET',path,credential=value); assert response.status_code == 401, (value[:20],response.status_code,response.text)
    response = call('POST',path,{'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'creator-token'},'data':{'proof':'signed-creator'}})
    assert response.status_code == 201, response.text
    assert admin.get(server+path+'/creator-token',timeout=15).json()['data']['proof'] == 'signed-creator'
    iam = client(endpoint,'iam')
    user = iam.create_user(UserName='reader')['User']
    credentials = iam.create_access_key(UserName='reader')['AccessKey']; user_token = token(credentials=credentials)
    assert call('GET',path,credential=user_token).status_code == 401
    mapping = {'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'aws-auth','namespace':'kube-system'},'data':{'mapUsers':json.dumps([{'userarn':user['Arn'],'username':'reader','groups':['development-readers']}])}}
    response = admin.post(server+'/api/v1/namespaces/kube-system/configmaps',json=mapping,timeout=15); assert response.status_code == 201, response.text
    assert call('GET',path,credential=user_token).status_code == 403  # authenticated, no RBAC grant yet
    binding = {'apiVersion':'rbac.authorization.k8s.io/v1','kind':'RoleBinding','metadata':{'name':'readers','namespace':'default'},'roleRef':{'apiGroup':'rbac.authorization.k8s.io','kind':'ClusterRole','name':'view'},'subjects':[{'kind':'Group','apiGroup':'rbac.authorization.k8s.io','name':'development-readers'}]}
    response = admin.post(server+'/apis/rbac.authorization.k8s.io/v1/namespaces/default/rolebindings',json=binding,timeout=15); assert response.status_code == 201,response.text
    deadline = time.monotonic()+20
    while time.monotonic() < deadline:
        response = call('GET',path,credential=user_token)
        if response.status_code == 200: break
        time.sleep(.1)
    assert response.status_code == 200,response.text
    assert call('POST',path,{'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'denied'}},user_token).status_code == 403
    assert call('GET','/api/v1/namespaces/kube-system/configmaps',credential=user_token).status_code == 403
    # Kubernetes caches successful authentication for ten seconds, independently
    # of the disabled webhook cache; the same token must then be rejected.
    iam.update_access_key(UserName='reader',AccessKeyId=credentials['AccessKeyId'],Status='Inactive')
    eventually_denied(user_token)
    iam.update_access_key(UserName='reader',AccessKeyId=credentials['AccessKeyId'],Status='Active')
    assert call('GET',path,credential=user_token).status_code == 200
    role = iam.create_role(RoleName='developer',Path='/teams/',AssumeRolePolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'AWS':'arn:aws:iam::000000000000:root'},'Action':'sts:AssumeRole'}]}))['Role']
    assumed = client(endpoint,'sts').assume_role(RoleArn=role['Arn'],RoleSessionName='dev@example')['Credentials']
    role_token = token(credentials=assumed)
    response = admin.get(server+'/api/v1/namespaces/kube-system/configmaps/aws-auth',timeout=15); mapping = response.json()
    mapping['data']['mapRoles'] = json.dumps([{'rolearn':role['Arn'],'username':'developer:{{SessionName}}','groups':['development-readers']}])
    response = admin.put(server+'/api/v1/namespaces/kube-system/configmaps/aws-auth',json=mapping,timeout=15); assert response.status_code == 200,response.text
    response = call('GET',path,credential=role_token); assert response.status_code == 200,response.text
    response = call('POST','/apis/authentication.k8s.io/v1/selfsubjectreviews',{'apiVersion':'authentication.k8s.io/v1','kind':'SelfSubjectReview'},role_token)
    assert response.status_code == 201,response.text
    assert response.json()['status']['userInfo']['username'] == 'developer:dev-example'
    assert call('GET',path,credential=token(credentials=dict(assumed,SessionToken='wrong'))).status_code == 401
    process.kill(); process.wait(timeout=15); start(emulator)
    deadline = time.monotonic()+60
    while time.monotonic() < deadline:
        try:
            response = call('GET',path,credential=role_token)
            if response.status_code == 200: break
        except requests.RequestException: pass
        time.sleep(.5)
    else: raise AssertionError('Bearer authentication did not survive restart')
    with sqlite3.connect(database) as db:
        db.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?",[time.time()-1,assumed['AccessKeyId']])
    eventually_denied(role_token)
    admin.delete(server+'/api/v1/namespaces/kube-system/configmaps/aws-auth',timeout=15).raise_for_status()
    eventually_denied(user_token)
    assert call('GET',path).status_code == 200
    api.delete_cluster(name='app'); wait(api,'DELETED')


def test_upgrade_pre_auth_cluster_retains_kubernetes_data(runtime, emulator, tmp_path):
    import os
    legacy = os.environ.get('AWS_MOCK_EKS_LEGACY_BINARY')
    if not legacy: pytest.skip('Set AWS_MOCK_EKS_LEGACY_BINARY to the executable from 1230130')
    process, _, _, _ = runtime
    process.kill(); process.wait(timeout=15)
    process, endpoint, database = emulator(executable=legacy)
    api = client(endpoint); api.create_cluster(**network(endpoint)); before = wait(api,'ACTIVE')
    admin, server = kubernetes(endpoint,tmp_path)
    path = server+'/api/v1/namespaces/default/configmaps/upgrade'
    response = admin.post(server+'/api/v1/namespaces/default/configmaps',json={'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'upgrade'},'data':{'message':'preserved'}},timeout=15)
    assert response.status_code == 201,response.text
    uid = response.json()['metadata']['uid']
    with sqlite3.connect(database) as db: assert 'authSecret' not in json.loads(db.execute('SELECT internal FROM eks_clusters').fetchone()[0])
    process.kill(); process.wait(timeout=15); start(emulator)
    bearer = requests.Session(); bearer.trust_env = False; bearer.verify = admin.verify; bearer.headers['Authorization'] = 'Bearer '+token(endpoint=endpoint)
    deadline = time.monotonic()+180
    while time.monotonic() < deadline:
        try:
            response = bearer.get(path,timeout=10)
            if response.status_code == 200: break
        except requests.RequestException: pass
        time.sleep(.5)
    else: raise AssertionError('Pre-auth cluster did not recover with bearer authentication')
    assert response.json()['metadata']['uid'] == uid
    assert api.describe_cluster(name='app')['cluster']['certificateAuthority'] == before['certificateAuthority']
    assert admin.get(path,timeout=15).json()['data'] == {'message':'preserved'}
    api.delete_cluster(name='app'); wait(api,'DELETED')


def test_role_creator_identity_cannot_be_inherited_by_recreated_role(runtime, tmp_path):
    _, endpoint, _, _ = runtime
    iam = client(endpoint,'iam'); sts = client(endpoint,'sts')
    trust = json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'AWS':'arn:aws:iam::000000000000:root'},'Action':'sts:AssumeRole'}]})
    role = iam.create_role(RoleName='cluster-creator',Path='/platform/',AssumeRolePolicyDocument=trust)['Role']
    credentials = sts.assume_role(RoleArn=role['Arn'],RoleSessionName='creator')['Credentials']
    session_client(endpoint,'eks',credentials).create_cluster(**network(endpoint))
    api = client(endpoint); wait(api,'ACTIVE')
    admin, server = kubernetes(endpoint,tmp_path)
    bearer = requests.Session(); bearer.trust_env = False; bearer.verify = admin.verify
    path = server+'/api/v1/namespaces/default/configmaps'
    response = bearer.get(path,headers={'Authorization':'Bearer '+token(credentials=credentials)},timeout=15)
    assert response.status_code == 200,response.text
    assert bearer.get(path,headers={'Authorization':'Bearer '+token()},timeout=15).status_code == 401
    iam.delete_role(RoleName='cluster-creator')
    replacement = iam.create_role(RoleName='cluster-creator',Path='/platform/',AssumeRolePolicyDocument=trust)['Role']
    assert replacement['Arn'] == role['Arn'] and replacement['RoleId'] != role['RoleId']
    credentials = sts.assume_role(RoleArn=replacement['Arn'],RoleSessionName='creator')['Credentials']
    assert bearer.get(path,headers={'Authorization':'Bearer '+token(credentials=credentials)},timeout=15).status_code == 401
    api.delete_cluster(name='app'); wait(api,'DELETED')


def test_bootstrap_disabled_and_account_mapping_preserve_rbac(runtime, tmp_path):
    _, endpoint, _, _ = runtime
    api = client(endpoint)
    api.create_cluster(**network(endpoint),accessConfig={'authenticationMode':'CONFIG_MAP','bootstrapClusterCreatorAdminPermissions':False})
    wait(api,'ACTIVE'); admin, server = kubernetes(endpoint,tmp_path)
    bearer = requests.Session(); bearer.trust_env = False; bearer.verify = admin.verify
    path = server+'/api/v1/namespaces/default/configmaps'
    assert bearer.get(path,headers={'Authorization':'Bearer '+token()},timeout=15).status_code == 401
    foreign = token(credentials={'AccessKeyId':'111111111111','SecretAccessKey':'test'})
    mapping = {'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'aws-auth','namespace':'kube-system'},'data':{'mapAccounts':json.dumps(['111111111111'])}}
    admin.post(server+'/api/v1/namespaces/kube-system/configmaps',json=mapping,timeout=15).raise_for_status()
    bearer.headers['Authorization'] = 'Bearer '+foreign
    assert bearer.get(path,timeout=15).status_code == 403
    binding = {'apiVersion':'rbac.authorization.k8s.io/v1','kind':'RoleBinding','metadata':{'name':'account-reader','namespace':'default'},'roleRef':{'apiGroup':'rbac.authorization.k8s.io','kind':'ClusterRole','name':'view'},'subjects':[{'kind':'User','apiGroup':'rbac.authorization.k8s.io','name':'arn:aws:iam::111111111111:root'}]}
    admin.post(server+'/apis/rbac.authorization.k8s.io/v1/namespaces/default/rolebindings',json=binding,timeout=15).raise_for_status()
    deadline = time.monotonic()+20
    while time.monotonic() < deadline:
        response = bearer.get(path,timeout=15)
        if response.status_code == 200: break
        time.sleep(.2)
    assert response.status_code == 200,response.text
    assert bearer.get(server+'/api/v1/namespaces/kube-system/configmaps',timeout=15).status_code == 403
    assert bearer.get(path,headers={'Authorization':'Bearer '+token()},timeout=15).status_code == 401
    api.delete_cluster(name='app'); wait(api,'DELETED')
