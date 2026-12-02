"""Actual Kubernetes authorization through independent IAM and STS processes."""
import json
import os
import sqlite3

import requests
from test_discovered_logs import services
from test_eks import runtime, start, client, network, wait, kubernetes
from test_eks_auth import token, session_client
from test_eks_nodegroups import eventually
from test_sts import trust


def test_real_kubernetes_role_creator_reader_rbac_revocation_and_restarts(runtime, emulator, services, tmp_path):
    process, endpoint, db, _ = runtime
    iam_process, iam_endpoint, _ = services('iam')
    sts_process, sts_endpoint, _ = services('sts')
    process.kill(); process.wait(timeout=15)
    process, _, _ = start(emulator, '--service-endpoints', str(tmp_path/'endpoints.json'))
    iam=client(iam_endpoint,'iam');sts=client(sts_endpoint,'sts');eks=client(endpoint)
    role=iam.create_role(RoleName='cluster-creator',Path='/teams/',AssumeRolePolicyDocument=json.dumps(trust()))['Role']
    first=sts.assume_role(RoleArn=role['Arn'],RoleSessionName='first')['Credentials']
    creator=session_client(endpoint,'eks',first)
    creator.create_cluster(**network(endpoint),accessConfig={'authenticationMode':'API'})
    wait(eks,'ACTIVE',timeout=600)
    admin,server=kubernetes(endpoint,tmp_path)
    bearer=requests.Session();bearer.trust_env=False;bearer.verify=admin.verify
    def call(credentials,method,path,value=None):
        return bearer.request(method,server+path,headers={'Authorization':'Bearer '+token(credentials=credentials)},json=value,timeout=15)
    path='/api/v1/namespaces/default/configmaps'
    response=call(first,'POST',path,{'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'independent'},'data':{'proof':'separate-identity'}})
    assert response.status_code==201,response.text
    second=sts.assume_role(RoleArn=role['Arn'],RoleSessionName='second')['Credentials']
    assert call(second,'GET',path+'/independent').json()['data']=={'proof':'separate-identity'}
    user=iam.create_user(UserName='reader',Path='/teams/')['User'];key=iam.create_access_key(UserName='reader')['AccessKey']
    eks.create_access_entry(clusterName='app',principalArn=user['Arn'])
    eks.associate_access_policy(clusterName='app',principalArn=user['Arn'],policyArn='arn:aws:eks::aws:cluster-access-policy/AmazonEKSViewPolicy',accessScope={'type':'namespace','namespaces':['default']})
    eventually(lambda:call(key,'GET',path).status_code==200)
    assert call(key,'GET','/api/v1/namespaces/kube-system/configmaps').status_code==403
    assert call(key,'POST',path,{'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'denied'}}).status_code==403
    # Native Kubernetes has its own short authentication cache; require revocation
    # after it expires rather than treating a cached success as a fresh exchange.
    iam.update_access_key(UserName='reader',AccessKeyId=key['AccessKeyId'],Status='Inactive')
    eventually(lambda:call(key,'GET',path).status_code==401,timeout=30)
    iam.update_access_key(UserName='reader',AccessKeyId=key['AccessKeyId'],Status='Active')
    eventually(lambda:call(key,'GET',path).status_code==200)
    iam_process.kill();iam_process.wait(timeout=10)
    eventually(lambda:call(key,'GET',path).status_code==401,timeout=30)
    services('iam')
    eventually(lambda:call(key,'GET',path).status_code==200)
    sts_process.kill();sts_process.wait(timeout=10)
    eventually(lambda:call(second,'GET',path).status_code==401,timeout=30)
    services('sts')
    eventually(lambda:call(second,'GET',path).status_code==200)
    process.kill();process.wait(timeout=15);start(emulator)
    eventually(lambda:admin.get(server+'/readyz',timeout=10).status_code==200)
    eventually(lambda:call(second,'GET',path).status_code==200)
    eventually(lambda:call(key,'GET',path).status_code==200)
    with sqlite3.connect(db) as sql:
        assert not sql.execute("SELECT name FROM sqlite_master WHERE name IN ('iam_resources','local_credentials')").fetchall()
    assert call(second,'GET',path+'/independent').json()['data']=={'proof':'separate-identity'}
    eks.delete_access_entry(clusterName='app',principalArn=user['Arn'])
    eventually(lambda:call(key,'GET',path).status_code==401,timeout=30)
    eks.delete_cluster(name='app');wait(eks,'DELETED')
