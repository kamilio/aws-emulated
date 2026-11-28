import json
import os
import sqlite3
import time

import requests
from test_eks import client, runtime, network, wait, kubernetes, start, rejects, docker
from test_eks_auth import token


def test_access_entries_policies_native_permissions_and_recovery(runtime, emulator, tmp_path):
    process, endpoint, database, _ = runtime
    api = client(endpoint); iam = client(endpoint, 'iam')
    request = network(endpoint)
    api.create_cluster(**request, accessConfig={'authenticationMode':'API_AND_CONFIG_MAP'})
    wait(api, 'ACTIVE')
    admin, server = kubernetes(endpoint, tmp_path)
    bearer = requests.Session(); bearer.trust_env = False; bearer.verify = admin.verify
    def call(method, path, credentials=None, value=None):
        return bearer.request(method, server+path, headers={'Authorization':'Bearer '+token(credentials=credentials)}, json=value, timeout=20)
    def expect(code, method, path, credentials=None, value=None):
        deadline = time.monotonic()+20
        while time.monotonic() < deadline:
            try: response = call(method, path, credentials, value)
            except requests.ConnectionError:
                if method != 'GET' or time.monotonic() >= deadline: raise
                time.sleep(.2); continue
            if response.status_code == code: return response
            if method != 'GET': break
            time.sleep(.2)
        raise AssertionError((code,response.status_code,response.text))
    def namespace(name):
        response = admin.post(server+'/api/v1/namespaces',json={'apiVersion':'v1','kind':'Namespace','metadata':{'name':name}},timeout=15)
        assert response.status_code == 201, response.text
    def policy(name): return 'arn:aws:eks::aws:cluster-access-policy/AmazonEKS'+name+'Policy'
    root = 'arn:aws:iam::000000000000:root'
    assert api.list_access_entries(clusterName='app')['accessEntries'] == [root]
    assert api.list_associated_access_policies(clusterName='app', principalArn=root)['associatedAccessPolicies'][0]['policyArn'] == policy('ClusterAdmin')
    expect(200,'GET','/api/v1/nodes')  # bootstrap uses the policy authorizer, not system:masters
    expect(200,'GET','/metrics')
    policies = list(api.get_paginator('list_access_policies').paginate(PaginationConfig={'PageSize':2}))
    assert sum(len(p['accessPolicies']) for p in policies) == 5
    user = iam.create_user(UserName='reader',Path='/people/')['User']
    key = iam.create_access_key(UserName='reader')['AccessKey']
    arguments = {'clusterName':'app','principalArn':user['Arn']}
    for extra in [{'username':'system:masters'}, {'username':'bad{{SessionName}}'}, {'kubernetesGroups':['system:masters']}]:
        rejects(api.create_access_entry,**arguments,**extra)
    rejects(api.create_access_entry,clusterName='app',principalArn='arn:aws:iam::000000000000:user/absent')
    rejects(api.create_access_entry,'NotImplemented',**arguments,type='EC2_LINUX')
    entry = api.create_access_entry(**arguments,clientRequestToken='reader-token',tags={'stage':'initial'})['accessEntry']
    assert api.create_access_entry(**arguments,clientRequestToken='reader-token',tags={'stage':'initial'})['accessEntry'] == entry
    rejects(api.create_access_entry,**arguments,clientRequestToken='reader-token',tags={'stage':'changed'})
    rejects(api.create_access_entry,'ResourceInUseException',**arguments)
    api.tag_resource(resourceArn=entry['accessEntryArn'],tags={'other':'kept'})
    api.untag_resource(resourceArn=entry['accessEntryArn'],tagKeys=['stage'])
    assert api.list_tags_for_resource(resourceArn=entry['accessEntryArn'])['tags'] == {'other':'kept'}
    for foreign in [client(endpoint,account='111111111111'),client(endpoint,region='eu-west-1')]:
        rejects(foreign.describe_access_entry,'ResourceNotFoundException',**arguments)
        rejects(foreign.list_tags_for_resource,'ResourceNotFoundException',resourceArn=entry['accessEntryArn'])
    page = api.list_access_entries(clusterName='app',maxResults=1)
    assert len(api.list_access_entries(clusterName='app',maxResults=1,nextToken=page['nextToken'])['accessEntries']) == 1
    rejects(api.list_access_entries,clusterName='app',nextToken=page['nextToken'],associatedPolicyArn=policy('View'))
    # An API entry overrides an aws-auth mapping for the same principal.
    mapping = {'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'aws-auth'},'data':{'mapUsers':json.dumps([{'userarn':user['Arn'],'username':'legacy-reader','groups':['system:masters']}])}}
    admin.post(server+'/api/v1/namespaces/kube-system/configmaps',json=mapping,timeout=15).raise_for_status()
    expect(403,'GET','/api/v1/nodes',key)
    namespace('dev-one'); namespace('production')
    scope = {'type':'namespace','namespaces':['dev-*']}
    associated = api.associate_access_policy(**arguments,policyArn=policy('View'),accessScope=scope)['associatedAccessPolicy']
    assert associated['accessScope'] == scope
    assert api.list_access_entries(clusterName='app',associatedPolicyArn=policy('View'))['accessEntries'] == [user['Arn']]
    path = '/api/v1/namespaces/dev-one/configmaps'
    expect(200,'GET',path,key)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_access BEFORE UPDATE ON eks_access_entries BEGIN SELECT RAISE(FAIL,'injected access write failure'); END")
    try:
        rejects(api.associate_access_policy,'InternalError',**arguments,policyArn=policy('ClusterAdmin'),accessScope={'type':'cluster'})
    finally:
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_access')
    expect(403,'GET','/api/v1/nodes',key)
    assert len(api.list_associated_access_policies(**arguments)['associatedAccessPolicies']) == 1
    expect(403,'GET','/api/v1/namespaces/production/configmaps',key)
    expect(403,'GET','/api/v1/namespaces/dev-one/secrets',key)
    expect(403,'GET','/api/v1/configmaps',key)
    expect(403,'GET','/metrics',key)
    namespace('dev-future'); expect(200,'GET','/api/v1/namespaces/dev-future/configmaps',key)
    value = {'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'workload'},'data':{'message':'policies'}}
    expect(403,'POST',path,key,value)
    api.associate_access_policy(**arguments,policyArn=policy('Edit'),accessScope=scope)
    expect(201,'POST',path,key,value)
    uid = expect(200,'GET',path+'/workload',key).json()['metadata']['uid']
    expect(200,'GET','/api/v1/namespaces/dev-one/secrets',key)
    expect(403,'GET','/apis/rbac.authorization.k8s.io/v1/namespaces/dev-one/rolebindings',key)
    api.associate_access_policy(**arguments,policyArn=policy('Admin'),accessScope=scope)
    expect(200,'GET','/apis/rbac.authorization.k8s.io/v1/namespaces/dev-one/rolebindings',key)
    expect(403,'GET','/apis/rbac.authorization.k8s.io/v1/clusterroles',key)
    api.associate_access_policy(**arguments,policyArn=policy('AdminView'),accessScope={'type':'cluster'})
    expect(200,'GET','/api/v1/namespaces/production/secrets',key)
    expect(403,'POST','/api/v1/namespaces/production/configmaps',key,value)
    for name in ['Edit','Admin','AdminView']: api.disassociate_access_policy(**arguments,policyArn=policy(name))
    expect(403,'GET','/api/v1/namespaces/dev-one/secrets',key)
    # Policies and RBAC are additive; an explicit group binding grants the other namespace.
    update = api.update_access_entry(**arguments,username='reader',kubernetesGroups=['readers'],clientRequestToken='update')['accessEntry']
    assert api.update_access_entry(**arguments,username='reader',kubernetesGroups=['readers'],clientRequestToken='update')['accessEntry'] == update
    rejects(api.update_access_entry,**arguments,username='other',clientRequestToken='update')
    binding = {'apiVersion':'rbac.authorization.k8s.io/v1','kind':'RoleBinding','metadata':{'name':'readers'},'roleRef':{'apiGroup':'rbac.authorization.k8s.io','kind':'ClusterRole','name':'view'},'subjects':[{'kind':'Group','apiGroup':'rbac.authorization.k8s.io','name':'readers'}]}
    admin.post(server+'/apis/rbac.authorization.k8s.io/v1/namespaces/production/rolebindings',json=binding,timeout=15).raise_for_status()
    expect(200,'GET','/api/v1/namespaces/production/configmaps',key)
    # Cross-account entries and role paths resolve to stable local identities.
    outside = client(endpoint,'iam',account='111111111111')
    other = outside.create_user(UserName='outside')['User']; other_key = outside.create_access_key(UserName='outside')['AccessKey']
    api.create_access_entry(clusterName='app',principalArn=other['Arn'])
    api.associate_access_policy(clusterName='app',principalArn=other['Arn'],policyArn=policy('View'),accessScope=scope)
    expect(200,'GET',path,other_key); expect(403,'GET','/api/v1/nodes',other_key)
    trust = json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'AWS':root},'Action':'sts:AssumeRole'}]})
    role = iam.create_role(RoleName='developer',Path='/teams/',AssumeRolePolicyDocument=trust)['Role']
    role_args = {'clusterName':'app','principalArn':role['Arn']}
    role_entry = api.create_access_entry(**role_args)['accessEntry']
    assert role_entry['username'] == 'arn:aws:sts::000000000000:assumed-role/developer/{{SessionName}}'
    api.associate_access_policy(**role_args,policyArn=policy('View'),accessScope=scope)
    role_key = client(endpoint,'sts').assume_role(RoleArn=role['Arn'],RoleSessionName='dev@example')['Credentials']
    expect(200,'GET',path,role_key)
    info = expect(201,'POST','/apis/authentication.k8s.io/v1/selfsubjectreviews',role_key,{'apiVersion':'authentication.k8s.io/v1','kind':'SelfSubjectReview'}).json()
    assert info['status']['userInfo']['username'].endswith('/dev-example')
    iam.delete_role(RoleName='developer')
    replacement = iam.create_role(RoleName='developer',Path='/teams/',AssumeRolePolicyDocument=trust)['Role']
    assert role['RoleId'] != replacement['RoleId']
    new_key = client(endpoint,'sts').assume_role(RoleArn=role['Arn'],RoleSessionName='new')['Credentials']
    expect(401,'GET',path,new_key)
    # API-only disables ConfigMap authentication. Entry deletion revokes its grant.
    api.update_cluster_config(name='app',accessConfig={'authenticationMode':'API'})
    rejects(api.update_cluster_config,name='app',accessConfig={'authenticationMode':'API_AND_CONFIG_MAP'})
    api.delete_access_entry(**arguments); expect(401,'GET',path,key)
    rejects(api.describe_access_entry,'ResourceNotFoundException',**arguments)
    # Restart with IAM/STS omitted still uses persisted identity and policy state.
    process.kill(); process.wait(timeout=15)
    reduced = os.environ.get('AWS_MOCK_EKS_REDUCED_BINARY')
    if reduced: emulator(executable=reduced)
    else: start(emulator)
    expect(200,'GET',path,other_key)
    assert expect(200,'GET',path+'/workload',other_key).json()['metadata']['uid'] == uid
    api.delete_access_entry(clusterName='app',principalArn=root)
    expect(401,'GET','/api/v1/nodes')
    api.delete_cluster(name='app'); wait(api,'DELETED')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM eks_access_entries').fetchone()[0] == 0


def test_configmap_migration_and_bootstrap_disabled(runtime, emulator, tmp_path):
    process, endpoint, _, owner = runtime
    previous = os.environ.get('AWS_MOCK_EKS_PRE_ACCESS_BINARY')
    if previous:
        process.kill(); process.wait(timeout=15)
        process, endpoint, _ = emulator(executable=previous)
    api = client(endpoint); api.create_cluster(**network(endpoint)); before = wait(api,'ACTIVE')
    admin, server = kubernetes(endpoint,tmp_path)
    path = server+'/api/v1/namespaces/default/configmaps/migration'
    marker = admin.post(server+'/api/v1/namespaces/default/configmaps',json={'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'migration'}},timeout=15)
    marker.raise_for_status(); uid = marker.json()['metadata']['uid']
    if previous:
        server_name = next(name for name in docker('ps','--filter','label=aws-emulated.eks.owner='+owner,'--format','{{.Names}}').split() if not name.endswith('-forward'))
        old_server = docker('ps','-aq','--filter','name=^/'+server_name+'$')
        process.kill(); process.wait(timeout=15); start(emulator)
        deadline = time.monotonic()+180
        while time.monotonic() < deadline:
            try:
                response = admin.get(path,timeout=10)
                new_server = docker('ps','-aq','--filter','name=^/'+server_name+'$')
                if response.status_code == 200 and new_server.strip() and new_server != old_server: break
            except requests.RequestException: pass
            time.sleep(.5)
        else: raise AssertionError('Cluster did not recover during authorization upgrade')
        assert response.json()['metadata']['uid'] == uid
        assert api.describe_cluster(name='app')['cluster']['certificateAuthority'] == before['certificateAuthority']
    rejects(api.list_access_entries,'InvalidRequestException',clusterName='app')
    update = api.update_cluster_config(name='app',accessConfig={'authenticationMode':'API_AND_CONFIG_MAP'},clientRequestToken='migrate')['update']
    assert update['type'] == 'AccessConfigUpdate'
    assert api.update_cluster_config(name='app',accessConfig={'authenticationMode':'API_AND_CONFIG_MAP'},clientRequestToken='migrate')['update'] == update
    assert api.list_access_entries(clusterName='app')['accessEntries'] == ['arn:aws:iam::000000000000:root']
    rejects(api.update_cluster_config,name='app',accessConfig={'authenticationMode':'CONFIG_MAP'})
    api.delete_cluster(name='app'); wait(api,'DELETED')
    api.create_cluster(**network(endpoint),accessConfig={'authenticationMode':'API','bootstrapClusterCreatorAdminPermissions':False})
    wait(api,'ACTIVE')
    assert api.list_access_entries(clusterName='app')['accessEntries'] == []
    admin, server = kubernetes(endpoint,tmp_path)
    session = requests.Session(); session.trust_env = False; session.verify = admin.verify
    assert session.get(server+'/api/v1/nodes',headers={'Authorization':'Bearer '+token()},timeout=20).status_code == 401
    api.delete_cluster(name='app'); wait(api,'DELETED')
