"""AWS logging controls export real k3s audit records with durable ownership."""
import base64
import json
import os

import requests

from test_discovered_logs import services, events, pending, until
from test_eks import runtime, start, client, network, kubernetes, wait, rejects
from test_eks_discovered_roles import independent
from test_eks_discovered_logs import emit, find
from test_eks_nodegroups import group_wait, eventually, nodes
from test_logs_cli import cli
from test_scheduler import records, execute

TYPES = ['api','audit','authenticator','controllerManager','scheduler']
GROUP = '/aws/eks/app/cluster'


def enabled(api):
    return {kind for setup in api.describe_cluster(name='app')['cluster']['logging']['clusterLogging'] if setup['enabled'] for kind in setup['types']}


def update_wait(api, update):
    def ready():
        value=api.describe_update(name='app',updateId=update['id'])['update']
        assert value['status'] not in ['Failed','Cancelled'],value
        return value if value['status']=='Successful' else None
    return eventually(ready)


def audit(logs, name):
    output=[]
    for event in events(logs,GROUP):
        if not event['logStreamName'].startswith('kube-apiserver-audit-'):continue
        record=json.loads(event['message'])
        if record.get('objectRef',{}).get('name')==name:output.append(record)
    return output


def create(admin,server,resource,name,**fields):
    value={'apiVersion':'v1','kind':{'namespaces':'Namespace','configmaps':'ConfigMap','secrets':'Secret'}[resource],'metadata':{'name':name},**fields}
    path='/api/v1/'+('' if resource=='namespaces' else 'namespaces/default/')+resource
    response=admin.post(server+path,json=value,timeout=20)
    assert response.status_code==201,response.text
    return response.json()


def test_logging_update_checkpoints_audit_privacy_and_remote_delivery(runtime,emulator,services,tmp_path):
    target,le,_=services('logs');logs=client(le,'logs')
    process,endpoint,database,iam,ie,idb,api,admin,server,request=independent(runtime,emulator,services,tmp_path)
    owner=runtime[3]
    assert enabled(api)==set()
    api.create_nodegroup(**request);group_wait(api)
    worker=find(owner,True);uid=nodes(admin,server,'workers')[0]['metadata']['uid']
    retained=create(admin,server,'configmaps','keep-across-logging',data={'value':'retained'})
    original=find(owner)
    change=dict(name='app',clientRequestToken='enable-audit',logging={'clusterLogging':[{'types':TYPES,'enabled':True}]})
    for config in [{'clusterLogging':[{'types':['wrong'],'enabled':True}]},{'clusterLogging':{}},{'clusterLogging':[{'types':['api'],'enabled':'true'}]}]:
        response=requests.post(endpoint+'/clusters/app/update-config',json={'logging':config},timeout=20)
        assert response.status_code==400,response.text
    execute(database,"CREATE TRIGGER fail_update BEFORE INSERT ON eks_updates BEGIN SELECT RAISE(FAIL,'logging update receipt'); END")
    rejects(api.update_cluster_config,'InternalError',**change)
    assert enabled(api)==set()
    execute(database,'DROP TRIGGER fail_update')
    execute(database,"CREATE TRIGGER fail_capture BEFORE UPDATE OF cursors ON eks_log_sources BEGIN SELECT RAISE(FAIL,'logging switch checkpoint'); END")
    update=api.update_cluster_config(**change)['update']
    assert update['type']=='LoggingUpdate' and update['status']=='InProgress'
    assert json.loads(update['params'][0]['value'])['clusterLogging']==[{'types':TYPES,'enabled':True}]
    assert api.update_cluster_config(**change)['update']['id']==update['id']
    rejects(api.update_cluster_config,**dict(change,logging={'clusterLogging':[{'types':['audit'],'enabled':False}]}))
    rejects(api.update_cluster_config,'ResourceInUseException',name='app',logging={'clusterLogging':[{'types':['audit'],'enabled':False}]})
    eventually(lambda:find(owner)['State']['Running'] is False)
    assert find(owner)['Id']==original['Id']
    assert api.describe_update(name='app',updateId=update['id'])['update']['status']=='InProgress'
    process.kill();process.wait(timeout=15);execute(database,'DROP TRIGGER fail_capture')
    process,_,_=start(emulator,'--service-endpoints',str(tmp_path/'endpoints.json'))
    update_wait(api,update)
    assert api.update_cluster_config(**change)['update']['id']==update['id']
    assert find(owner)['Id']!=original['Id']
    assert find(owner,True)['Id']==worker['Id']
    assert nodes(admin,server,'workers')[0]['metadata']['uid']==uid
    assert admin.get(server+'/api/v1/namespaces/default/configmaps/keep-across-logging',timeout=20).json()['metadata']['uid']==retained['metadata']['uid']
    assert enabled(api)==set(TYPES)
    create(admin,server,'namespaces','audit-created')
    entry=until(lambda:next((r for r in audit(logs,'audit-created') if r.get('stage')=='ResponseComplete' and r.get('verb')=='create'),None),timeout=60)
    assert entry['requestObject']['metadata']['name']=='audit-created'
    assert entry['responseObject']['metadata']['name']=='audit-created'
    assert entry['responseStatus']['code']==201 and entry['user']['username']=='system:admin'
    assert 'audit-created' in cli(le,'logs','tail',GROUP,'--since','1h')
    secret='audit-must-not-expose-secret-value'
    create(admin,server,'secrets','audit-secret',data={'password':base64.b64encode(secret.encode()).decode()})
    create(admin,server,'configmaps','audit-configmap',data={'password':secret})
    for name in ['audit-secret','audit-configmap']:
        record=until(lambda:next((r for r in audit(logs,name) if r.get('verb')=='create'),None),timeout=60)
        assert record['level']=='Metadata' and 'requestObject' not in record and 'responseObject' not in record
    token=admin.post(server+'/api/v1/namespaces/default/serviceaccounts/default/token',json={'apiVersion':'authentication.k8s.io/v1','kind':'TokenRequest','spec':{'audiences':['sts.amazonaws.com'],'expirationSeconds':600}},timeout=20)
    assert token.status_code==201,token.text
    token_value=token.json()['status']['token']
    until(lambda:any(r.get('objectRef',{}).get('subresource')=='token' for r in audit(logs,'default')),timeout=60)
    output=json.dumps(events(logs,GROUP))
    assert secret not in output and base64.b64encode(secret.encode()).decode() not in output and token_value not in output
    emit(find(owner)['Id'],'api-export-marker')
    until(lambda:any(e['logStreamName'].startswith('kube-apiserver-') and not e['logStreamName'].startswith('kube-apiserver-audit-') and 'api-export-marker' in e['message'] for e in events(logs,GROUP)))
    execute(database,"CREATE TRIGGER fail_audit BEFORE UPDATE OF cursors ON eks_log_sources BEGIN SELECT RAISE(FAIL,'audit export checkpoint'); END")
    create(admin,server,'namespaces','audit-checkpoint')
    emit(find(owner)['Id'],'api-checkpoint-marker')
    eventually(lambda:'audit export checkpoint' in database.with_name('server.log').read_text())
    assert not audit(logs,'audit-checkpoint')
    assert not any('api-checkpoint-marker' in e['message'] for e in events(logs,GROUP))
    process.kill();process.wait(timeout=15);execute(database,'DROP TRIGGER fail_audit')
    process,_,_=start(emulator,'--service-endpoints',str(tmp_path/'endpoints.json'))
    until(lambda:audit(logs,'audit-checkpoint'),timeout=60)
    until(lambda:sum('api-checkpoint-marker' in e['message'] for e in events(logs,GROUP))==2,timeout=60)
    eventually(lambda:admin.get(server+'/readyz',timeout=10).status_code==200)
    target.kill();target.wait(timeout=15)
    create(admin,server,'namespaces','audit-during-outage')
    eventually(lambda:records(database,"SELECT count(*) FROM native_log_deliveries WHERE log_stream LIKE 'kube-apiserver-audit-%' AND events LIKE '%audit-during-outage%'")[0][0]>0)
    disable=api.update_cluster_config(name='app',logging={'clusterLogging':[{'types':['api','audit'],'enabled':False}]})['update']
    update_wait(api,disable)
    assert enabled(api)==set(TYPES[2:])
    assert find(owner,True)['Id']==worker['Id']
    services('logs');until(lambda:pending(database)==0,timeout=90)
    assert audit(logs,'audit-during-outage')
    create(admin,server,'namespaces','audit-disabled')
    emit(find(owner)['Id'],'default-logging-after-disable')
    until(lambda:any('default-logging-after-disable' in e['message'] for e in events(logs,GROUP)))
    assert not audit(logs,'audit-disabled')
    assert not any(e['logStreamName'].startswith('kube-apiserver-') and 'default-logging-after-disable' in e['message'] for e in events(logs,GROUP))
    api.delete_nodegroup(clusterName='app',nodegroupName='workers');group_wait(api,status='DELETED')
    api.delete_cluster(name='app');wait(api,'DELETED')
    assert audit(logs,'audit-created')


def test_create_enabled_logging_local_output_and_oversized_audit_records(runtime,emulator,tmp_path):
    process,endpoint,database,owner=runtime
    process.kill();process.wait(timeout=15)
    process,_,_=emulator(executable=os.environ['AWS_MOCK_EKS_FULL_BINARY'])
    api=client(endpoint);logs=client(endpoint,'logs')
    request=network(endpoint)
    request['logging']={'clusterLogging':[{'types':['api','audit'],'enabled':True},{'types':['api'],'enabled':False}]}
    api.create_cluster(**request);wait(api,'ACTIVE')
    assert enabled(api)=={'audit'}
    admin,server=kubernetes(endpoint,tmp_path)
    create(admin,server,'namespaces','audit-from-creation')
    until(lambda:audit(logs,'audit-from-creation'),timeout=60)
    # Kubernetes truncates large bodies before the Docker collector's line bound.
    response=admin.post(server+'/api/v1/namespaces/default/pods',json={'apiVersion':'v1','kind':'Pod','metadata':{'name':'audit-large'},'spec':{'nodeSelector':{'never':'scheduled'},'containers':[{'name':'app','image':'busybox','env':[{'name':'LARGE','value':'x'*300000}]}]}},timeout=20)
    assert response.status_code==201,response.text
    record=until(lambda:next((r for r in audit(logs,'audit-large') if r.get('stage')=='ResponseComplete'),None),timeout=60)
    assert record['annotations']['audit.k8s.io/truncated']=='true'
    assert 'requestObject' not in record and 'responseObject' not in record
    # A metadata-only selector update does not replace the running server.
    native=find(owner)['Id']
    update=api.update_cluster_config(name='app',logging={'clusterLogging':[{'types':['scheduler','scheduler'],'enabled':True}]})['update']
    assert update['status']=='Successful' and enabled(api)=={'audit','scheduler'}
    rejects(api.update_cluster_config,name='app',logging={'clusterLogging':[{'types':['scheduler'],'enabled':True}]})
    assert find(owner)['Id']==native
    update=api.update_cluster_config(name='app',logging={'clusterLogging':[{'types':['api'],'enabled':True}]})['update']
    assert update['status']=='Successful' and find(owner)['Id']==native
    emit(native,'api-enabled-without-restart')
    until(lambda:any(e['logStreamName'].startswith('kube-apiserver-') and 'api-enabled-without-restart' in e['message'] for e in events(logs,GROUP)))
    process.kill();process.wait(timeout=15);emulator(executable=os.environ['AWS_MOCK_EKS_FULL_BINARY'])
    assert find(owner)['Id']==native
    assert audit(logs,'audit-from-creation')
    api.delete_cluster(name='app');wait(api,'DELETED')
    assert audit(logs,'audit-from-creation')
