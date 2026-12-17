"""Daemon definition registry only; no tasks, containers or daemon scheduling."""
import pytest
from botocore.exceptions import ClientError
from test_ecs import client,start


def definition(api,family='telemetry',**changes):
    request={'family':family,'cpu':'128','memory':'128','containerDefinitions':[{'name':'collector','image':'local.invalid/telemetry:1','memory':64}]}
    request.update(changes)
    return api.register_daemon_task_definition(**request)['daemonTaskDefinitionArn']


def error(code,call,**kwargs):
    with pytest.raises(ClientError) as caught:call(**kwargs)
    assert caught.value.response['Error']['Code']==code,caught.value.response


def test_daemon_definition_revisions_tags_delete_scope_and_restart(emulator):
    process,url,_=start(emulator);api=client(url)
    first=definition(api,tags=[{'key':'purpose','value':'local'}]);second=definition(api,pidMode='shared',ipcMode='shared')
    assert first.endswith(':daemon-task-definition/telemetry:1') and second.endswith(':2')
    doc=api.describe_daemon_task_definition(daemonTaskDefinition='telemetry')['daemonTaskDefinition']
    assert doc['daemonTaskDefinitionArn']==second and doc['revision']==2 and doc['status']=='ACTIVE'
    assert doc['pidMode']==doc['ipcMode']=='shared' and doc['registeredAt'].tzinfo
    old=api.describe_daemon_task_definition(daemonTaskDefinition='telemetry:1')['daemonTaskDefinition']
    assert old['pidMode']==old['ipcMode']=='none'
    assert api.list_tags_for_resource(resourceArn=first)['tags']==[{'key':'purpose','value':'local'}]
    api.tag_resource(resourceArn=first,tags=[{'key':'purpose','value':'updated'},{'key':'team','value':'app'}])
    api.untag_resource(resourceArn=first,tagKeys=['team'])
    assert api.list_tags_for_resource(resourceArn=first)['tags']==[{'key':'purpose','value':'updated'}]
    assert api.list_task_definitions()['taskDefinitionArns']==[]
    for other in [client(url,account='111111111111'),client(url,region='us-west-2')]:
        assert other.list_daemon_task_definitions()['daemonTaskDefinitions']==[]
        error('ClientException',other.describe_daemon_task_definition,daemonTaskDefinition=first)
    error('InvalidParameterException',api.delete_daemon_task_definition,daemonTaskDefinition='telemetry')
    assert api.delete_daemon_task_definition(daemonTaskDefinition=second)['daemonTaskDefinitionArn']==second
    deleted=api.describe_daemon_task_definition(daemonTaskDefinition=second)['daemonTaskDefinition']
    assert deleted['status']=='DELETED' and deleted['deleteRequestedAt']>=deleted['registeredAt']
    assert api.describe_daemon_task_definition(daemonTaskDefinition='telemetry')['daemonTaskDefinition']['revision']==1
    error('ClientException',api.delete_daemon_task_definition,daemonTaskDefinition=second)
    assert [r['arn'] for r in api.list_daemon_task_definitions()['daemonTaskDefinitions']]==[first]
    assert len(api.list_daemon_task_definitions(status='ALL')['daemonTaskDefinitions'])==2
    assert api.list_daemon_task_definitions(status='DELETE_IN_PROGRESS')['daemonTaskDefinitions']==[]
    process.kill();process.wait(timeout=10);start(emulator)
    assert api.describe_daemon_task_definition(daemonTaskDefinition=second)['daemonTaskDefinition']==deleted
    assert definition(api).endswith(':3')
    assert api.list_tags_for_resource(resourceArn=first)['tags']==[{'key':'purpose','value':'updated'}]


def test_daemon_definition_list_filter_sort_pagination_and_token_scope(emulator):
    _,url,_=start(emulator);api=client(url)
    resources=[definition(api,family) for family in ['app','app','app-sidecar','beta']]
    rows=api.list_daemon_task_definitions(familyPrefix='app',sort='DESC')['daemonTaskDefinitions']
    assert [r['arn'] for r in rows]==[resources[2],resources[1],resources[0]]
    assert [r['arn'] for r in api.list_daemon_task_definitions(family='app')['daemonTaskDefinitions']]==resources[:2]
    assert [r['arn'] for r in api.list_daemon_task_definitions(revision='LAST_REGISTERED')['daemonTaskDefinitions']]==resources[1:]
    page=api.list_daemon_task_definitions(maxResults=1)
    assert [r['arn'] for r in page['daemonTaskDefinitions']]==resources[:1]
    rest=api.list_daemon_task_definitions(maxResults=100,nextToken=page['nextToken'])
    assert [r['arn'] for r in rest['daemonTaskDefinitions']]==resources[1:] and 'nextToken' not in rest
    error('InvalidParameterException',api.list_daemon_task_definitions,nextToken=page['nextToken'],family='app')
    error('InvalidParameterException',client(url,account='111111111111').list_daemon_task_definitions,nextToken=page['nextToken'])
    for values in [{'sort':'BAD'},{'status':'INACTIVE'},{'revision':'FIRST'},{'maxResults':0},{'familyPrefix':'bad/name'}]:
        error('InvalidParameterException',api.list_daemon_task_definitions,**values)


def test_daemon_definition_validation_is_atomic_and_preserves_configuration(emulator):
    _,url,_=start(emulator);api=client(url)
    container={'name':'collector','image':'local.invalid/telemetry:1','memory':64}
    bad=[{'family':'bad/name'},{'containerDefinitions':[]},{'containerDefinitions':[container,container]},{'pidMode':'host'},{'ipcMode':'task'},{'cpu':'1 vcpu'},{'memory':'0'},{'containerDefinitions':[dict(container,memoryReservation=128)]},{'containerDefinitions':[dict(container,essential=False)]},{'containerDefinitions':[dict(container,mountPoints=[{'sourceVolume':'missing','containerPath':'/logs'}])]},{'volumes':[{'name':'logs','host':{'sourcePath':'/var/log'},'logDriverVolumeConfiguration':{'driver':'json-file'}}]}]
    for changes in bad:error('InvalidParameterException',definition,api=api,**changes)
    arn=definition(api,volumes=[{'name':'logs','logDriverVolumeConfiguration':{'driver':'json-file'}}],containerDefinitions=[dict(container,mountPoints=[{'sourceVolume':'logs','containerPath':'/logs','readOnly':True}])])
    doc=api.describe_daemon_task_definition(daemonTaskDefinition=arn)['daemonTaskDefinition']
    assert doc['revision']==1 and doc['volumes'][0]['logDriverVolumeConfiguration']['driver']=='json-file'
    assert doc['containerDefinitions'][0]['mountPoints'][0]['readOnly']
    error('ClientException',api.describe_daemon_task_definition,daemonTaskDefinition='missing')
