"""Step Functions action/resource permissions, including qualified machine ARNs.

https://docs.aws.amazon.com/service-authorization/latest/reference/list_awsstepfunctions.html
https://docs.aws.amazon.com/step-functions/latest/dg/auth-version-alias.html
"""
import json
import pytest

from test_discovered_credentials import api, error, ACCOUNT
from test_discovered_logs import services, until
from test_sqs_resource_policy import document, grant
from test_service_discovery import publish
from test_dynamodb_authorization import signed

PASS = json.dumps({'StartAt':'Done','States':{'Done':{'Type':'Succeed'}}})
WAIT = json.dumps({'StartAt':'Wait','States':{'Wait':{'Type':'Wait','Seconds':3600,'End':True}}})


@pytest.fixture(params=['combined','independent','independent_iam'])
def owners(request,emulator,services,tmp_path):
    if request.param=='independent':
        _,ie,_=services('iam');_,se,_=services('sts');process,endpoint,database=services('states')
    else:
        process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'))
        ie=se=endpoint
        if request.param=='independent_iam':
            _,ie,_=services('iam');_,se,_=services('sts')
    iam=api('iam',ie);root=api('stepfunctions',endpoint)
    role=iam.create_role(RoleName='workflow',AssumeRolePolicyDocument=document(dict(Effect='Allow',Principal={'Service':'states.amazonaws.com'},Action='sts:AssumeRole')))['Role']['Arn']
    iam.create_user(UserName='caller');key=iam.create_access_key(UserName='caller')['AccessKey']
    machines={}
    for name in ['alpha','beta','fast']:
        machines[name]=root.create_state_machine(name=name,definition=PASS if name=='fast' else WAIT,roleArn=role,type='EXPRESS' if name=='fast' else 'STANDARD',publish=True,tags=[{'key':'team','value':'backend'}])['stateMachineArn']
    alias=root.create_state_machine_alias(name='PROD',routingConfiguration=[{'stateMachineVersionArn':machines['alpha']+':1','weight':100}])['stateMachineAliasArn']
    return dict(iam=iam,root=root,client=api('stepfunctions',endpoint,key),key=key,role=role,machines=machines,alias=alias,
        endpoint=endpoint,sts=api('sts',se),mode=request.param,process=process,database=database)


def permission(o,*statements):
    o['iam'].put_user_policy(UserName='caller',PolicyName='states',PolicyDocument=document(*statements))


def denied(call,**kwargs):
    return error('AccessDeniedException',call,**kwargs)


def test_unprivileged_calls_cannot_read_mutate_claim_or_complete(owners):
    o=owners;r=o['root'];arn=o['machines']['alpha'];activity=r.create_activity(name='worker')['activityArn']
    execution=r.start_execution(stateMachineArn=arn)['executionArn']
    operations={
        'create_state_machine':dict(name='forbidden',definition=PASS,roleArn=o['role']),
        'update_state_machine':dict(stateMachineArn=arn,definition=PASS),
        'delete_state_machine':dict(stateMachineArn=arn),
        'describe_state_machine':dict(stateMachineArn=arn),
        'list_state_machines':{},
        'create_activity':dict(name='forbidden'),
        'delete_activity':dict(activityArn=activity),
        'describe_activity':dict(activityArn=activity),
        'list_activities':{},
        'get_activity_task':dict(activityArn=activity),
        'start_execution':dict(stateMachineArn=arn),
        'start_sync_execution':dict(stateMachineArn=o['machines']['fast']),
        'describe_execution':dict(executionArn=execution),
        'describe_state_machine_for_execution':dict(executionArn=execution),
        'get_execution_history':dict(executionArn=execution),
        'list_executions':dict(stateMachineArn=arn),
        'stop_execution':dict(executionArn=execution),
        'tag_resource':dict(resourceArn=arn,tags=[{'key':'changed','value':'true'}]),
        'untag_resource':dict(resourceArn=arn,tagKeys=['team']),
        'list_tags_for_resource':dict(resourceArn=arn),
        'publish_state_machine_version':dict(stateMachineArn=arn),
        'list_state_machine_versions':dict(stateMachineArn=arn),
        'delete_state_machine_version':dict(stateMachineVersionArn=arn+':1'),
        'create_state_machine_alias':dict(name='new',routingConfiguration=[{'stateMachineVersionArn':arn+':1','weight':100}]),
        'describe_state_machine_alias':dict(stateMachineAliasArn=o['alias']),
        'delete_state_machine_alias':dict(stateMachineAliasArn=o['alias']),
        'update_state_machine_alias':dict(stateMachineAliasArn=o['alias'],description='changed'),
        'list_state_machine_aliases':dict(stateMachineArn=arn),
        'send_task_success':dict(taskToken='unissued',output='{}'),
        'send_task_failure':dict(taskToken='unissued'),
        'send_task_heartbeat':dict(taskToken='unissued'),
        'validate_state_machine_definition':dict(definition=PASS),
    }
    unsupported={'RedriveExecution','TestState','DescribeMapRun','ListMapRuns','UpdateMapRun'}
    assert set(r.meta.service_model.operation_names)=={r.meta.method_to_api_mapping[name] for name in operations}|unsupported
    for operation,args in operations.items():denied(getattr(o['client'],operation),**args)
    assert r.describe_execution(executionArn=execution)['status']=='RUNNING'
    assert len(r.list_executions(stateMachineArn=arn)['executions'])==1
    assert r.list_tags_for_resource(resourceArn=arn)['tags']==[{'key':'team','value':'backend'}]
    assert len(r.list_state_machines()['stateMachines'])==3
    map_run=f'arn:aws:states:us-east-1:{ACCOUNT}:mapRun:alpha/batch:00000000-0000-0000-0000-000000000000'
    for operation,args in [(r.redrive_execution,dict(executionArn=execution)),(r.test_state,dict(definition=PASS)),
        (r.describe_map_run,dict(mapRunArn=map_run)),(r.update_map_run,dict(mapRunArn=map_run)),(r.list_map_runs,dict(executionArn=execution))]:
        error('NotImplemented',operation,**args)


def test_grants_are_scoped_and_current_denies_precede_idempotency(owners):
    o=owners;c=o['client'];arn=o['machines']['alpha']
    permission(o,grant(['states:StartExecution','states:DescribeStateMachine'],arn))
    result=c.start_execution(stateMachineArn=arn,name='idempotent',input='{}')
    assert c.describe_state_machine(stateMachineArn=arn)['name']=='alpha'
    denied(c.start_execution,stateMachineArn=o['machines']['beta'])
    denied(c.describe_execution,executionArn=result['executionArn'])
    permission(o,grant('states:*'),dict(Effect='Deny',Action='states:StartExecution',Resource=arn))
    denied(c.start_execution,stateMachineArn=arn,name='idempotent',input='{}')
    assert c.describe_execution(executionArn=result['executionArn'])['status']=='RUNNING'


def test_versions_and_aliases_use_base_arn_and_qualifier_conditions(owners):
    o=owners;c=o['client'];arn=o['machines']['alpha']
    permission(o,grant('states:*',arn,Condition={'ForAllValues:StringEquals':{'states:StateMachineQualifier':['1','PROD']}}))
    assert c.describe_state_machine(stateMachineArn=arn+':1')['stateMachineArn']==arn+':1'
    c.start_execution(stateMachineArn=o['alias'])
    c.describe_state_machine_alias(stateMachineAliasArn=o['alias'])
    o['root'].update_state_machine(stateMachineArn=arn,definition=PASS,publish=True)
    denied(c.start_execution,stateMachineArn=arn+':2')
    denied(c.describe_state_machine,stateMachineArn=arn+':2')
    permission(o,grant('states:StartExecution',arn),dict(Effect='Deny',Action='states:StartExecution',Resource=arn,Condition={'ForAnyValue:StringEquals':{'states:StateMachineQualifier':['PROD']}}))
    denied(c.start_execution,stateMachineArn=o['alias'])
    c.start_execution(stateMachineArn=arn+':1')
    permission(o,grant('states:StartExecution',o['alias']))
    denied(c.start_execution,stateMachineArn=o['alias'])


def test_resource_tags_apply_to_execution_and_activity_and_update_live(owners):
    o=owners;c=o['client'];r=o['root'];arn=o['machines']['alpha']
    permission(o,grant('states:*',Condition={'StringEquals':{'aws:ResourceTag/team':'backend'}}))
    execution=c.start_execution(stateMachineArn=arn)['executionArn']
    assert c.describe_execution(executionArn=execution)['status']=='RUNNING'
    activity=r.create_activity(name='tagged',tags=[{'key':'team','value':'backend'}])['activityArn']
    c.describe_activity(activityArn=activity)
    r.untag_resource(resourceArn=activity,tagKeys=['team']);denied(c.describe_activity,activityArn=activity)
    r.tag_resource(resourceArn=arn,tags=[{'key':'team','value':'other'}])
    denied(c.describe_execution,executionArn=execution);denied(c.stop_execution,executionArn=execution)


def test_creation_requires_tag_publish_and_pass_role_permissions_before_writing(owners):
    o=owners;c=o['client'];arn=f'arn:aws:states:us-east-1:{ACCOUNT}:stateMachine:new'
    args=dict(name='new',definition=PASS,roleArn=o['role'],publish=True,tags=[{'key':'team','value':'backend'}])
    allowed=[]
    for action,resource in [('states:CreateStateMachine',arn),('states:TagResource',arn),('states:PublishStateMachineVersion',arn),('iam:PassRole',o['role'])]:
        denied(c.create_state_machine,**args)
        assert len(o['root'].list_state_machines()['stateMachines'])==3
        allowed.append(grant(action,resource));permission(o,*allowed)
    assert c.create_state_machine(**args)['stateMachineVersionArn']==arn+':1'
    permission(o,grant('states:UpdateStateMachine',arn))
    denied(c.update_state_machine,stateMachineArn=arn,roleArn=o['role'])
    denied(c.update_state_machine,stateMachineArn=arn,definition=WAIT,publish=True)
    c.update_state_machine(stateMachineArn=arn,definition=WAIT)


def test_request_tags_and_passed_service_conditions(owners):
    o=owners;c=o['client']
    statements=[grant(['states:CreateStateMachine','states:TagResource'],Condition={'StringEquals':{'aws:RequestTag/team':'backend'},'ForAllValues:StringEquals':{'aws:TagKeys':['team']}}),
        grant('iam:PassRole',o['role'],Condition={'StringEquals':{'iam:PassedToService':'states.amazonaws.com'}})]
    permission(o,*statements)
    args=dict(name='tagged',definition=PASS,roleArn=o['role'])
    denied(c.create_state_machine,**args,tags=[{'key':'team','value':'other'}])
    denied(c.create_state_machine,**args,tags=[{'key':'team','value':'backend'},{'key':'extra','value':'no'}])
    c.create_state_machine(**args,tags=[{'key':'team','value':'backend'}])
    statements[1]['Condition']['StringEquals']['iam:PassedToService']='lambda.amazonaws.com';permission(o,*statements)
    denied(c.create_state_machine,**dict(args,name='wrong-service'),tags=[{'key':'team','value':'backend'}])


def test_live_boundary_default_version_and_session_policy(owners):
    o=owners;arn=o['machines']['alpha'];permission(o,grant('states:*'))
    boundary=o['iam'].create_policy(PolicyName='boundary',PolicyDocument=document(grant('states:StartExecution',arn)))['Policy']['Arn']
    o['iam'].put_user_permissions_boundary(UserName='caller',PermissionsBoundary=boundary)
    o['client'].start_execution(stateMachineArn=arn)
    denied(o['client'].describe_state_machine,stateMachineArn=arn)
    o['iam'].create_policy_version(PolicyArn=boundary,PolicyDocument=document(grant('states:DescribeStateMachine',arn)),SetAsDefault=True)
    denied(o['client'].start_execution,stateMachineArn=arn)
    o['client'].describe_state_machine(stateMachineArn=arn)
    role=o['iam'].create_role(RoleName='caller-role',AssumeRolePolicyDocument=document(dict(Effect='Allow',Principal={'AWS':f'arn:aws:iam::{ACCOUNT}:root'},Action='sts:AssumeRole')))['Role']['Arn']
    o['iam'].put_role_policy(RoleName='caller-role',PolicyName='states',PolicyDocument=document(grant('states:*')))
    session=o['sts'].assume_role(RoleArn=role,RoleSessionName='caller',Policy=document(grant('states:StartExecution',arn)))['Credentials']
    client=api('stepfunctions',o['endpoint'],session);client.start_execution(stateMachineArn=arn)
    denied(client.describe_state_machine,stateMachineArn=arn)
    o['iam'].put_role_policy(RoleName='caller-role',PolicyName='states',PolicyDocument=document(dict(Effect='Deny',Action='states:*',Resource='*')))
    denied(client.start_execution,stateMachineArn=arn)


def test_sync_express_checks_its_own_permission(owners):
    o=owners;c=o['client'];arn=o['machines']['fast']
    permission(o,grant('states:StartExecution',arn));denied(c.start_sync_execution,stateMachineArn=arn)
    permission(o,grant('states:StartSyncExecution',arn));assert c.start_sync_execution(stateMachineArn=arn)['status']=='SUCCEEDED'
    denied(c.start_execution,stateMachineArn=arn)
    permission(o,grant('states:ValidateStateMachineDefinition',Condition={'Bool':{'aws:PrincipalIsAWSService':'false'}}))
    assert c.validate_state_machine_definition(definition=PASS)['result']=='OK'


def test_extra_request_fields_cannot_forge_tag_condition_context(owners):
    o=owners;arn=o['machines']['alpha']
    permission(o,grant('states:StartExecution',arn,Condition={'StringEquals':{'aws:RequestTag/team':'backend'}}))
    response=signed(o,'AWSStepFunctions.StartExecution',dict(stateMachineArn=arn,tags=[{'key':'team','value':'backend'}]),'states')
    assert response.status_code in [400,403] and response.json()['__type']=='AccessDeniedException',response.text
    assert o['root'].list_executions(stateMachineArn=arn)['executions']==[]


@pytest.mark.parametrize('caller',['user','root_session'])
def test_issued_callers_cannot_impersonate_service_role(owners,caller):
    o=owners;permission(o,grant('*'))
    key=o['key'] if caller=='user' else o['sts'].get_session_token()['Credentials']
    response=signed(dict(endpoint=o['endpoint'],key=key),'AwsEmulatedStates.StartServiceExecution',dict(
        Service='scheduler',SourceArn=f'arn:aws:scheduler:us-east-1:{ACCOUNT}:schedule-group/default',RoleArn=o['role'],stateMachineArn=o['machines']['alpha'],input='{}'),'states')
    assert response.status_code in [400,403] and response.json()['__type']=='AccessDeniedException',response.text
    assert o['root'].list_executions(stateMachineArn=o['machines']['alpha'])['executions']==[]


def test_activity_tokens_do_not_replace_iam_permissions(owners):
    o=owners;c=o['client'];r=o['root'];activity=r.create_activity(name='task')['activityArn']
    definition=json.dumps({'StartAt':'Work','States':{'Work':{'Type':'Task','Resource':activity,'End':True}}})
    arn=r.create_state_machine(name='activity',roleArn=o['role'],definition=definition)['stateMachineArn']
    execution=r.start_execution(stateMachineArn=arn)['executionArn']
    permission(o,grant('states:GetActivityTask',activity));token=c.get_activity_task(activityArn=activity)['taskToken']
    for operation,args in [(c.send_task_success,dict(output='{}')),(c.send_task_failure,{}),(c.send_task_heartbeat,{})]:
        denied(operation,taskToken=token,**args)
    permission(o,grant(['states:SendTaskSuccess','states:SendTaskHeartbeat'],execution))
    denied(c.send_task_success,taskToken=token,output='{}')
    permission(o,grant(['states:SendTaskSuccess','states:SendTaskHeartbeat']))
    c.send_task_heartbeat(taskToken=token);c.send_task_success(taskToken=token,output='{}')
    until(lambda:r.describe_execution(executionArn=execution)['status']=='SUCCEEDED')


@pytest.mark.parametrize('owners',['independent','independent_iam'],indirect=True)
def test_remote_iam_outage_cannot_fall_back_after_restart(owners,emulator,services,tmp_path):
    o=owners
    permission(o,grant('states:StartExecution',o['machines']['alpha']))
    o['client'].start_execution(stateMachineArn=o['machines']['alpha'])
    publish(tmp_path,{'states':o['endpoint']})
    error('ServiceDisabled',o['client'].start_execution,stateMachineArn=o['machines']['alpha'])
    o['process'].terminate();o['process'].wait(timeout=15)
    if o['mode']=='independent':
        _,o['endpoint'],_=services('states')
        o['client']=api('stepfunctions',o['endpoint'],o['key']);o['root']=api('stepfunctions',o['endpoint'])
    else:emulator()
    # Restore credential discovery, but remove the permission catalog response by deleting the user policy.
    publish(tmp_path,dict(services.endpoints,states=o['endpoint']))
    o['iam'].delete_user_policy(UserName='caller',PolicyName='states')
    denied(o['client'].start_execution,stateMachineArn=o['machines']['alpha'])
    assert len(o['root'].list_executions(stateMachineArn=o['machines']['alpha'])['executions'])==1
