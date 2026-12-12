"""Service delivery cannot start a workflow with an unauthorized execution role."""
import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from test_stepfunctions_authorization import owners, PASS
from test_discovered_credentials import api, ACCOUNT
from test_discovered_logs import services, until
from test_scheduler import execute, records
from test_sqs_resource_policy import document, grant
from test_sns import queue, messages


@pytest.fixture(params=['scheduler','events'])
def delivery(owners,services,request):
    o=owners;kind=request.param
    if o['mode']=='independent':
        _,endpoint,database=services(kind)
        _,qe,_=services('sqs')
    else:endpoint=qe=o['endpoint'];database=o['database']
    source=api(kind,endpoint);sqs=api('sqs',qe);url,dead=queue(sqs,'failed-start')
    if kind=='scheduler':
        source.create_schedule_group(Name='jobs');arn=f'arn:aws:scheduler:us-east-1:{ACCOUNT}:schedule-group/jobs'
    else:arn=source.put_rule(Name='source',EventPattern='{"source":["application"]}')['RuleArn']
    trust=dict(Effect='Allow',Principal={'Service':kind+'.amazonaws.com'},Action='sts:AssumeRole',Condition={'ArnEquals':{'aws:SourceArn':arn}})
    role=o['iam'].create_role(RoleName='delivery',AssumeRolePolicyDocument=document(trust))['Role']['Arn']
    if kind=='events':
        assert source.put_targets(Rule='source',Targets=[dict(Id='workflow',Arn=o['alias'],RoleArn=role,DeadLetterConfig={'Arn':dead})])['FailedEntryCount']==0
    o.update(source=source,kind=kind,source_db=database,source_role=role,sqs=sqs,dead_url=url,trust=trust)
    return o


def permissions(o,*statements):
    o['iam'].put_role_policy(RoleName='delivery',PolicyName='target',PolicyDocument=document(*statements))


def fire(o):
    if o['kind']=='events':
        assert o['source'].put_events(Entries=[dict(Source='application',DetailType='test',Detail='{}')])['FailedEntryCount']==0
    else:
        o['source'].create_schedule(Name=uuid.uuid4().hex,GroupName='jobs',ScheduleExpression='rate(1 hour)',StartDate=datetime.now(timezone.utc)+timedelta(hours=1),FlexibleTimeWindow={'Mode':'OFF'},Target=dict(Arn=o['alias'],RoleArn=o['source_role'],Input='{}'))
        execute(o['source_db'],'UPDATE scheduler_schedules SET due=0')


def failed(o,code='NO_PERMISSIONS'):
    if o['kind']=='events':
        dead=messages(o['sqs'],o['dead_url'],wait=3);assert len(dead)==1
        assert dead[0]['MessageAttributes']['ERROR_CODE']['StringValue']==code
    else:
        until(lambda:records(o['source_db'],"SELECT last_error FROM scheduler_deliveries WHERE attempts>0 AND last_error LIKE '%AccessDenied%'"))
    assert o['root'].list_executions(stateMachineArn=o['machines']['alpha'])['executions']==[]


@pytest.mark.parametrize('change',['missing','deny','wrong_resource','boundary','qualifier'])
def test_current_permissions_prevent_start_and_allow_recovery(delivery,change):
    o=delivery;arn=o['machines']['alpha'];permissions(o,grant('states:StartExecution',arn))
    if change=='missing':o['iam'].delete_role_policy(RoleName='delivery',PolicyName='target')
    elif change=='deny':permissions(o,grant('states:*'),dict(Effect='Deny',Action='states:StartExecution',Resource=arn))
    elif change=='wrong_resource':permissions(o,grant('states:StartExecution',o['machines']['beta']))
    elif change=='boundary':
        policy=o['iam'].create_policy(PolicyName='boundary',PolicyDocument=document(grant('states:DescribeStateMachine',arn)))['Policy']['Arn']
        o['iam'].put_role_permissions_boundary(RoleName='delivery',PermissionsBoundary=policy)
    else:permissions(o,grant('states:StartExecution',arn,Condition={'ForAllValues:StringEquals':{'states:StateMachineQualifier':['STAGING']}}))
    fire(o);failed(o)
    if change=='boundary':o['iam'].delete_role_permissions_boundary(RoleName='delivery')
    permissions(o,grant('states:StartExecution',arn,Condition={'ForAllValues:StringEquals':{'states:StateMachineQualifier':['PROD']},'Bool':{'aws:PrincipalIsAWSService':'false'}}))
    if o['kind']=='events':fire(o)
    else:execute(o['source_db'],'UPDATE scheduler_deliveries SET available=0')
    until(lambda:len(o['root'].list_executions(stateMachineArn=arn)['executions'])==1)


def test_execution_role_trust_is_checked_at_destination(delivery):
    o=delivery;permissions(o,grant('states:StartExecution',o['machines']['alpha']))
    trust=dict(o['trust'],Effect='Deny');o['iam'].update_assume_role_policy(RoleName='delivery',PolicyDocument=document(trust))
    fire(o);failed(o,'FAILED_TO_ASSUME_ROLE')
