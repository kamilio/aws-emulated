import json

import pytest

from test_scheduler import boot, config, error
from test_sns import client as service
from test_stepfunctions import client, finished, machine, start


def task(operation, parameters, **options):
    return dict(Type='Task', Resource='arn:aws:states:::aws-sdk:scheduler:' + operation,
                Parameters=parameters, **options)


def test_scheduler_workflow_schedule_group_and_tag_lifecycle(emulator):
    _, endpoint, _ = boot(emulator)
    api, scheduler = client(endpoint), service(endpoint, 'scheduler')
    request = config(GroupName='workflow', State='DISABLED', Description='original')
    updated = config(GroupName='workflow', State='DISABLED')
    updated['ScheduleExpression'] = 'rate(2 hours)'
    states = {
        'Group': task('createScheduleGroup', {'Name': 'workflow', 'Tags': [{'Key': 'env', 'Value': 'dev'}]},
                      ResultPath='$.group', Next='Tag'),
        'Tag': task('tagResource', {'ResourceArn.$': '$.group.ScheduleGroupArn',
                                   'Tags': [{'Key': 'env', 'Value': 'test'}, {'Key': 'team', 'Value': 'infra'}]},
                    ResultPath=None, Next='Untag'),
        'Untag': task('untagResource', {'ResourceArn.$': '$.group.ScheduleGroupArn', 'TagKeys': ['team']},
                      ResultPath=None, Next='Tags'),
        'Tags': task('listTagsForResource', {'ResourceArn.$': '$.group.ScheduleGroupArn'},
                     ResultPath='$.tags', Next='GetGroup'),
        'GetGroup': task('getScheduleGroup', {'Name': 'workflow'}, ResultPath='$.groupInfo', Next='Create'),
        'Create': task('createSchedule', request, ResultPath='$.created', Next='Get'),
        'Get': task('getSchedule', {'Name': 'job', 'GroupName': 'workflow'}, ResultPath='$.before', Next='Update'),
        'Update': task('updateSchedule', updated, ResultPath='$.updated', Next='ReadUpdate'),
        'ReadUpdate': task('getSchedule', {'Name': 'job', 'GroupName': 'workflow'}, ResultPath='$.after', Next='Delete'),
        'Delete': task('deleteSchedule', {'Name': 'job', 'GroupName': 'workflow'}, ResultPath=None, Next='List'),
        'List': task('listSchedules', {'GroupName': 'workflow'}, ResultPath='$.remaining', Next='DeleteGroup'),
        'DeleteGroup': task('deleteScheduleGroup', {'Name': 'workflow'}, ResultPath=None, End=True),
    }
    arn = machine(api, states, type='STANDARD')['stateMachineArn']
    output = json.loads(finished(api, start(api, arn))['output'])
    assert output['tags']['Tags'] == [{'Key': 'env', 'Value': 'test'}]
    assert output['groupInfo']['Arn'] == output['group']['ScheduleGroupArn']
    assert output['groupInfo']['Name'] == 'workflow'
    assert output['created']['ScheduleArn'] == output['updated']['ScheduleArn'] == output['after']['Arn']
    assert output['before']['Description'] == 'original'
    assert output['after']['ScheduleExpression'] == 'rate(2 hours)'
    assert output['after']['State'] == 'DISABLED'
    assert 'Description' not in output['after']
    assert output['after']['CreationDate'] == output['before']['CreationDate']
    assert output['remaining']['Schedules'] == []
    error('ResourceNotFoundException', scheduler.get_schedule, Name='job', GroupName='workflow')
    error('ResourceNotFoundException', scheduler.get_schedule_group, Name='workflow')


def test_scheduler_workflow_paginates_schedules_and_groups(emulator):
    _, endpoint, _ = boot(emulator)
    api = client(endpoint)
    states = {
        'GroupA': task('createScheduleGroup', {'Name': 'workflow-a'}, ResultPath=None, Next='GroupB'),
        'GroupB': task('createScheduleGroup', {'Name': 'workflow-b'}, ResultPath=None, Next='ScheduleA'),
        'ScheduleA': task('createSchedule', config('alpha', GroupName='workflow-a', State='DISABLED'),
                          ResultPath=None, Next='ScheduleB'),
        'ScheduleB': task('createSchedule', config('beta', GroupName='workflow-a', State='DISABLED'),
                          ResultPath=None, Next='Schedules'),
        'Schedules': task('listSchedules', {'GroupName': 'workflow-a', 'MaxResults': 1},
                          ResultPath='$.schedules', Next='MoreSchedules'),
        'MoreSchedules': task('listSchedules', {'GroupName': 'workflow-a', 'MaxResults': 1,
                                               'NextToken.$': '$.schedules.NextToken'},
                              ResultPath='$.moreSchedules', Next='Groups'),
        'Groups': task('listScheduleGroups', {'NamePrefix': 'workflow-', 'MaxResults': 1},
                       ResultPath='$.groups', Next='MoreGroups'),
        'MoreGroups': task('listScheduleGroups', {'NamePrefix': 'workflow-', 'MaxResults': 1,
                                                 'NextToken.$': '$.groups.NextToken'},
                           ResultPath='$.moreGroups', End=True),
    }
    arn = machine(api, states, type='STANDARD')['stateMachineArn']
    output = json.loads(finished(api, start(api, arn))['output'])
    assert [v['Name'] for page in ['schedules', 'moreSchedules'] for v in output[page]['Schedules']] == ['alpha', 'beta']
    assert [v['Name'] for page in ['groups', 'moreGroups'] for v in output[page]['ScheduleGroups']] == ['workflow-a', 'workflow-b']
    assert 'NextToken' not in output['moreSchedules']
    assert 'NextToken' not in output['moreGroups']


@pytest.mark.parametrize('operation,parameters', [
    ('getSchedule', {'Name': 'missing'}),
    ('getScheduleGroup', {'Name': 'missing'}),
    ('listTagsForResource', {'ResourceArn': 'arn:aws:scheduler:us-east-1:000000000000:schedule-group/missing'}),
])
def test_scheduler_workflow_catches_resource_not_found(emulator, operation, parameters):
    _, endpoint, _ = boot(emulator)
    api = client(endpoint)
    arn = machine(api, {
        'Missing': task(operation, parameters, Next='Unexpected', Catch=[{
            'ErrorEquals': ['Scheduler.ResourceNotFoundException'], 'ResultPath': '$.failure', 'Next': 'Caught',
        }]),
        'Unexpected': {'Type': 'Fail'},
        'Caught': {'Type': 'Pass', 'End': True},
    }, type='STANDARD')['stateMachineArn']
    output = json.loads(finished(api, start(api, arn, {'original': True}))['output'])
    assert output['original'] is True
    assert output['failure']['Error'] == 'Scheduler.ResourceNotFoundException'
    assert output['failure']['Cause']
