import json
import time

import pytest

from test_launch_templates import error
from test_ssm import client
from test_ssm_associations import completed
from test_ssm_instances import upload


BLUE_TEST = 'i-0123456789abcdef0'
BLUE_PROD = 'i-1123456789abcdef0'
RED_TEST = 'i-2123456789abcdef0'
MANAGED = 'mi-0123456789abcdef0'


def runbook(api, target_type='/AWS::SSM::ManagedInstance'):
    api.create_document(
        Name='inventory-association', DocumentType='Automation', TargetType=target_type,
        Content=json.dumps({
            'schemaVersion': '0.3',
            'parameters': {'InstanceId': {'type': 'String'}},
            'mainSteps': [{'name': 'pause', 'action': 'aws:sleep',
                           'inputs': {'Duration': 'PT0S'}}],
        }),
    )


def association(api, targets):
    return api.create_association(
        Name='inventory-association', AutomationTargetParameterName='InstanceId',
        Targets=targets,
    )['AssociationDescription']['AssociationId']


def assert_targets(api, association_id, run, expected):
    rows = api.describe_association_execution_targets(
        AssociationId=association_id, ExecutionId=run['ExecutionId'],
    )['AssociationExecutionTargets']
    assert len(rows) == len(expected)
    assert {row['ResourceId'] for row in rows} == expected
    for row in rows:
        assert row['Status'] == 'Success'
        execution = api.get_automation_execution(
            AutomationExecutionId=row['OutputSource']['OutputSourceId'],
        )['AutomationExecution']
        assert execution['DocumentName'] == 'inventory-association'
        assert execution['AutomationExecutionStatus'] == 'Success'
        assert execution['Parameters']['InstanceId'] == [row['ResourceId']]
        assert execution['StepExecutions'][0]['Action'] == 'aws:sleep'


@pytest.mark.parametrize('targets,target_type,expected', [
    ([{'Key': 'tag:Team', 'Values': ['blue']},
      {'Key': 'tag:Env', 'Values': ['test']}],
     '/AWS::SSM::ManagedInstance', {BLUE_TEST, MANAGED}),
    ([{'Key': 'tag:Team', 'Values': ['blue', 'red']}],
     '/AWS::SSM::ManagedInstance', {BLUE_TEST, BLUE_PROD, RED_TEST, MANAGED}),
    ([{'Key': 'tag-key', 'Values': ['Env']}],
     '/AWS::SSM::ManagedInstance', {BLUE_TEST, BLUE_PROD, MANAGED}),
    ([{'Key': 'InstanceIds', 'Values': ['*']}],
     '/AWS::SSM::ManagedInstance', {BLUE_TEST, BLUE_PROD, RED_TEST, MANAGED}),
    ([{'Key': 'AWS::EC2::Instance', 'Values': ['*']}],
     '/AWS::EC2::Instance', {BLUE_TEST, BLUE_PROD, RED_TEST}),
])
def test_association_inventory_selectors(emulator, targets, target_type, expected):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    upload(api, BLUE_TEST, tags=[('Team', 'blue'), ('Env', 'test')])
    upload(api, BLUE_PROD, tags=[('Team', 'blue'), ('Env', 'prod')])
    upload(api, RED_TEST, tags=[('Team', 'red')])
    upload(api, MANAGED, tags=[('Team', 'blue'), ('Env', 'test')])
    runbook(api, target_type)
    association_id = association(api, targets)
    run = completed(api, association_id, 1)[0]
    assert_targets(api, association_id, run, expected)
    assert len(api.describe_automation_executions()['AutomationExecutionMetadataList']) == len(expected)


def test_association_reresolves_inventory_after_upload_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    runbook(api)
    upload(api, BLUE_TEST, tags=[('Team', 'blue')])
    upload(api, BLUE_PROD, tags=[('Team', 'red')])
    targets = [{'Key': 'tag:Team', 'Values': ['blue']}]
    preview_id = api.start_execution_preview(
        DocumentName='inventory-association',
        ExecutionInputs={'Automation': {
            'TargetParameterName': 'InstanceId', 'Targets': targets,
        }},
    )['ExecutionPreviewId']
    preview = api.get_execution_preview(ExecutionPreviewId=preview_id)
    assert preview['Status'] == 'Success'
    assert preview['ExecutionPreview']['Automation']['TargetPreviews'] == [
        {'Count': 1, 'TargetType': '/AWS::SSM::ManagedInstance'},
    ]
    assert api.describe_automation_executions()['AutomationExecutionMetadataList'] == []
    association_id = association(api, targets)
    first = completed(api, association_id, 1)[0]
    assert_targets(api, association_id, first, {BLUE_TEST})
    upload(api, BLUE_TEST, tags=[('Team', 'red')])
    upload(api, BLUE_PROD, tags=[('Team', 'blue')])
    upload(api, MANAGED, tags=[('Team', 'blue')])
    process.kill()
    process.wait(timeout=10)
    emulator()
    api.start_associations_once(AssociationIds=[association_id])
    runs = completed(api, association_id, 2)
    second = next(run for run in runs if run['ExecutionId'] != first['ExecutionId'])
    assert_targets(api, association_id, second, {BLUE_PROD, MANAGED})
    assert_targets(api, association_id, first, {BLUE_TEST})
    assert len(api.describe_automation_executions()['AutomationExecutionMetadataList']) == 3


def test_association_inventory_region_isolation_and_no_matches(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    other = client(endpoint, region='us-west-2')
    for regional in (api, other):
        runbook(regional)
    upload(api, BLUE_TEST, tags=[('Team', 'blue')])
    upload(other, BLUE_PROD, tags=[('Team', 'red')])
    local_id = association(api, [{'Key': 'tag:Team', 'Values': ['blue']}])
    assert_targets(api, local_id, completed(api, local_id, 1)[0], {BLUE_TEST})
    remote_id = association(other, [{'Key': 'InstanceIds', 'Values': ['*']}])
    assert_targets(other, remote_id, completed(other, remote_id, 1)[0], {BLUE_PROD})
    before = other.describe_automation_executions()['AutomationExecutionMetadataList']
    empty_id = association(other, [{'Key': 'tag:Team', 'Values': ['blue']}])
    other.start_associations_once(AssociationIds=[empty_id])
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        assert other.describe_automation_executions()['AutomationExecutionMetadataList'] == before
        time.sleep(.1)


def test_empty_selector_validates_runbook_and_later_resolves(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    runbook(api)
    selector = [{'Key': 'tag:Env', 'Values': ['future']}]
    args = dict(Name='inventory-association', Targets=selector, AutomationTargetParameterName='InstanceId')
    error('InvalidParameters', api.create_association, **dict(args, AutomationTargetParameterName='Unknown'))
    error('InvalidTarget', api.create_association, **args, Parameters={'InstanceId': [BLUE_TEST]})
    error('InvalidTarget', api.create_association, **dict(args, Targets=selector + selector))
    error('InvalidParameters', api.create_association, **args, MaxConcurrency='0')
    preview_id = api.start_execution_preview(
        DocumentName='inventory-association',
        ExecutionInputs={'Automation': {'Targets': selector, 'TargetParameterName': 'InstanceId'}},
    )['ExecutionPreviewId']
    assert api.get_execution_preview(ExecutionPreviewId=preview_id)['ExecutionPreview']['Automation']['TargetPreviews'] == []
    association_id = api.create_association(**args)['AssociationDescription']['AssociationId']
    upload(api, BLUE_TEST, tags=[('Env', 'future')])
    assert api.describe_automation_executions()['AutomationExecutionMetadataList'] == []
    api.start_associations_once(AssociationIds=[association_id])
    assert_targets(api, association_id, completed(api, association_id, 1)[0], {BLUE_TEST})
    assert api.get_execution_preview(ExecutionPreviewId=preview_id)['ExecutionPreview']['Automation']['TargetPreviews'] == []


def test_instance_views_track_individual_results_and_current_membership(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    for instance in (BLUE_TEST, BLUE_PROD):
        upload(api, instance, tags=[('Team', 'blue')])
    content = {
        'schemaVersion': '0.3',
        'parameters': {'InstanceId': {'type': 'String'}},
        'mainSteps': [
            {'name': 'choose', 'action': 'aws:branch', 'inputs': {
                'Choices': [{'Variable': '{{ InstanceId }}', 'StringEquals': BLUE_TEST, 'NextStep': 'ok'}],
                'Default': 'fail'}},
            {'name': 'fail', 'action': 'aws:sleep', 'inputs': {'Duration': 'invalid'}, 'isEnd': True},
            {'name': 'ok', 'action': 'aws:sleep', 'inputs': {'Duration': 'PT0S'}},
        ],
    }
    api.create_document(Name='inventory-association', DocumentType='Automation',
                        TargetType='/AWS::EC2::Instance', Content=json.dumps(content))
    association_id = association(api, [{'Key': 'tag:Team', 'Values': ['blue']}])
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        overview = api.describe_association(AssociationId=association_id)['AssociationDescription']['Overview']
        if overview['Status'] == 'Failed':
            break
        time.sleep(.05)
    assert overview['AssociationStatusAggregatedCount'] == {'Success': 1, 'Failed': 1}
    for instance, expected in [(BLUE_TEST, 'Success'), (BLUE_PROD, 'Failed')]:
        listed, = api.list_associations(AssociationFilterList=[{'key': 'InstanceId', 'value': instance}])['Associations']
        assert listed['AssociationId'] == association_id
        status, = api.describe_instance_associations_status(InstanceId=instance)['InstanceAssociationStatusInfos']
        assert status['Status'] == expected and status['ExecutionDate']
        effective, = api.describe_effective_instance_associations(InstanceId=instance)['Associations']
        assert effective['AssociationId'] == association_id and json.loads(effective['Content']) == content
    upload(api, BLUE_TEST, tags=[('Team', 'red')])
    assert api.describe_effective_instance_associations(InstanceId=BLUE_TEST)['Associations'] == []
    assert api.describe_instance_associations_status(InstanceId=BLUE_TEST)['InstanceAssociationStatusInfos'] == []
    assert api.list_associations(AssociationFilterList=[{'key': 'InstanceId', 'value': BLUE_TEST}])['Associations'] == []
