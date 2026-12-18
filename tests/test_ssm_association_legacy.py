"""Legacy associations exchange metadata; these documents execute no commands."""
import json
from datetime import datetime, timezone

import pytest

from test_launch_templates import error
from test_ssm import client
from test_ssm_instances import upload


NODE = 'i-0123456789abcdef0'
CONTENT = {'schemaVersion': '1.2', 'description': 'Metadata only', 'runtimeConfig': {}}


def document(api, name='legacy-metadata'):
    api.create_document(Name=name, DocumentType='Command', Content=json.dumps(CONTENT))


def test_legacy_association_status_restart_delete_and_isolation(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    upload(api, NODE)
    document(api)
    args = dict(Name='legacy-metadata', InstanceId=NODE)
    created = api.create_association(**args)['AssociationDescription']
    association_id = created['AssociationId']
    assert created['Name'] == args['Name']
    assert created['InstanceId'] == NODE
    assert created['Status']['Name'] == 'Pending'
    assert api.describe_association(**args)['AssociationDescription']['AssociationId'] == association_id
    error('AssociationAlreadyExists', api.create_association, **args)
    effective = api.describe_effective_instance_associations(InstanceId=NODE)['Associations']
    assert len(effective) == 1
    assert effective[0]['AssociationId'] == association_id
    assert effective[0]['InstanceId'] == NODE
    assert json.loads(effective[0]['Content']) == CONTENT
    statuses = api.describe_instance_associations_status(InstanceId=NODE)['InstanceAssociationStatusInfos']
    assert len(statuses) == 1
    assert statuses[0]['AssociationId'] == association_id
    assert statuses[0]['Status'] == 'Pending'
    for state, day in [('Success', 1), ('Failed', 2)]:
        report = dict(Name=state, Date=datetime(2026, 1, day, tzinfo=timezone.utc),
                      Message=f'Agent reported {state}')
        updated = api.update_association_status(**args, AssociationStatus=report)['AssociationDescription']
        assert updated['Status'] == report
        assert api.describe_association(**args)['AssociationDescription']['Status'] == report
        statuses = api.describe_instance_associations_status(InstanceId=NODE)['InstanceAssociationStatusInfos']
        assert len(statuses) == 1
        assert statuses[0]['AssociationId'] == association_id
        assert statuses[0]['Status'] == state
        error('StatusUnchanged', api.update_association_status, **args, AssociationStatus=report)
    assert api.describe_automation_executions()['AutomationExecutionMetadataList'] == []
    for other in (client(endpoint, account='111111111111'), client(endpoint, region='us-west-2')):
        upload(other, NODE)
        assert other.describe_effective_instance_associations(InstanceId=NODE)['Associations'] == []
        assert other.describe_instance_associations_status(InstanceId=NODE)['InstanceAssociationStatusInfos'] == []
        error('AssociationDoesNotExist', other.describe_association, **args)
        error('AssociationDoesNotExist', other.update_association_status, **args, AssociationStatus=report)
        error('AssociationDoesNotExist', other.delete_association, **args)
    process.kill()
    process.wait(timeout=10)
    emulator()
    persisted = api.describe_association(**args)['AssociationDescription']
    assert persisted['AssociationId'] == association_id
    assert persisted['Status'] == report
    assert json.loads(api.describe_effective_instance_associations(InstanceId=NODE)['Associations'][0]['Content']) == CONTENT
    assert api.describe_instance_associations_status(InstanceId=NODE)['InstanceAssociationStatusInfos'][0]['Status'] == 'Failed'
    error('StatusUnchanged', api.update_association_status, **args, AssociationStatus=report)
    api.delete_association(**args)
    error('AssociationDoesNotExist', api.describe_association, **args)
    assert api.describe_effective_instance_associations(InstanceId=NODE)['Associations'] == []
    assert api.describe_instance_associations_status(InstanceId=NODE)['InstanceAssociationStatusInfos'] == []
    assert api.create_association(**args)['AssociationDescription']['AssociationId'] != association_id


def test_legacy_association_instance_views_paginate(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    upload(api, NODE)
    expected = set()
    for index in range(3):
        name = f'legacy-metadata-{index}'
        document(api, name)
        expected.add(api.create_association(Name=name, InstanceId=NODE)['AssociationDescription']['AssociationId'])
    other_node = 'i-1123456789abcdef0'
    upload(api, other_node)
    api.create_association(Name='legacy-metadata-0', InstanceId=other_node)
    for operation, key in (
        (api.describe_effective_instance_associations, 'Associations'),
        (api.describe_instance_associations_status, 'InstanceAssociationStatusInfos'),
    ):
        first = operation(InstanceId=NODE, MaxResults=1)
        second = operation(InstanceId=NODE, MaxResults=1, NextToken=first['NextToken'])
        third = operation(InstanceId=NODE, MaxResults=1, NextToken=second['NextToken'])
        assert all(len(page[key]) == 1 for page in (first, second, third))
        assert {row['AssociationId'] for page in (first, second, third) for row in page[key]} == expected
        assert not third.get('NextToken')
        assert len(operation(InstanceId=other_node)[key]) == 1


@pytest.mark.parametrize('extra', [
    {'AssociationName': 'named-legacy'},
    {'DocumentVersion': '1'},
    {'ScheduleExpression': 'rate(1 day)'},
    {'MaxConcurrency': '1'},
    {'MaxErrors': '0'},
    {'OutputLocation': {'S3Location': {'OutputS3BucketName': 'legacy-output'}}},
])
def test_legacy_association_rejects_disallowed_fields(emulator, extra):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    upload(api, NODE)
    document(api)
    error('InvalidParameters', api.create_association, Name='legacy-metadata', InstanceId=NODE, **extra)
    assert api.list_associations()['Associations'] == []


def test_legacy_association_rejects_new_document_schema(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    upload(api, NODE)
    api.create_document(Name='modern-metadata', DocumentType='Command', Content=json.dumps({
        'schemaVersion': '2.2', 'description': 'Metadata only', 'mainSteps': [],
    }))
    error('InvalidParameters', api.create_association, Name='modern-metadata', InstanceId=NODE)
    assert api.list_associations()['Associations'] == []


def test_legacy_parameters_and_node_scope(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    content = dict(CONTENT, parameters={'Mode': {'type': 'String', 'allowedValues': ['a', 'b']}})
    api.create_document(Name='legacy-params', DocumentType='Command', Content=json.dumps(content))
    args = dict(Name='legacy-params', InstanceId=NODE)
    error('InvalidInstanceId', api.create_association, **args)
    upload(api, NODE)
    error('InvalidParameters', api.create_association, **args)
    error('InvalidParameters', api.create_association, **args, Parameters={'Mode': ['x']})
    created = api.create_association(**args, Parameters={'Mode': ['a']})['AssociationDescription']
    listed, = api.list_associations(AssociationFilterList=[{'key': 'InstanceId', 'value': NODE}])['Associations']
    assert listed['InstanceId'] == NODE and listed['AssociationId'] == created['AssociationId']
    error('ValidationException', api.describe_effective_instance_associations, InstanceId=NODE, MaxResults=6)
    error('ValidationException', api.update_association_status, **args,
          AssociationStatus=dict(Name='Unknown', Date=datetime.now(timezone.utc), Message='invalid'))
    assert api.describe_association(**args)['AssociationDescription']['Status']['Name'] == 'Pending'
