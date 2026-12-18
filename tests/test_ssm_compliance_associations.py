import json
import time
from datetime import datetime, timezone

import pytest

from test_launch_templates import error
from test_ssm import client
from test_ssm_associations import completed
from test_ssm_instances import upload


NODE = 'i-0123456789abcdef0'


def runbook(api, duration='PT0S'):
    upload(api, NODE, tags=[('Team', 'blue')])
    api.create_document(
        Name='compliance-association', DocumentType='Automation',
        TargetType='/AWS::SSM::ManagedInstance',
        Content=json.dumps({
            'schemaVersion': '0.3',
            'parameters': {'InstanceId': {'type': 'String'}},
            'mainSteps': [{'name': 'pause', 'action': 'aws:sleep',
                           'inputs': {'Duration': duration}}],
        }),
    )


def association(api, name, mode):
    return api.create_association(
        Name='compliance-association', AssociationName=name,
        AutomationTargetParameterName='InstanceId',
        Targets=[{'Key': 'tag:Team', 'Values': ['blue']}],
        SyncCompliance=mode, ComplianceSeverity='HIGH',
    )['AssociationDescription']['AssociationId']


def items(api):
    return api.list_compliance_items(
        ResourceIds=[NODE], ResourceTypes=['ManagedInstance'],
        Filters=[{'Key': 'ComplianceType', 'Values': ['Association'], 'Type': 'EQUAL'}],
    )['ComplianceItems']


@pytest.mark.parametrize('duration,status,compliance', [
    ('PT0S', 'Success', 'COMPLIANT'),
    ('invalid', 'Failed', 'NON_COMPLIANT'),
])
def test_auto_association_compliance_and_deletion(emulator, duration, status, compliance):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    runbook(api, duration)
    association_id = association(api, 'automatic', 'AUTO')
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        runs = api.describe_association_executions(
            AssociationId=association_id,
        )['AssociationExecutions']
        if runs and all(run['Status'] == status for run in runs):
            break
        time.sleep(.1)
    assert len(runs) == 1 and runs[0]['Status'] == status, runs
    row, = items(api)
    assert row['Id'] == association_id
    assert row['ComplianceType'] == 'Association'
    assert row['ResourceId'] == NODE
    assert row['ResourceType'] == 'ManagedInstance'
    assert row['Severity'] == 'HIGH'
    assert row['Status'] == compliance
    api.delete_association(AssociationId=association_id)
    assert items(api) == []


def test_manual_association_partial_reports_preserve_other_associations(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    runbook(api)
    first = association(api, 'manual-first', 'MANUAL')
    second = association(api, 'manual-second', 'MANUAL')
    for association_id in (first, second):
        completed(api, association_id, 1)
    assert items(api) == []
    for association_id, status, severity in [
        (first, 'NON_COMPLIANT', 'CRITICAL'),
        (second, 'COMPLIANT', 'LOW'),
    ]:
        api.put_compliance_items(
            ResourceId=NODE, ResourceType='ManagedInstance',
            ComplianceType='Association', UploadType='PARTIAL',
            ExecutionSummary={'ExecutionTime': datetime.now(timezone.utc)},
            Items=[{'Id': association_id, 'Status': status, 'Severity': severity}],
        )
        row = next(row for row in items(api) if row['Id'] == association_id)
        assert row['Status'] == status
        assert row['Severity'] == severity
    assert {row['Id']: (row['Status'], row['Severity']) for row in items(api)} == {
        first: ('NON_COMPLIANT', 'CRITICAL'), second: ('COMPLIANT', 'LOW'),
    }
    automatic = association(api, 'automatic', 'AUTO')
    completed(api, automatic, 1)
    before = items(api)
    error(
        'InvalidItemContentException', api.put_compliance_items,
        ResourceId=NODE, ResourceType='ManagedInstance',
        ComplianceType='Association', UploadType='PARTIAL',
        ExecutionSummary={'ExecutionTime': datetime.now(timezone.utc)},
        Items=[{'Id': automatic, 'Status': 'NON_COMPLIANT', 'Severity': 'CRITICAL'}],
    )
    assert items(api) == before


def test_queued_automation_compliance_survives_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    runbook(api, 'PT1S')
    other = 'i-1123456789abcdef0'
    upload(api, other, tags=[('Team', 'blue')])
    association_id = api.create_association(
        Name='compliance-association', AutomationTargetParameterName='InstanceId',
        Targets=[{'Key': 'tag:Team', 'Values': ['blue']}], MaxConcurrency='1',
    )['AssociationDescription']['AssociationId']
    process.kill()
    process.wait(timeout=15)
    emulator()
    completed(api, association_id, 1)
    for instance in [NODE, other]:
        row, = api.list_compliance_items(ResourceIds=[instance])['ComplianceItems']
        assert row['Id'] == association_id and row['Status'] == 'COMPLIANT'
        assert row['Details'] == {'DocumentName': 'compliance-association', 'DocumentVersion': '1'}
    assert api.list_compliance_summaries()['ComplianceSummaryItems'][0]['CompliantSummary']['CompliantCount'] == 2


def test_legacy_status_report_updates_compliance_without_execution(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    upload(api, NODE)
    api.create_document(Name='compliance-metadata', DocumentType='Command',
                        Content=json.dumps({'schemaVersion': '1.2', 'runtimeConfig': {}}))
    args = dict(InstanceId=NODE, Name='compliance-metadata')
    association_id = api.create_association(**args)['AssociationDescription']['AssociationId']
    assert items(api) == []
    for state, expected in [('Success', 'COMPLIANT'), ('Failed', 'NON_COMPLIANT')]:
        api.update_association_status(**args, AssociationStatus={
            'Name': state, 'Message': state, 'Date': datetime.now(timezone.utc)})
        row, = items(api)
        assert row['Id'] == association_id and row['Status'] == expected
    assert api.describe_automation_executions()['AutomationExecutionMetadataList'] == []
    api.delete_association(**args)
    assert items(api) == []
