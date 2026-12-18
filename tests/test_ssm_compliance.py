"""Custom compliance reports replace items and summarize managed resources."""
from datetime import datetime, timezone

from test_launch_templates import error
from test_ssm import client
from test_ssm_instances import upload


STAMP = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
LATER = datetime(2026, 1, 3, 3, 4, 5, tzinfo=timezone.utc)
TYPE = 'Custom:Quality'
NODE = 'i-0123456789abcdef0'
OTHER = 'mi-0123456789abcdef0'


def report(api, node, items, **kwargs):
    return api.put_compliance_items(
        ResourceId=node, ResourceType='ManagedInstance', ComplianceType=TYPE,
        ExecutionSummary=dict(ExecutionTime=STAMP, ExecutionId='quality-1',
                              ExecutionType='QualityCheck'),
        Items=items, **kwargs)


def item(identifier, status='COMPLIANT', severity='LOW'):
    return dict(Id=identifier, Title=identifier, Status=status, Severity=severity,
                Details={'rule': identifier})


def rows(api, node=NODE, **kwargs):
    return api.list_compliance_items(
        ResourceIds=[node], ResourceTypes=['ManagedInstance'], **kwargs)['ComplianceItems']


def test_compliance_replace_hash_clear_restart_and_scope(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    upload(api, NODE)
    report(api, NODE, [item('one'), item('two', 'NON_COMPLIANT', 'HIGH')],
           ItemContentHash='first')
    before = rows(api)
    assert {row['Id'] for row in before} == {'one', 'two'}
    for row in before:
        assert row['ResourceId'] == NODE
        assert row['ResourceType'] == 'ManagedInstance'
        assert row['ComplianceType'] == TYPE
        assert row['ExecutionSummary'] == dict(
            ExecutionTime=STAMP, ExecutionId='quality-1', ExecutionType='QualityCheck')
        assert row['Details'] == {'rule': row['Id']}
    report(api, NODE, [item('ignored')], ItemContentHash='first')
    assert rows(api) == before
    api.put_compliance_items(
        ResourceId=NODE, ResourceType='ManagedInstance', ComplianceType=TYPE,
        ExecutionSummary={'ExecutionTime': LATER}, Items=[item('replacement')],
        ItemContentHash='second')
    replaced = rows(api)
    assert [row['Id'] for row in replaced] == ['replacement']
    assert replaced[0]['ExecutionSummary']['ExecutionTime'] == LATER
    process.terminate()
    process.wait(timeout=15)
    emulator()
    assert rows(api) == replaced
    for other in (client(endpoint, region='us-west-2'),
                  client(endpoint, account='111111111111')):
        assert rows(other) == []
        assert other.list_resource_compliance_summaries()['ResourceComplianceSummaryItems'] == []
        assert other.list_compliance_summaries()['ComplianceSummaryItems'] == []
    report(api, NODE, [], ItemContentHash='empty')
    assert rows(api) == []
    assert api.list_resource_compliance_summaries()['ResourceComplianceSummaryItems'] == []
    assert api.list_compliance_summaries()['ComplianceSummaryItems'] == []


def test_compliance_resource_and_aggregate_counts_filters(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    upload(api, NODE)
    upload(api, OTHER)
    report(api, NODE, [item('low-1'), item('low-2'),
                      item('critical', 'NON_COMPLIANT', 'CRITICAL'),
                      item('high-1', 'NON_COMPLIANT', 'HIGH'),
                      item('high-2', 'NON_COMPLIANT', 'HIGH')])
    report(api, OTHER, [item('medium-1', severity='MEDIUM'),
                       item('medium-2', severity='MEDIUM')])
    filters = [dict(Key='ComplianceType', Values=[TYPE], Type='EQUAL')]
    selected = rows(api, Filters=filters + [dict(Key='Status', Values=['NON_COMPLIANT'], Type='EQUAL')])
    assert {row['Id'] for row in selected} == {'critical', 'high-1', 'high-2'}
    assert rows(api, Filters=[dict(Key='ComplianceType', Values=['Custom:Other'], Type='EQUAL')]) == []
    resources = {row['ResourceId']: row for row in api.list_resource_compliance_summaries(
        Filters=filters)['ResourceComplianceSummaryItems']}
    assert set(resources) == {NODE, OTHER}
    first = resources[NODE]
    assert first['Status'] == 'NON_COMPLIANT'
    assert first['OverallSeverity'] == 'CRITICAL'
    assert first['CompliantSummary']['CompliantCount'] == 2
    assert first['CompliantSummary']['SeveritySummary']['LowCount'] == 2
    assert first['NonCompliantSummary']['NonCompliantCount'] == 3
    assert first['NonCompliantSummary']['SeveritySummary']['CriticalCount'] == 1
    assert first['NonCompliantSummary']['SeveritySummary']['HighCount'] == 2
    assert resources[OTHER]['Status'] == 'COMPLIANT'
    assert resources[OTHER]['CompliantSummary']['CompliantCount'] == 2
    assert resources[OTHER]['CompliantSummary']['SeveritySummary']['MediumCount'] == 2
    selected = api.list_resource_compliance_summaries(Filters=filters + [
        dict(Key='Status', Values=['NON_COMPLIANT'], Type='EQUAL')])
    assert [row['ResourceId'] for row in selected['ResourceComplianceSummaryItems']] == [NODE]
    summaries = api.list_compliance_summaries(Filters=filters)['ComplianceSummaryItems']
    assert len(summaries) == 1
    summary = summaries[0]
    assert summary['ComplianceType'] == TYPE
    assert summary['CompliantSummary']['CompliantCount'] == 1
    assert summary['NonCompliantSummary']['NonCompliantCount'] == 1
    assert summary['CompliantSummary']['SeveritySummary']['MediumCount'] == 1
    assert summary['NonCompliantSummary']['SeveritySummary']['CriticalCount'] == 1
    assert api.list_compliance_summaries(Filters=[dict(
        Key='ComplianceType', Values=['Custom:Other'], Type='EQUAL')])['ComplianceSummaryItems'] == []


def test_compliance_paging_and_validation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    upload(api, NODE)
    upload(api, OTHER)
    report(api, NODE, [item('one'), item('two'), item('three')])
    report(api, OTHER, [item('four')])
    first = api.list_compliance_items(ResourceIds=[NODE], MaxResults=1)
    remaining = api.list_compliance_items(ResourceIds=[NODE], MaxResults=2,
                                          NextToken=first['NextToken'])
    assert {row['Id'] for row in first['ComplianceItems'] + remaining['ComplianceItems']} == {
        'one', 'two', 'three'}
    assert 'NextToken' not in remaining
    first = api.list_resource_compliance_summaries(MaxResults=1)
    remaining = api.list_resource_compliance_summaries(MaxResults=1, NextToken=first['NextToken'])
    assert {row['ResourceId'] for row in first['ResourceComplianceSummaryItems'] +
            remaining['ResourceComplianceSummaryItems']} == {NODE, OTHER}
    assert 'NextToken' not in remaining
    error('InvalidResourceId', api.list_compliance_items, ResourceIds=[NODE, OTHER])
    error('InvalidResourceType', api.list_compliance_items, ResourceIds=[NODE],
          ResourceTypes=['EC2Instance'])
    error('InvalidResourceType', api.put_compliance_items, ResourceId=NODE,
          ResourceType='EC2Instance', ComplianceType=TYPE,
          ExecutionSummary={'ExecutionTime': STAMP}, Items=[item('invalid')])
    assert {row['Id'] for row in rows(api)} == {'one', 'two', 'three'}
    error('InvalidItemContentException', report, api=api, node=NODE, items=[item('partial')],
          UploadType='PARTIAL')
    for operation in (api.list_compliance_items, api.list_resource_compliance_summaries,
                      api.list_compliance_summaries):
        error('InvalidFilter', operation,
              Filters=[dict(Key='Unsupported', Values=['value'], Type='EQUAL')])
    api.put_compliance_items(
        ResourceId=NODE, ResourceType='ManagedInstance', ComplianceType='Custom:Format',
        ExecutionSummary={'ExecutionTime': STAMP}, Items=[item('format')])
    first = api.list_compliance_summaries(MaxResults=1)
    remaining = api.list_compliance_summaries(MaxResults=1, NextToken=first['NextToken'])
    assert {row['ComplianceType'] for row in first['ComplianceSummaryItems'] +
            remaining['ComplianceSummaryItems']} == {TYPE, 'Custom:Format'}
    assert 'NextToken' not in remaining


def test_patch_reports_and_custom_quota_are_independent(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    upload(api, NODE)
    args = dict(ResourceId=NODE, ResourceType='ManagedInstance', ExecutionSummary={'ExecutionTime': STAMP})
    api.put_compliance_items(**args, ComplianceType='Patch', Items=[item('update-1')])
    for index in range(10):
        api.put_compliance_items(**args, ComplianceType=f'Custom:Check{index}', Items=[item('rule')])
    error('ComplianceTypeCountLimitExceededException', api.put_compliance_items,
          **args, ComplianceType='Custom:Extra', Items=[item('extra')])
    api.put_compliance_items(**args, ComplianceType='Custom:Check1', Items=[])
    api.put_compliance_items(**args, ComplianceType='Custom:Extra', Items=[item('extra')])
    assert len(rows(api)) == 11
    assert [v['Id'] for v in rows(api, Filters=[
        dict(Key='ComplianceType', Values=['Custom:'], Type='BEGIN_WITH'),
        dict(Key='Id', Values=['rule', 'excluded'], Type='NOT_EQUAL')])] == ['extra']
    selected = rows(api, Filters=[
        dict(Key='ComplianceType', Values=['Patch'], Type='EQUAL'),
        dict(Key='ExecutionTime', Values=['2026-01-01T00:00:00Z'], Type='GREATER_THAN')])
    assert [v['Id'] for v in selected] == ['update-1']
    error('InvalidFilter', api.list_compliance_items,
          Filters=[dict(Key='ExecutionTime', Values=['invalid'], Type='LESS_THAN')])


def test_report_replacement_rejects_invalid_tail_atomically(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    upload(api, NODE)
    report(api, NODE, [item('original')])
    error('InvalidItemContentException', report, api=api, node=NODE,
          items=[item('first'), item('invalid', severity='UNKNOWN')])
    assert [row['Id'] for row in rows(api)] == ['original']
    report(api, NODE, [item(str(i)) for i in range(10000)])
    summary, = api.list_resource_compliance_summaries()['ResourceComplianceSummaryItems']
    assert summary['CompliantSummary']['CompliantCount'] == 10000
    overall, = api.list_compliance_summaries()['ComplianceSummaryItems']
    assert overall['CompliantSummary']['CompliantCount'] == 1
