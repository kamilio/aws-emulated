"""Compliance reports expose the documented SSM inventory views."""
from datetime import datetime

from test_ssm import client
from test_ssm_compliance import LATER, NODE, OTHER, STAMP, TYPE, item, report
from test_ssm_instances import upload


ITEM = 'AWS:ComplianceItem'
SUMMARY = 'AWS:ComplianceSummary'
SEVERITIES = ('Critical', 'High', 'Medium', 'Low', 'Informational', 'Unspecified')


def test_compliance_inventory_items_and_patch_details(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    upload(api, NODE)
    report(api, NODE, [item('quality', 'NON_COMPLIANT', 'HIGH')])
    details = dict(Classification='SecurityUpdates', PatchBaselineId='pb-0123456789abcdef0',
                   PatchSeverity='Important', PatchState='Installed', PatchGroup='workers',
                   InstalledTime='2026-01-02T03:04:05Z', CVEIds='CVE-2026-1234',
                   DetailedText='Security update', DetailedLink='https://example.com/update')
    patch = dict(item('patch'), Details=details)
    api.put_compliance_items(
        ResourceId=NODE, ResourceType='ManagedInstance', ComplianceType='Patch',
        ExecutionSummary=dict(ExecutionTime=STAMP, ExecutionId='patch-1',
                              ExecutionType='Command'), Items=[patch])
    listed = api.list_inventory_entries(InstanceId=NODE, TypeName=ITEM)
    assert listed['TypeName'] == ITEM
    assert listed['SchemaVersion'] == '1.0'
    rows = {row['Id']: row for row in listed['Entries']}
    assert set(rows) == {'quality', 'patch'}
    quality = rows['quality']
    for key, value in dict(ComplianceType=TYPE, Id='quality', Title='quality',
                           Status='NON_COMPLIANT', Severity='HIGH',
                           ExecutionId='quality-1', ExecutionType='QualityCheck').items():
        assert quality[key] == value
    assert datetime.fromisoformat(quality['ExecutionTime'].replace('Z', '+00:00')) == STAMP
    for key, value in details.items():
        assert rows['patch'][key] == value
    assert rows['patch']['ComplianceType'] == 'Patch'
    assert rows['patch']['ExecutionId'] == 'patch-1'
    assert all(isinstance(value, str) for row in rows.values() for value in row.values())
    entity, = api.get_inventory(ResultAttributes=[{'TypeName': ITEM}])['Entities']
    assert entity['Id'] == NODE
    assert {row['Id']: row for row in entity['Data'][ITEM]['Content']} == rows
    filtered = api.list_inventory_entries(InstanceId=NODE, TypeName=ITEM, Filters=[
        dict(Key=ITEM + '.ComplianceType', Type='Equal', Values=['Patch'])])
    assert filtered['Entries'] == [rows['patch']]


def test_compliance_inventory_severity_counts_and_schema(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    upload(api, NODE)
    reports = [item(f'{status}-{severity}-{index}', status, severity.upper())
               for status in ('COMPLIANT', 'NON_COMPLIANT')
               for index, severity in enumerate(SEVERITIES)]
    report(api, NODE, reports)
    summary, = api.list_inventory_entries(InstanceId=NODE, TypeName=SUMMARY)['Entries']
    assert summary['ComplianceType'] == TYPE
    assert summary['Status'] == 'NON_COMPLIANT'
    assert summary['OverallSeverity'] == 'CRITICAL'
    assert summary['ExecutionId'] == 'quality-1'
    assert summary['ExecutionType'] == 'QualityCheck'
    assert datetime.fromisoformat(summary['ExecutionTime'].replace('Z', '+00:00')) == STAMP
    counts = {prefix + severity + 'Count'
              for prefix in ('Compliant', 'NonCompliant') for severity in SEVERITIES}
    assert {key: summary[key] for key in counts} == dict.fromkeys(counts, '1')
    schema, = api.get_inventory_schema(TypeName=SUMMARY)['Schemas']
    assert schema['Version'] == '1.0'
    attributes = {row['Name']: row['DataType'] for row in schema['Attributes']}
    assert {key: attributes[key] for key in counts} == dict.fromkeys(counts, 'number')
    assert attributes['ComplianceType'] == attributes['ExecutionTime'] == 'string'
    schema, = api.get_inventory_schema(TypeName=ITEM)['Schemas']
    attributes = {row['Name']: row['DataType'] for row in schema['Attributes']}
    for name in ('Id', 'Title', 'Status', 'Severity', 'ComplianceType', 'ExecutionTime',
                 'ExecutionId', 'ExecutionType', 'PatchState', 'PatchBaselineId', 'CVEIds'):
        assert attributes[name] == 'string'


def test_compliance_inventory_cross_type_filters(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    upload(api, NODE, platform='Linux')
    upload(api, OTHER, platform='Windows')
    report(api, NODE, [item(str(index), 'NON_COMPLIANT', 'HIGH') for index in range(12)])
    report(api, OTHER, [item('windows', 'NON_COMPLIANT', 'HIGH')])
    filters = [dict(Key=SUMMARY + '.NonCompliantHighCount', Type='GreaterThan', Values=['2']),
               dict(Key='AWS:InstanceInformation.PlatformType', Type='Equal', Values=['Linux'])]
    entity, = api.get_inventory(Filters=filters, ResultAttributes=[{'TypeName': ITEM}])['Entities']
    assert entity['Id'] == NODE
    assert len(entity['Data'][ITEM]['Content']) == 12
    entities = api.get_inventory(Filters=[
        dict(Key=ITEM + '.Status', Type='Equal', Values=['NON_COMPLIANT']),
        dict(Key='AWS:InstanceInformation.PlatformType', Type='Equal', Values=['Windows'])],
        ResultAttributes=[{'TypeName': SUMMARY}])['Entities']
    entity, = entities
    assert entity['Id'] == OTHER
    assert entity['Data'][SUMMARY]['Content'][0]['NonCompliantHighCount'] == '1'
    filters[1]['Values'] = ['Windows']
    assert api.get_inventory(Filters=filters)['Entities'] == []


def test_compliance_inventory_replacement_clear_scope_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    upload(api, NODE)
    report(api, NODE, [item('old'), item('failure', 'NON_COMPLIANT', 'HIGH')])
    api.put_compliance_items(
        ResourceId=NODE, ResourceType='ManagedInstance', ComplianceType=TYPE,
        ExecutionSummary={'ExecutionTime': LATER}, Items=[item('replacement')])
    before = {}
    for kind in (ITEM, SUMMARY):
        before[kind] = api.list_inventory_entries(InstanceId=NODE, TypeName=kind)['Entries']
    row, = before[ITEM]
    assert row['Id'] == 'replacement'
    assert datetime.fromisoformat(row['ExecutionTime'].replace('Z', '+00:00')) == LATER
    summary, = before[SUMMARY]
    assert summary['Status'] == 'COMPLIANT'
    assert summary['CompliantLowCount'] == '1'
    assert summary['NonCompliantHighCount'] == '0'
    process.terminate()
    process.wait(timeout=15)
    emulator()
    for kind in (ITEM, SUMMARY):
        assert api.list_inventory_entries(InstanceId=NODE, TypeName=kind)['Entries'] == before[kind]
    for scoped in (client(endpoint, region='us-west-2'),
                   client(endpoint, account='111111111111')):
        upload(scoped, NODE)
        for kind in (ITEM, SUMMARY):
            assert scoped.list_inventory_entries(InstanceId=NODE, TypeName=kind)['Entries'] == []
            assert scoped.get_inventory(ResultAttributes=[{'TypeName': kind}])['Entities'] == []
    report(api, NODE, [])
    for kind in (ITEM, SUMMARY):
        assert api.list_inventory_entries(InstanceId=NODE, TypeName=kind)['Entries'] == []
        assert api.get_inventory(ResultAttributes=[{'TypeName': kind}])['Entities'] == []
