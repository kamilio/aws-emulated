"""Instance descriptions summarize current associations and reported outcomes."""
from datetime import datetime, timezone

import pytest

from test_ssm import client
from test_ssm_association_inventory import association, runbook
from test_ssm_association_legacy import NODE, document
from test_ssm_associations import completed
from test_ssm_instances import upload


OTHER = 'i-1123456789abcdef0'


@pytest.mark.parametrize('operation,result_key,filter_key', [
    ('describe_instance_information', 'InstanceInformationList', 'Filters'),
    ('describe_instance_properties', 'InstanceProperties', 'FiltersWithOperator'),
])
def test_legacy_instance_association_overview(emulator, operation, result_key, filter_key):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    describe = getattr(api, operation)
    upload(api, NODE)
    upload(api, OTHER)
    document(api)
    document(api, 'second-metadata')
    args = dict(Name='legacy-metadata', InstanceId=NODE)
    api.create_association(**args)
    second = api.create_association(Name='second-metadata', InstanceId=NODE)['AssociationDescription']
    rows = {row['InstanceId']: row for row in describe()[result_key]}
    assert rows[NODE]['AssociationStatus'] == 'Pending'
    assert rows[NODE]['AssociationOverview']['InstanceAssociationStatusAggregatedCount'] == {'Pending': 2}
    assert 'AssociationStatus' not in rows[OTHER]
    assert 'AssociationOverview' not in rows[OTHER]
    api.delete_association(AssociationId=second['AssociationId'])

    for state, day in [('Pending', None), ('Success', 1), ('Failed', 2)]:
        if day is not None:
            api.update_association_status(**args, AssociationStatus=dict(
                Name=state, Date=datetime(2026, 1, day, tzinfo=timezone.utc),
                Message=f'Agent reported {state}',
            ))
        rows = describe(**{filter_key: [dict(Key='AssociationStatus', Values=[state])]})[result_key]
        assert [row['InstanceId'] for row in rows] == [NODE]
        assert rows[0]['AssociationStatus'] == state
        assert rows[0]['AssociationOverview']['InstanceAssociationStatusAggregatedCount'] == {state: 1}
        if day:
            assert rows[0]['LastAssociationExecutionDate'] == datetime(2026, 1, day, tzinfo=timezone.utc)
            assert rows[0]['LastSuccessfulAssociationExecutionDate'] == datetime(2026, 1, 1, tzinfo=timezone.utc)
        absent = 'Success' if state != 'Success' else 'Pending'
        assert describe(**{filter_key: [dict(Key='AssociationStatus', Values=[absent])]})[result_key] == []

    if operation == 'describe_instance_properties':
        rows = describe(InstancePropertyFilterList=[
            dict(key='DocumentName', valueSet=['legacy-metadata']),
            dict(key='AssociationStatus', valueSet=['Failed']),
        ])[result_key]
        assert [row['InstanceId'] for row in rows] == [NODE]
        assert describe(InstancePropertyFilterList=[
            dict(key='DocumentName', valueSet=['second-metadata']),
        ])[result_key] == []

    api.delete_association(**args)
    rows = describe()[result_key]
    assert {row['InstanceId'] for row in rows} == {NODE, OTHER}
    assert all('AssociationStatus' not in row and 'AssociationOverview' not in row for row in rows)
    assert describe(**{filter_key: [dict(Key='AssociationStatus', Values=['Failed'])]})[result_key] == []
    if operation == 'describe_instance_properties':
        assert describe(InstancePropertyFilterList=[
            dict(key='DocumentName', valueSet=['legacy-metadata']),
        ])[result_key] == []


@pytest.mark.parametrize('operation,result_key,filter_key', [
    ('describe_instance_information', 'InstanceInformationList', 'Filters'),
    ('describe_instance_properties', 'InstanceProperties', 'FiltersWithOperator'),
])
def test_automation_target_instance_association_overview(emulator, operation, result_key, filter_key):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    upload(api, NODE)
    upload(api, OTHER)
    runbook(api)
    association_id = association(api, [{'Key': 'InstanceIds', 'Values': [NODE]}])
    completed(api, association_id, 1)
    describe = getattr(api, operation)
    rows = describe(**{filter_key: [dict(Key='AssociationStatus', Values=['Success'])]})[result_key]
    assert [row['InstanceId'] for row in rows] == [NODE]
    assert rows[0]['AssociationStatus'] == 'Success'
    assert rows[0]['AssociationOverview']['InstanceAssociationStatusAggregatedCount'] == {'Success': 1}
    api.start_associations_once(AssociationIds=[association_id])
    completed(api, association_id, 2)
    rows = describe(**{filter_key: [dict(Key='AssociationStatus', Values=['Success'])]})[result_key]
    assert rows[0]['AssociationOverview']['InstanceAssociationStatusAggregatedCount'] == {'Success': 1}
    api.delete_association(AssociationId=association_id)
    assert describe(**{filter_key: [dict(Key='AssociationStatus', Values=['Success'])]})[result_key] == []


def test_explicit_ids_select_ec2_and_managed_nodes_only(emulator):
    from test_launch_templates import error
    from test_ssm_association_inventory import assert_targets

    _, endpoint, _ = emulator()
    api = client(endpoint)
    managed = 'mi-0123456789abcdef0'
    for node in (NODE, OTHER, managed):
        upload(api, node)
    runbook(api)
    for values in ([NODE, '*'], ['invalid']):
        error('InvalidTarget', association, api=api, targets=[{'Key': 'InstanceIds', 'Values': values}])
    association_id = association(api, [{'Key': 'InstanceIds', 'Values': [NODE, managed]}])
    run, = completed(api, association_id, 1)
    assert_targets(api, association_id, run, {NODE, managed})
    rows = api.describe_instance_properties(FiltersWithOperator=[
        dict(Key='AssociationStatus', Values=['Success'])])['InstanceProperties']
    assert {row['InstanceId'] for row in rows} == {NODE, managed}
