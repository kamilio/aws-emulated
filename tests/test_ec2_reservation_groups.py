import pytest

from test_discovered_logs import services
from test_ec2_acls import failure
from test_ec2_reservation_transfers import reserve
from test_resourcegroups_settings import CONFIGURATION, client


@pytest.fixture(params=['combined', 'separate'])
def reservation_groups(request):
    combined = request.param == 'combined'
    start = request.getfixturevalue('emulator' if combined else 'services')

    def connect():
        if combined:
            _, ec2_endpoint, _ = start()
            groups_endpoint = ec2_endpoint
        else:
            _, ec2_endpoint, _ = start('ec2')
            _, groups_endpoint, _ = start('resource-groups')
        return client('ec2', ec2_endpoint), client('resource-groups', groups_endpoint)

    def restart():
        start.stop()
        return connect()

    return *connect(), restart


def test_reservation_groups_follow_membership_and_group_deletion(reservation_groups):
    ec2, groups, restart = reservation_groups
    reservation = reserve(ec2)
    rid, arn = reservation['CapacityReservationId'], reservation['CapacityReservationArn']
    empty = ec2.get_groups_for_capacity_reservation(CapacityReservationId=rid)
    assert empty.get('CapacityReservationGroups', []) == []
    assert not empty.get('NextToken')
    pool = groups.create_group(Name='pool', Configuration=CONFIGURATION)['Group']['GroupArn']
    unrelated = groups.create_group(Name='unrelated', Configuration=CONFIGURATION)['Group']['GroupArn']
    other = reserve(ec2)
    assert groups.group_resources(Group=unrelated, ResourceArns=[other['CapacityReservationArn']])['Succeeded'] == [other['CapacityReservationArn']]
    assert groups.group_resources(Group=pool, ResourceArns=[arn])['Succeeded'] == [arn]
    expected = [{'GroupArn': pool, 'OwnerId': reservation['OwnerId']}]
    assert ec2.get_groups_for_capacity_reservation(CapacityReservationId=rid)['CapacityReservationGroups'] == expected
    ec2, groups = restart()
    assert ec2.get_groups_for_capacity_reservation(CapacityReservationId=rid)['CapacityReservationGroups'] == expected
    assert groups.ungroup_resources(Group=pool, ResourceArns=[arn])['Succeeded'] == [arn]
    assert ec2.get_groups_for_capacity_reservation(CapacityReservationId=rid).get('CapacityReservationGroups', []) == []
    groups.group_resources(Group=pool, ResourceArns=[arn])
    assert ec2.get_groups_for_capacity_reservation(CapacityReservationId=rid)['CapacityReservationGroups'] == expected
    groups.delete_group(Group=pool)
    assert ec2.get_groups_for_capacity_reservation(CapacityReservationId=rid).get('CapacityReservationGroups', []) == []
    groups.create_group(Name='pool', Configuration=CONFIGURATION)
    assert ec2.get_groups_for_capacity_reservation(CapacityReservationId=rid).get('CapacityReservationGroups', []) == []


def test_reservation_groups_pagination_tokens_and_restart(reservation_groups):
    ec2, groups, restart = reservation_groups
    reservation = reserve(ec2)
    rid = reservation['CapacityReservationId']
    expected = []
    for name in ['pool-c', 'pool-a', 'pool-b']:
        pool = groups.create_group(Name=name, Configuration=CONFIGURATION)['Group']['GroupArn']
        groups.group_resources(Group=pool, ResourceArns=[reservation['CapacityReservationArn']])
        expected.append({'GroupArn': pool, 'OwnerId': reservation['OwnerId']})
    first = ec2.get_groups_for_capacity_reservation(CapacityReservationId=rid, MaxResults=1)
    assert len(first['CapacityReservationGroups']) == 1
    token = first['NextToken']
    other_id = reserve(ec2)['CapacityReservationId']
    failure('InvalidNextToken', ec2.get_groups_for_capacity_reservation,
            CapacityReservationId=other_id, MaxResults=1, NextToken=token)
    other_ec2 = client('ec2', ec2.meta.endpoint_url, account='222222222222')
    other_account_id = reserve(other_ec2)['CapacityReservationId']
    failure('InvalidNextToken', other_ec2.get_groups_for_capacity_reservation,
            CapacityReservationId=other_account_id, MaxResults=1, NextToken=token)
    failure('InvalidNextToken', ec2.get_groups_for_capacity_reservation,
            CapacityReservationId=rid, MaxResults=1, NextToken='invalid-token')
    ec2, groups = restart()
    found = list(first['CapacityReservationGroups'])
    for index in range(2):
        page = ec2.get_groups_for_capacity_reservation(CapacityReservationId=rid, MaxResults=1, NextToken=token)
        assert len(page['CapacityReservationGroups']) == 1
        found.extend(page['CapacityReservationGroups'])
        token = page.get('NextToken')
        assert bool(token) == (index == 0)
    assert sorted(found, key=lambda row: row['GroupArn']) == sorted(expected, key=lambda row: row['GroupArn'])


def test_reservation_groups_missing_id_and_account_boundaries(reservation_groups):
    ec2, groups, _ = reservation_groups
    other_ec2 = client('ec2', ec2.meta.endpoint_url, account='222222222222')
    other_groups = client('resource-groups', groups.meta.endpoint_url, account='222222222222')
    reservations = [reserve(ec2), reserve(other_ec2)]
    for api, group_api, reservation in zip([ec2, other_ec2], [groups, other_groups], reservations):
        pool = group_api.create_group(Name='pool', Configuration=CONFIGURATION)['Group']['GroupArn']
        group_api.group_resources(Group=pool, ResourceArns=[reservation['CapacityReservationArn']])
        result = api.get_groups_for_capacity_reservation(CapacityReservationId=reservation['CapacityReservationId'])
        assert result['CapacityReservationGroups'] == [{'GroupArn': pool, 'OwnerId': reservation['OwnerId']}]
        failure('InvalidCapacityReservationId.NotFound', api.get_groups_for_capacity_reservation,
                CapacityReservationId='cr-fffffffffffffffff')
    for api, reservation in [(ec2, reservations[1]), (other_ec2, reservations[0])]:
        failure('InvalidCapacityReservationId.NotFound', api.get_groups_for_capacity_reservation,
                CapacityReservationId=reservation['CapacityReservationId'])


def test_pool_configuration_and_tag_edits_preserve_membership(reservation_groups):
    ec2, groups, restart = reservation_groups
    reservation = reserve(ec2)
    rid = reservation['CapacityReservationId']
    arn = groups.create_group(Name='compute', Configuration=CONFIGURATION)['Group']['GroupArn']
    groups.group_resources(Group=arn, ResourceArns=[reservation['CapacityReservationArn']])
    changed = groups.update_group(Group=arn, Description='Worker capacity')['Group']
    assert changed['Description'] == 'Worker capacity'
    groups.tag(Arn=arn, Tags={'team': 'compute', 'stage': 'test'})
    groups.untag(Arn=arn, Keys=['stage'])
    response = groups.put_group_configuration(Group=arn, Configuration=CONFIGURATION[::-1])
    assert response['ResponseMetadata']['HTTPStatusCode'] == 202
    ec2, groups = restart()
    assert groups.get_group(Group='compute')['Group'] == changed
    assert groups.get_tags(Arn=arn)['Tags'] == {'team': 'compute'}
    config = groups.get_group_configuration(Group=arn)['GroupConfiguration']
    assert config['Configuration'] == CONFIGURATION
    result = ec2.get_groups_for_capacity_reservation(CapacityReservationId=rid)
    assert result['CapacityReservationGroups'] == [{'GroupArn': arn, 'OwnerId': reservation['OwnerId']}]


def test_unavailable_group_owner_does_not_report_empty_membership(services):
    _, endpoint, _ = services('ec2')
    owner, group_endpoint, _ = services('resource-groups')
    ec2 = client('ec2', endpoint)
    groups = client('resource-groups', group_endpoint)
    reservation = reserve(ec2)
    rid = reservation['CapacityReservationId']
    arn = groups.create_group(Name='independent', Configuration=CONFIGURATION)['Group']['GroupArn']
    groups.group_resources(Group=arn, ResourceArns=[reservation['CapacityReservationArn']])
    owner.terminate()
    owner.wait(timeout=10)
    failure('InternalError', ec2.get_groups_for_capacity_reservation, CapacityReservationId=rid)
    services('resource-groups')
    result = ec2.get_groups_for_capacity_reservation(CapacityReservationId=rid)
    assert result['CapacityReservationGroups'] == [{'GroupArn': arn, 'OwnerId': reservation['OwnerId']}]
