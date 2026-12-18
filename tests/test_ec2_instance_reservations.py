import json
import sqlite3

import pytest

from test_discovered_logs import services
from test_resourcegroups_queries import query
from test_ec2_acls import client, failure
from test_ec2_reservation_transfers import reserve, reservations, usage
from test_resourcegroups_settings import CONFIGURATION, client as groups_client


@pytest.fixture
def stopped(emulator):
    _, endpoint, database = emulator()
    return seed(endpoint, database)


def seed(endpoint, database):
    api = client(endpoint)
    reservation = reserve(api, 2)
    iid = 'i-0123456789abcdef0'
    # Only persisted metadata is needed; no guest is launched.
    instance = dict(instanceId=iid, reservationId='r-0123456789abcdef0',
                    instanceState={'name': 'stopped', 'code': 80}, instanceType='t3.micro',
                    placement={'availabilityZone': 'us-east-1a', 'tenancy': 'default'},
                    capacityReservationSpecification={'capacityReservationPreference': 'open'})
    with sqlite3.connect(database) as db:
        db.execute("INSERT INTO ec2_resources(account, region, kind, id, document) "
                   "VALUES (?, 'us-east-1', 'instance', ?, ?)",
                   (reservation['OwnerId'], iid, json.dumps(instance)))
    return api, iid, reservation['CapacityReservationId'], database


def instance(api, iid):
    return api.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]


def test_settings_replace_previous_target_survive_restart_and_do_not_consume_capacity(stopped, emulator):
    api, iid, rid, _ = stopped
    groups = groups_client('resource-groups', api.meta.endpoint_url)
    pool = groups.create_group(Name='reservation-pool', Configuration=CONFIGURATION)['Group']['GroupArn']
    arn = reservations(api)[rid]['CapacityReservationArn']
    assert groups.group_resources(Group=pool, ResourceArns=[arn])['Succeeded'] == [arn]
    direct = {'CapacityReservationId': rid}
    group = {'CapacityReservationResourceGroupArn': pool}
    settings = [
        {'CapacityReservationTarget': direct},
        {'CapacityReservationPreference': 'none'},
        {'CapacityReservationPreference': 'open'},
        {'CapacityReservationPreference': 'capacity-reservations-only'},
        {'CapacityReservationPreference': 'capacity-reservations-only', 'CapacityReservationTarget': direct},
        {'CapacityReservationTarget': group},
        {'CapacityReservationPreference': 'capacity-reservations-only', 'CapacityReservationTarget': group},
        {'CapacityReservationPreference': 'open'},
    ]
    for specification in settings:
        result = api.modify_instance_capacity_reservation_attributes(
            InstanceId=iid, CapacityReservationSpecification=specification)
        assert result['Return'] is True
        for restart in (False, True):
            if restart:
                emulator.stop()
                emulator()
            saved = instance(api, iid)
            assert saved['CapacityReservationSpecification'] == specification
            assert saved['State'] == {'Code': 80, 'Name': 'stopped'}
            assert not saved.get('CapacityReservationId')
            usage(api, rid, 2)


@pytest.mark.parametrize('different', [
    {'InstanceType': 't3.small'}, {'InstancePlatform': 'Windows'},
    {'AvailabilityZone': 'us-east-1b'}, {'Tenancy': 'dedicated'},
])
def test_mismatched_direct_target_preserves_previous_settings(stopped, different):
    api, iid, rid, _ = stopped
    api.modify_instance_capacity_reservation_attributes(
        InstanceId=iid, CapacityReservationSpecification={'CapacityReservationTarget': {'CapacityReservationId': rid}})
    other = reserve(api, **different)['CapacityReservationId']
    before, capacity = instance(api, iid), reservations(api)
    failure('InvalidParameterValue', api.modify_instance_capacity_reservation_attributes,
            InstanceId=iid, CapacityReservationSpecification={'CapacityReservationTarget': {'CapacityReservationId': other}})
    assert instance(api, iid) == before
    assert reservations(api) == capacity


def test_missing_target_and_incompatible_settings_preserve_previous_state(stopped):
    api, iid, rid, _ = stopped
    target = {'CapacityReservationId': rid}
    api.modify_instance_capacity_reservation_attributes(
        InstanceId=iid, CapacityReservationSpecification={'CapacityReservationTarget': target})
    before, capacity = instance(api, iid), reservations(api)
    for code, specification in [
        ('InvalidCapacityReservationId.NotFound', {'CapacityReservationTarget': {'CapacityReservationId': 'cr-fffffffffffffffff'}}),
        ('InvalidParameterCombination', {'CapacityReservationPreference': 'none', 'CapacityReservationTarget': target}),
        ('InvalidParameterCombination', {'CapacityReservationTarget': dict(target,
            CapacityReservationResourceGroupArn='arn:aws:resource-groups:us-east-1:123456789012:group/pool')}),
        ('InvalidParameterValue', {'CapacityReservationPreference': 'invalid'}),
    ]:
        failure(code, api.modify_instance_capacity_reservation_attributes,
                InstanceId=iid, CapacityReservationSpecification=specification)
        assert instance(api, iid) == before
        assert reservations(api) == capacity


@pytest.mark.parametrize('state,code', [('pending', 0), ('running', 16), ('shutting-down', 32),
                                        ('terminated', 48), ('stopping', 64)])
def test_ineligible_states_reject_change_to_none(stopped, state, code):
    api, iid, rid, database = stopped
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ec2_resources SET document=json_set(document, '$.instanceState.name', ?, "
                   "'$.instanceState.code', ?) WHERE kind='instance' AND id=?", (state, code, iid))
    before, capacity = instance(api, iid), reservations(api)
    failure('IncorrectInstanceState', api.modify_instance_capacity_reservation_attributes,
            InstanceId=iid, CapacityReservationSpecification={'CapacityReservationPreference': 'none'})
    assert instance(api, iid) == before
    assert reservations(api) == capacity


def test_pool_owner_is_resolved_and_cleared_on_replacement(services):
    _, endpoint, database = services('ec2')
    process, group_endpoint, _ = services('resource-groups')
    api, iid, rid, _ = seed(endpoint, database)
    groups = groups_client('resource-groups', group_endpoint)
    pool = groups.create_group(Name='pool', Configuration=CONFIGURATION)['Group']['GroupArn']
    dynamic = groups.create_group(Name='dynamic', ResourceQuery=query())['Group']['GroupArn']

    def target(arn):
        return {'CapacityReservationTarget': {'CapacityReservationResourceGroupArn': arn}}

    def modify(spec):
        return api.modify_instance_capacity_reservation_attributes(
            InstanceId=iid, CapacityReservationSpecification=spec)

    def owner():
        with sqlite3.connect(database) as db:
            return db.execute("SELECT json_extract(attributes, '$.capacityGroupOwner') FROM ec2_resources "
                              "WHERE kind='instance' AND id=?", (iid,)).fetchone()[0]

    assert modify(target(pool))['Return']
    assert owner() == 'remote'
    for invalid in [dynamic, pool + '-missing']:
        failure('InvalidParameterValue', modify, spec=target(invalid))
        assert instance(api, iid)['CapacityReservationSpecification'] == target(pool)
    process.terminate()
    process.wait(timeout=10)
    assert modify({'CapacityReservationPreference': 'none'})['Return']
    assert owner() is None
    usage(api, rid, 2)
