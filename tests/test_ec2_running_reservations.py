from concurrent.futures import ThreadPoolExecutor
from botocore.exceptions import ClientError
import json
import sqlite3

import pytest

from test_ec2_acls import client, failure
from test_ec2_reservation_transfers import reserve, reservations


def seed_instance(database, owner, specification, reservation=None, instance_id='i-1234567890abcdef0'):
    # Persist running state directly: these tests never start a guest.
    instance = dict(instanceId=instance_id, instanceState={'name': 'running', 'code': 16},
                    capacityReservationSpecification=specification,
                    placement={'availabilityZone': 'us-east-1a', 'tenancy': 'default'},
                    instanceType='t3.micro')
    if reservation:
        instance['capacityReservationId'] = reservation
    with sqlite3.connect(database) as db:
        db.execute("INSERT INTO ec2_resources(account, region, kind, id, document) "
                   "VALUES(?, 'us-east-1', 'instance', ?, ?)",
                   (owner, instance_id, json.dumps(instance)))
    return instance_id


def instance(api, instance_id):
    return api.describe_instances(InstanceIds=[instance_id])['Reservations'][0]['Instances'][0]


def assert_usage(api, reservation, used):
    result = api.get_capacity_reservation_usage(CapacityReservationId=reservation['CapacityReservationId'])
    assert result['TotalInstanceCount'] == reservation['TotalInstanceCount']
    assert result['AvailableInstanceCount'] == reservation['TotalInstanceCount'] - used
    assert result.get('InstanceUsages', []) == (
        [{'AccountId': reservation['OwnerId'], 'UsedInstanceCount': used}] if used else [])


@pytest.mark.parametrize('previous', ['none', 'cancelled', 'missing'])
@pytest.mark.parametrize('target', ['open', 'direct'])
def test_running_instance_can_join_reservation(emulator, previous, target):
    _, endpoint, database = emulator()
    api = client(endpoint)
    destination = reserve(api, 2, InstanceMatchCriteria='open' if target == 'open' else 'targeted')
    did = destination['CapacityReservationId']
    specification = {'capacityReservationPreference': 'none'}
    if previous != 'none':
        old_id = 'cr-fffffffffffffffff'
        if previous == 'cancelled':
            old_id = reserve(api)['CapacityReservationId']
            api.cancel_capacity_reservation(CapacityReservationId=old_id)
        specification = {'capacityReservationTarget': {'capacityReservationId': old_id}}
    iid = seed_instance(database, destination['OwnerId'], specification)
    request = ({'CapacityReservationPreference': 'open'} if target == 'open' else
               {'CapacityReservationTarget': {'CapacityReservationId': did}})
    assert_usage(api, destination, 0)
    response = api.modify_instance_capacity_reservation_attributes(
        InstanceId=iid, CapacityReservationSpecification=request)
    assert response['Return'] is True
    saved = instance(api, iid)
    assert saved['State']['Name'] == 'running'
    assert saved['CapacityReservationId'] == did
    for key, value in request.items():
        assert saved['CapacityReservationSpecification'][key] == value
    assert_usage(api, destination, 1)


@pytest.mark.parametrize('previous', ['none', 'cancelled', 'missing'])
@pytest.mark.parametrize('available', ['no-match', 'full'])
def test_running_open_falls_back_to_on_demand(emulator, previous, available):
    _, endpoint, database = emulator()
    api = client(endpoint)
    destination = reserve(api, 1, InstanceMatchCriteria='open',
                          InstanceType='t3.small' if available == 'no-match' else 't3.micro')
    did = destination['CapacityReservationId']
    specification = {'capacityReservationPreference': 'none'}
    if previous != 'none':
        old_id = 'cr-fffffffffffffffff'
        if previous == 'cancelled':
            old_id = reserve(api)['CapacityReservationId']
            api.cancel_capacity_reservation(CapacityReservationId=old_id)
        specification = {'capacityReservationTarget': {'capacityReservationId': old_id}}
    if available == 'full':
        seed_instance(database, destination['OwnerId'], {'capacityReservationPreference': 'open'},
                      did, 'i-1234567890abcdef1')
    iid = seed_instance(database, destination['OwnerId'], specification)
    used = 1 if available == 'full' else 0
    assert_usage(api, destination, used)
    assert api.modify_instance_capacity_reservation_attributes(
        InstanceId=iid, CapacityReservationSpecification={'CapacityReservationPreference': 'open'})['Return']
    saved = instance(api, iid)
    assert saved['State']['Name'] == 'running'
    assert saved['CapacityReservationSpecification']['CapacityReservationPreference'] == 'open'
    assert not saved.get('CapacityReservationId')
    assert_usage(api, destination, used)


@pytest.mark.parametrize('previous', ['none', 'cancelled', 'missing'])
def test_running_direct_target_at_capacity_is_atomic(emulator, previous):
    _, endpoint, database = emulator()
    api = client(endpoint)
    destination = reserve(api, 1)
    did = destination['CapacityReservationId']
    specification = {'capacityReservationPreference': 'none'}
    if previous != 'none':
        old_id = 'cr-fffffffffffffffff'
        if previous == 'cancelled':
            old_id = reserve(api)['CapacityReservationId']
            api.cancel_capacity_reservation(CapacityReservationId=old_id)
        specification = {'capacityReservationTarget': {'capacityReservationId': old_id}}
    seed_instance(database, destination['OwnerId'],
                  {'capacityReservationTarget': {'capacityReservationId': did}}, did,
                  'i-1234567890abcdef1')
    iid = seed_instance(database, destination['OwnerId'], specification)
    assert_usage(api, destination, 1)
    before, capacity = instance(api, iid), reservations(api)
    failure('ReservationCapacityExceeded', api.modify_instance_capacity_reservation_attributes,
            InstanceId=iid, CapacityReservationSpecification={
                'CapacityReservationTarget': {'CapacityReservationId': did}})
    assert instance(api, iid) == before
    assert reservations(api) == capacity
    assert_usage(api, destination, 1)


@pytest.mark.parametrize('previous', ['open', 'active-direct'])
@pytest.mark.parametrize('target', ['none', 'open', 'direct'])
def test_running_instance_with_ineligible_preference_cannot_change(emulator, previous, target):
    _, endpoint, database = emulator()
    api = client(endpoint)
    source = reserve(api, 2)
    destination = reserve(api, 2)
    sid = source['CapacityReservationId']
    specification = ({'capacityReservationPreference': 'open'} if previous == 'open' else
                     {'capacityReservationTarget': {'capacityReservationId': sid}})
    iid = seed_instance(database, source['OwnerId'], specification,
                        sid if previous == 'active-direct' else None)
    used = 1 if previous == 'active-direct' else 0
    assert_usage(api, source, used)
    before, capacity = instance(api, iid), reservations(api)
    request = ({'CapacityReservationTarget': {'CapacityReservationId': destination['CapacityReservationId']}}
               if target == 'direct' else {'CapacityReservationPreference': target})
    failure('IncorrectInstanceState', api.modify_instance_capacity_reservation_attributes,
            InstanceId=iid, CapacityReservationSpecification=request)
    assert instance(api, iid) == before
    assert reservations(api) == capacity
    assert_usage(api, source, used)
    assert_usage(api, destination, 0)


@pytest.mark.parametrize('target', ['open', 'direct'])
def test_running_reservation_instance_write_failure_rolls_back(emulator, target):
    _, endpoint, database = emulator()
    api = client(endpoint)
    destination = reserve(api, 2, InstanceMatchCriteria='open' if target == 'open' else 'targeted')
    did = destination['CapacityReservationId']
    iid = seed_instance(database, destination['OwnerId'], {'capacityReservationPreference': 'none'})
    request = ({'CapacityReservationPreference': 'open'} if target == 'open' else
               {'CapacityReservationTarget': {'CapacityReservationId': did}})
    before, capacity = instance(api, iid), reservations(api)
    with sqlite3.connect(database) as db:
        for event in ('INSERT', 'UPDATE'):
            db.execute(f"CREATE TRIGGER reject_instance_{event} BEFORE {event} ON ec2_resources "
                       "WHEN NEW.kind='instance' "
                       "BEGIN SELECT RAISE(ABORT, 'instance write failed'); END")
    try:
        failure('InternalError', api.modify_instance_capacity_reservation_attributes,
                InstanceId=iid, CapacityReservationSpecification=request)
        assert instance(api, iid) == before
        assert reservations(api) == capacity
        assert_usage(api, destination, 0)
    finally:
        with sqlite3.connect(database) as db:
            for event in ('INSERT', 'UPDATE'):
                db.execute(f'DROP TRIGGER reject_instance_{event}')
    assert api.modify_instance_capacity_reservation_attributes(
        InstanceId=iid, CapacityReservationSpecification=request)['Return']
    assert instance(api, iid)['CapacityReservationId'] == did
    assert_usage(api, destination, 1)


def test_running_instances_compete_for_last_targeted_slot(emulator):
    _, endpoint, database = emulator()
    api = client(endpoint)
    target = reserve(api, 1)
    rid = target['CapacityReservationId']
    ids = [seed_instance(database, target['OwnerId'], {'capacityReservationPreference': 'none'},
                         instance_id=f'i-{n:017x}') for n in range(1, 9)]

    def claim(iid):
        try:
            return api.modify_instance_capacity_reservation_attributes(
                InstanceId=iid, CapacityReservationSpecification={
                    'CapacityReservationTarget': {'CapacityReservationId': rid}})['Return']
        except ClientError as exc:
            assert exc.response['Error']['Code'] == 'ReservationCapacityExceeded'
            return False

    with ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = list(pool.map(claim, ids))
    assert sum(outcomes) == 1
    for iid, claimed in zip(ids, outcomes):
        saved = instance(api, iid)
        if claimed:
            assert saved['CapacityReservationId'] == rid
        else:
            assert saved['CapacityReservationSpecification'] == {'CapacityReservationPreference': 'none'}
            assert 'CapacityReservationId' not in saved
    assert_usage(api, target, 1)
