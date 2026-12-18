import datetime as dt
import sqlite3

import pytest

from test_ec2_acls import client, failure


def request(**changes):
    result = dict(
        AllocationStrategy='prioritized', TotalTargetCapacity=7,
        InstanceMatchCriteria='open', Tenancy='default',
        InstanceTypeSpecifications=[
            dict(InstanceType='t3.small', InstancePlatform='Linux/UNIX',
                 AvailabilityZone='us-east-1a', Weight=1.0, Priority=20),
            dict(InstanceType='t3.micro', InstancePlatform='Linux/UNIX',
                 AvailabilityZone='us-east-1a', Weight=2.5, Priority=1,
                 EbsOptimized=True),
        ])
    result.update(changes)
    return result


def fleet(api, fid):
    rows = api.describe_capacity_reservation_fleets(
        CapacityReservationFleetIds=[fid])['CapacityReservationFleets']
    assert len(rows) == 1
    return rows[0]


def assert_capacity(api, fid, target, count):
    result = fleet(api, fid)
    assert result['State'] == 'active'
    assert result['TotalTargetCapacity'] == target
    assert result['TotalFulfilledCapacity'] == count * 2.5
    children = [spec for spec in result['InstanceTypeSpecifications']
                if spec.get('CapacityReservationId')]
    assert len(children) == 1
    child = children[0]
    assert child['InstanceType'] == 't3.micro'
    assert child['Priority'] == 1
    assert child['Weight'] == 2.5
    assert child['TotalInstanceCount'] == count
    assert child['FulfilledCapacity'] == count * 2.5
    rid = child['CapacityReservationId']
    actual = api.describe_capacity_reservations(
        CapacityReservationIds=[rid])['CapacityReservations'][0]
    assert actual['CapacityReservationFleetId'] == fid
    assert actual['InstanceType'] == child['InstanceType']
    assert actual['InstancePlatform'] == 'Linux/UNIX'
    assert actual['AvailabilityZone'] == 'us-east-1a'
    assert actual['AvailabilityZoneId'] == child['AvailabilityZoneId']
    assert actual['Tenancy'] == result['Tenancy']
    assert actual['InstanceMatchCriteria'] == 'open'
    assert actual['EbsOptimized'] is True
    assert actual['State'] == 'active'
    assert actual['TotalInstanceCount'] == actual['AvailableInstanceCount'] == count
    usage = api.get_capacity_reservation_usage(CapacityReservationId=rid)
    assert usage['State'] == 'active'
    assert usage['TotalInstanceCount'] == usage['AvailableInstanceCount'] == count
    assert usage.get('InstanceUsages', []) == []
    return actual


def test_priority_weight_tags_and_restart_idempotency(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    tags = [{'Key': 'Name', 'Value': 'weighted'}, {'Key': 'team', 'Value': 'compute'}]
    params = request(ClientToken='fleet-create-once', TagSpecifications=[
        {'ResourceType': 'capacity-reservation-fleet', 'Tags': tags}])
    created = api.create_capacity_reservation_fleet(**params)
    fid = created['CapacityReservationFleetId']
    assert fid.startswith('crf-')
    assert created['State'] == 'active'
    assert created['TotalTargetCapacity'] == 7
    assert created['TotalFulfilledCapacity'] == 7.5
    actual = assert_capacity(api, fid, 7, 3)
    saved = fleet(api, fid)
    assert [spec for spec in saved['InstanceTypeSpecifications']
            if spec.get('CapacityReservationId')] == created['FleetCapacityReservations']
    assert saved['AllocationStrategy'] == 'prioritized'
    assert saved['Tags'] == created['Tags'] == actual['Tags'] == tags
    assert saved['CapacityReservationFleetArn'].endswith(':capacity-reservation-fleet/' + fid)
    reservations = api.describe_capacity_reservations()['CapacityReservations']
    assert len(reservations) == 1  # Unlimited supply fills only the highest priority spec.
    emulator.stop()
    emulator()
    replay = api.create_capacity_reservation_fleet(**params)
    assert {k: v for k, v in replay.items() if k != 'ResponseMetadata'} == {
        k: v for k, v in created.items() if k != 'ResponseMetadata'}
    assert fleet(api, fid) == saved
    assert api.describe_capacity_reservations()['CapacityReservations'] == reservations
    failure('IdempotentParameterMismatch', api.create_capacity_reservation_fleet,
            **dict(params, TotalTargetCapacity=8))
    assert_capacity(api, fid, 7, 3)


def test_resize_and_end_date_changes_update_real_reservations(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    fid = api.create_capacity_reservation_fleet(**request())['CapacityReservationFleetId']
    end = dt.datetime.now(dt.timezone.utc).replace(microsecond=0) + dt.timedelta(days=2)
    for target, count in [(11, 5), (2, 1)]:
        assert api.modify_capacity_reservation_fleet(
            CapacityReservationFleetId=fid, TotalTargetCapacity=target, EndDate=end)['Return']
        child = assert_capacity(api, fid, target, count)
        assert fleet(api, fid)['EndDate'] == child['EndDate'] == end
        assert child['EndDateType'] == 'limited'
    assert api.modify_capacity_reservation_fleet(
        CapacityReservationFleetId=fid, RemoveEndDate=True)['Return']
    assert 'EndDate' not in fleet(api, fid)
    child = assert_capacity(api, fid, 2, 1)
    assert child['EndDateType'] == 'unlimited'
    assert 'EndDate' not in child
    emulator.stop()
    emulator()
    assert_capacity(api, fid, 2, 1)


def test_filters_paging_and_scope(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    ids = [api.create_capacity_reservation_fleet(**request(Tenancy=tenancy))[
        'CapacityReservationFleetId'] for tenancy in ['default', 'dedicated', 'default']]
    filters = [{'Name': 'state', 'Values': ['active']},
               {'Name': 'instance-match-criteria', 'Values': ['open']},
               {'Name': 'allocation-strategy', 'Values': ['prioritized']},
               {'Name': 'tenancy', 'Values': ['default']}]
    rows = api.describe_capacity_reservation_fleets(Filters=filters)['CapacityReservationFleets']
    assert {row['CapacityReservationFleetId'] for row in rows} == {ids[0], ids[2]}
    seen, token = [], None
    for _ in range(3):
        params = dict(MaxResults=1)
        if token:
            params['NextToken'] = token
        page = api.describe_capacity_reservation_fleets(**params)
        assert len(page['CapacityReservationFleets']) == 1
        seen.append(page['CapacityReservationFleets'][0]['CapacityReservationFleetId'])
        token = page.get('NextToken')
        if not token:
            break
    assert len(seen) == len(set(seen)) == 3
    assert set(seen) == set(ids)
    assert not token
    failure('InvalidNextToken', api.describe_capacity_reservation_fleets, NextToken='invalid')
    for other in [client(endpoint, account='222222222222'), client(endpoint, region='us-west-2')]:
        assert other.describe_capacity_reservation_fleets()['CapacityReservationFleets'] == []
        failure('InvalidCapacityReservationFleetId.NotFound', other.describe_capacity_reservation_fleets,
                CapacityReservationFleetIds=[ids[0]])
        failure('InvalidCapacityReservationFleetId.NotFound', other.modify_capacity_reservation_fleet,
                CapacityReservationFleetId=ids[0], TotalTargetCapacity=10)


@pytest.mark.parametrize('changes', [
    {'TotalTargetCapacity': 0}, {'TotalTargetCapacity': -1},
    {'AllocationStrategy': 'lowest-price'}, {'InstanceMatchCriteria': 'targeted'},
    {'Tenancy': 'host'}, {'InstanceTypeSpecifications': []},
    {'EndDate': dt.datetime(2000, 1, 1, tzinfo=dt.timezone.utc)},
])
def test_invalid_create_has_no_fleet_or_reservations(emulator, changes):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    code = 'MissingParameter' if 'InstanceTypeSpecifications' in changes else 'InvalidParameterValue'
    failure(code, api.create_capacity_reservation_fleet, **request(**changes))
    assert api.describe_capacity_reservation_fleets()['CapacityReservationFleets'] == []
    assert api.describe_capacity_reservations()['CapacityReservations'] == []


def test_invalid_modify_is_atomic_and_missing_id_is_reported(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    fid = api.create_capacity_reservation_fleet(**request())['CapacityReservationFleetId']
    before = fleet(api, fid)
    children = api.describe_capacity_reservations()['CapacityReservations']
    future = dt.datetime(2099, 1, 1, tzinfo=dt.timezone.utc)
    for changes in [{'TotalTargetCapacity': -1}, {'EndDate': future, 'RemoveEndDate': True},
                    {'EndDate': dt.datetime(2000, 1, 1, tzinfo=dt.timezone.utc)}]:
        code = 'InvalidParameterCombination' if 'RemoveEndDate' in changes else 'InvalidParameterValue'
        failure(code, api.modify_capacity_reservation_fleet,
                CapacityReservationFleetId=fid, **changes)
        assert fleet(api, fid) == before
        assert api.describe_capacity_reservations()['CapacityReservations'] == children
    failure('InvalidCapacityReservationFleetId.NotFound', api.modify_capacity_reservation_fleet,
            CapacityReservationFleetId='crf-fffffffffffffffff', TotalTargetCapacity=2)


def test_mixed_cancellation_cancels_child_reservations_and_survives_restart(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    fid = api.create_capacity_reservation_fleet(**request())['CapacityReservationFleetId']
    rid = assert_capacity(api, fid, 7, 3)['CapacityReservationId']
    missing = 'crf-fffffffffffffffff'
    result = api.cancel_capacity_reservation_fleets(CapacityReservationFleetIds=[missing, fid])
    assert result['SuccessfulFleetCancellations'] == [dict(
        CapacityReservationFleetId=fid, PreviousFleetState='active', CurrentFleetState='cancelled')]
    failed = result['FailedFleetCancellations']
    assert len(failed) == 1
    assert failed[0]['CapacityReservationFleetId'] == missing
    assert failed[0]['CancelCapacityReservationFleetError']['Code'] == 'InvalidCapacityReservationFleetId.NotFound'
    assert failed[0]['CancelCapacityReservationFleetError']['Message']
    emulator.stop()
    emulator()
    assert fleet(api, fid)['State'] == 'cancelled'
    assert api.describe_capacity_reservations(CapacityReservationIds=[rid])[
        'CapacityReservations'][0]['State'] == 'cancelled'
    assert api.get_capacity_reservation_usage(CapacityReservationId=rid)['State'] == 'cancelled'
    failure('IncorrectState', api.modify_capacity_reservation_fleet,
            CapacityReservationFleetId=fid, TotalTargetCapacity=9)


def test_expiration_propagates_to_children(emulator):
    _, endpoint, database = emulator()
    api = client(endpoint)
    end = dt.datetime.now(dt.timezone.utc).replace(microsecond=0) + dt.timedelta(days=1)
    fid = api.create_capacity_reservation_fleet(**request(EndDate=end))['CapacityReservationFleetId']
    rid = assert_capacity(api, fid, 7, 3)['CapacityReservationId']
    emulator.stop()
    with sqlite3.connect(database) as db:
        updated = db.execute(
            "UPDATE ec2_resources SET document=json_set(document, '$.endDate', ?) "
            "WHERE id IN (?, ?)",
            ('2000-01-01T00:00:00+00:00', fid, rid))
        assert updated.rowcount == 2
    emulator()
    assert fleet(api, fid)['State'] == 'expired'
    assert api.describe_capacity_reservations(CapacityReservationIds=[rid])[
        'CapacityReservations'][0]['State'] == 'expired'
    assert api.get_capacity_reservation_usage(CapacityReservationId=rid)['State'] == 'expired'
    failure('IncorrectState', api.modify_capacity_reservation_fleet,
            CapacityReservationFleetId=fid, TotalTargetCapacity=9)


def test_fleet_children_cannot_be_modified_or_cancelled_directly(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    fid = api.create_capacity_reservation_fleet(**request())['CapacityReservationFleetId']
    child = assert_capacity(api, fid, 7, 3)
    rid = child['CapacityReservationId']
    before = fleet(api, fid)
    failure('IncorrectState', api.modify_capacity_reservation,
            CapacityReservationId=rid, InstanceCount=8)
    failure('IncorrectState', api.cancel_capacity_reservation, CapacityReservationId=rid)
    assert fleet(api, fid) == before
    assert assert_capacity(api, fid, 7, 3) == child


def test_exact_decimal_capacity_and_concurrent_receipts(emulator):
    from concurrent.futures import ThreadPoolExecutor
    _, endpoint, _ = emulator()
    api = client(endpoint)
    params = request(TotalTargetCapacity=9, ClientToken='one-fleet')
    params['InstanceTypeSpecifications'][1]['Weight'] = 0.009
    with ThreadPoolExecutor(max_workers=6) as pool:
        calls = [pool.submit(api.create_capacity_reservation_fleet, **params) for _ in range(12)]
        created = [call.result() for call in calls]
    assert len({item['CapacityReservationFleetId'] for item in created}) == 1
    assert created[0]['FleetCapacityReservations'][0]['TotalInstanceCount'] == 1000
    assert len(api.describe_capacity_reservations()['CapacityReservations']) == 1


def test_invalid_secondary_zone_is_rejected_before_allocation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    params = request()
    params['InstanceTypeSpecifications'][0]['AvailabilityZone'] = 'us-east-1b'
    failure('InvalidParameterValue', api.create_capacity_reservation_fleet, **params)
    assert api.describe_capacity_reservations()['CapacityReservations'] == []


def test_fleet_and_running_members_rollback_and_release(emulator):
    from test_ec2_running_reservations import seed_instance, instance
    _, endpoint, database = emulator()
    api = client(endpoint)
    ids = [seed_instance(database, '123456789012', {'capacityReservationPreference': 'open'},
                         instance_id=f'i-{n:017x}') for n in range(3)]
    params = request(TotalTargetCapacity=2, ClientToken='retry-create')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_fleet BEFORE INSERT ON ec2_resources "
                   "WHEN NEW.kind='capacity-reservation-fleet' BEGIN SELECT RAISE(ABORT, 'injected'); END")
    failure('InternalError', api.create_capacity_reservation_fleet, **params)
    assert api.describe_capacity_reservations()['CapacityReservations'] == []
    assert all('CapacityReservationId' not in instance(api, iid) for iid in ids)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_fleet')
    created = api.create_capacity_reservation_fleet(**params)
    fid = created['CapacityReservationFleetId']
    rid = created['FleetCapacityReservations'][0]['CapacityReservationId']
    assert sum(instance(api, iid).get('CapacityReservationId') == rid for iid in ids) == 1
    api.modify_capacity_reservation_fleet(CapacityReservationFleetId=fid, TotalTargetCapacity=7)
    assert all(instance(api, iid)['CapacityReservationId'] == rid for iid in ids)
    assert api.get_capacity_reservation_usage(CapacityReservationId=rid)['AvailableInstanceCount'] == 0
    failure('InvalidParameterValue', api.modify_capacity_reservation_fleet,
            CapacityReservationFleetId=fid, TotalTargetCapacity=1)
    assert fleet(api, fid)['TotalTargetCapacity'] == 7
    api.cancel_capacity_reservation_fleets(CapacityReservationFleetIds=[fid])
    for iid in ids:
        saved = instance(api, iid)
        assert saved['State']['Name'] == 'running'
        assert 'CapacityReservationId' not in saved
