from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import json
import sqlite3

import pytest

from test_ec2_acls import client, failure
from test_instances import ec2_client


def reserve(api, count=10, **kwargs):
    request = dict(InstanceType='t3.micro', InstancePlatform='Linux/UNIX',
                   AvailabilityZone='us-east-1a', InstanceCount=count,
                   InstanceMatchCriteria='targeted')
    request.update(kwargs)
    return api.create_capacity_reservation(**request)['CapacityReservation']


def reservations(api):
    return {item['CapacityReservationId']: item for item in
            api.describe_capacity_reservations()['CapacityReservations']}


def usage(api, reservation, count):
    result = api.get_capacity_reservation_usage(CapacityReservationId=reservation)
    assert result['CapacityReservationId'] == reservation
    assert result['InstanceType'] == 't3.micro'
    assert result['State'] == 'active'
    assert result['TotalInstanceCount'] == count
    assert result['AvailableInstanceCount'] == count
    assert result.get('InstanceUsages', []) == []
    assert not result.get('NextToken')


def test_split_preserves_attributes_changes_counts_and_keeps_tags_separate(emulator):
    _, endpoint, _ = emulator()
    api = ec2_client(endpoint)
    tags = [{'Key': 'Name', 'Value': 'source'}]
    source = reserve(api, EndDateType='limited',
                     EndDate=dt.datetime.now(dt.timezone.utc).replace(microsecond=0) + dt.timedelta(days=2),
                     TagSpecifications=[{'ResourceType': 'capacity-reservation', 'Tags': tags}])
    sid = source['CapacityReservationId']
    result = api.create_capacity_reservation_by_splitting(
        SourceCapacityReservationId=sid, InstanceCount=3,
        TagSpecifications=[{'ResourceType': 'capacity-reservation',
                            'Tags': [{'Key': 'Name', 'Value': 'split'}]}])
    destination = result['DestinationCapacityReservation']
    did = destination['CapacityReservationId']
    assert did != sid
    assert result['InstanceCount'] == 3
    assert result['SourceCapacityReservation']['TotalInstanceCount'] == 7
    assert result['SourceCapacityReservation']['AvailableInstanceCount'] == 7
    assert destination['TotalInstanceCount'] == destination['AvailableInstanceCount'] == 3
    for field in ('OwnerId', 'InstanceType', 'InstancePlatform', 'AvailabilityZone',
                  'AvailabilityZoneId', 'Tenancy', 'InstanceMatchCriteria',
                  'EbsOptimized', 'EphemeralStorage', 'EndDateType', 'EndDate', 'State'):
        assert destination[field] == source[field]
    assert destination['CapacityReservationArn'] != source['CapacityReservationArn']
    assert destination['Tags'] == [{'Key': 'Name', 'Value': 'split'}]
    assert result['SourceCapacityReservation']['Tags'] == tags
    saved = reservations(api)
    assert saved[sid] == result['SourceCapacityReservation']
    assert saved[did] == destination
    usage(api, sid, 7)
    usage(api, did, 3)
    untagged = api.create_capacity_reservation_by_splitting(
        SourceCapacityReservationId=sid, InstanceCount=1)['DestinationCapacityReservation']
    assert untagged.get('Tags', []) == []
    assert reservations(api)[sid]['Tags'] == tags
    assert sum(item['TotalInstanceCount'] for item in reservations(api).values()) == 10


def test_move_and_split_tokens_survive_restart_without_reapplying_capacity(emulator):
    _, endpoint, _ = emulator()
    api = ec2_client(endpoint)
    source = reserve(api)
    target = reserve(api, 2, TagSpecifications=[{'ResourceType': 'capacity-reservation',
                                               'Tags': [{'Key': 'Name', 'Value': 'target'}]}])
    sid, tid = source['CapacityReservationId'], target['CapacityReservationId']
    split = dict(SourceCapacityReservationId=sid, InstanceCount=3, ClientToken='split-once')
    first = api.create_capacity_reservation_by_splitting(**split)
    move = dict(SourceCapacityReservationId=sid, DestinationCapacityReservationId=tid,
                InstanceCount=2, ClientToken='move-once')
    moved = api.move_capacity_reservation_instances(**move)
    assert moved['InstanceCount'] == 2
    assert moved['SourceCapacityReservation']['TotalInstanceCount'] == 5
    assert moved['DestinationCapacityReservation']['TotalInstanceCount'] == 4
    assert moved['DestinationCapacityReservation']['Tags'] == target['Tags']
    before = reservations(api)
    emulator.stop()
    emulator()
    for operation, request, original in (
        (api.create_capacity_reservation_by_splitting, split, first),
        (api.move_capacity_reservation_instances, move, moved),
    ):
        replay = operation(**request)
        for field in ('SourceCapacityReservation', 'DestinationCapacityReservation', 'InstanceCount'):
            assert replay[field] == original[field]
        failure('IdempotentParameterMismatch', operation, **dict(request, InstanceCount=1))
        assert reservations(api) == before
    usage(api, sid, 5)
    usage(api, tid, 4)
    usage(api, first['DestinationCapacityReservation']['CapacityReservationId'], 3)


@pytest.mark.parametrize('count', [0, -1, 11])
def test_invalid_transfer_counts_do_not_change_either_reservation(emulator, count):
    _, endpoint, _ = emulator()
    api = ec2_client(endpoint)
    sid = reserve(api)['CapacityReservationId']
    tid = reserve(api, 2)['CapacityReservationId']
    before = reservations(api)
    failure('InvalidParameterValue', api.create_capacity_reservation_by_splitting,
            SourceCapacityReservationId=sid, InstanceCount=count)
    assert reservations(api) == before
    failure('InvalidParameterValue', api.move_capacity_reservation_instances,
            SourceCapacityReservationId=sid, DestinationCapacityReservationId=tid, InstanceCount=count)
    assert reservations(api) == before


@pytest.mark.parametrize('different', [
    {'InstanceType': 't3.small'}, {'InstancePlatform': 'Windows'},
    {'AvailabilityZone': 'us-east-1b'}, {'Tenancy': 'dedicated'},
    {'EndDateType': 'limited', 'EndDate': dt.datetime(2099, 1, 1, tzinfo=dt.timezone.utc)},
])
def test_incompatible_move_is_atomic(emulator, different):
    _, endpoint, _ = emulator()
    api = ec2_client(endpoint)
    sid = reserve(api)['CapacityReservationId']
    tid = reserve(api, **different)['CapacityReservationId']
    before = reservations(api)
    failure('InvalidParameterValue', api.move_capacity_reservation_instances,
            SourceCapacityReservationId=sid, DestinationCapacityReservationId=tid, InstanceCount=1)
    assert reservations(api) == before


def test_same_reservation_cancelled_and_unknown_ids_are_rejected(emulator):
    _, endpoint, _ = emulator()
    api = ec2_client(endpoint)
    sid = reserve(api)['CapacityReservationId']
    tid = reserve(api)['CapacityReservationId']
    before = reservations(api)
    failure('InvalidParameterValue', api.move_capacity_reservation_instances,
            SourceCapacityReservationId=sid, DestinationCapacityReservationId=sid, InstanceCount=1)
    assert reservations(api) == before
    missing = 'cr-fffffffffffffffff'
    failure('InvalidCapacityReservationId.NotFound', api.get_capacity_reservation_usage,
            CapacityReservationId=missing)
    failure('InvalidCapacityReservationId.NotFound', api.create_capacity_reservation_by_splitting,
            SourceCapacityReservationId=missing, InstanceCount=1)
    for source, destination in ((sid, missing), (missing, tid)):
        failure('InvalidCapacityReservationId.NotFound', api.move_capacity_reservation_instances,
                SourceCapacityReservationId=source, DestinationCapacityReservationId=destination,
                InstanceCount=1)
        assert reservations(api) == before
    api.cancel_capacity_reservation(CapacityReservationId=tid)
    before = reservations(api)
    failure('IncorrectState', api.create_capacity_reservation_by_splitting,
            SourceCapacityReservationId=tid, InstanceCount=1)
    for source, destination in ((sid, tid), (tid, sid)):
        failure('IncorrectState', api.move_capacity_reservation_instances,
                SourceCapacityReservationId=source, DestinationCapacityReservationId=destination,
                InstanceCount=1)
        assert reservations(api) == before


@pytest.mark.parametrize('scope', [{'account': '222222222222'}, {'region': 'us-west-2'}])
def test_transfers_and_usage_cannot_cross_account_or_region(emulator, scope):
    _, endpoint, _ = emulator()
    api, other = ec2_client(endpoint), client(endpoint, **scope)
    sid = reserve(api)['CapacityReservationId']
    tid = reserve(other, AvailabilityZone='us-west-2a' if 'region' in scope else 'us-east-1a')['CapacityReservationId']
    before, other_before = reservations(api), reservations(other)
    failure('InvalidCapacityReservationId.NotFound', other.get_capacity_reservation_usage,
            CapacityReservationId=sid)
    failure('InvalidCapacityReservationId.NotFound', other.create_capacity_reservation_by_splitting,
            SourceCapacityReservationId=sid, InstanceCount=1)
    for caller, source, destination in ((api, sid, tid), (other, sid, tid), (api, tid, sid)):
        failure('InvalidCapacityReservationId.NotFound', caller.move_capacity_reservation_instances,
                SourceCapacityReservationId=source, DestinationCapacityReservationId=destination,
                InstanceCount=1)
    assert reservations(api) == before
    assert reservations(other) == other_before


@pytest.mark.parametrize('operation', ['split', 'move'])
def test_destination_write_failure_rolls_back_source_and_token(emulator, operation):
    _, endpoint, database = emulator()
    api = ec2_client(endpoint)
    sid = reserve(api)['CapacityReservationId']
    tid = reserve(api, 2)['CapacityReservationId']
    before = reservations(api)
    request = dict(SourceCapacityReservationId=sid, InstanceCount=3, ClientToken='retry-after-failure')
    if operation == 'split':
        call = api.create_capacity_reservation_by_splitting
        condition = f"NEW.id NOT IN ('{sid}', '{tid}')"
    else:
        call = api.move_capacity_reservation_instances
        request['DestinationCapacityReservationId'] = tid
        condition = f"NEW.id = '{tid}'"
    with sqlite3.connect(database) as db:
        for event in ('INSERT', 'UPDATE'):
            db.execute(f"CREATE TRIGGER reject_destination_{event} BEFORE {event} ON ec2_resources "
                       f"WHEN NEW.kind='capacity-reservation' AND {condition} "
                       "BEGIN SELECT RAISE(ABORT, 'destination write failed'); END")
    failure('InternalError', call, **request)
    assert reservations(api) == before
    with sqlite3.connect(database) as db:
        for event in ('INSERT', 'UPDATE'):
            db.execute(f'DROP TRIGGER reject_destination_{event}')
    result = call(**request)
    assert result['SourceCapacityReservation']['TotalInstanceCount'] == 7
    assert result['DestinationCapacityReservation']['TotalInstanceCount'] == (3 if operation == 'split' else 5)
    assert sum(item['TotalInstanceCount'] for item in reservations(api).values()) == 12


def test_split_requires_remainder_but_moving_all_cancels_source(emulator):
    _, endpoint, _ = emulator()
    api = ec2_client(endpoint)
    sid = reserve(api, 3)['CapacityReservationId']
    tid = reserve(api, 2)['CapacityReservationId']
    before = reservations(api)
    failure('InvalidParameterValue', api.create_capacity_reservation_by_splitting,
            SourceCapacityReservationId=sid, InstanceCount=3)
    assert reservations(api) == before
    moved = api.move_capacity_reservation_instances(
        SourceCapacityReservationId=sid, DestinationCapacityReservationId=tid, InstanceCount=3)
    assert moved['InstanceCount'] == 3
    assert moved['SourceCapacityReservation']['State'] == 'cancelled'
    assert moved['SourceCapacityReservation']['TotalInstanceCount'] == 0
    assert moved['SourceCapacityReservation']['AvailableInstanceCount'] == 0
    assert moved['DestinationCapacityReservation']['TotalInstanceCount'] == 5
    usage(api, tid, 5)
    source_usage = api.get_capacity_reservation_usage(CapacityReservationId=sid)
    assert source_usage['State'] == 'cancelled'
    assert source_usage['TotalInstanceCount'] == source_usage['AvailableInstanceCount'] == 0
    assert source_usage.get('InstanceUsages', []) == []


def test_parallel_splits_share_a_single_receipt(emulator):
    _, endpoint, _ = emulator()
    api = ec2_client(endpoint)
    sid = reserve(api, 8)['CapacityReservationId']

    def split(_):
        response = api.create_capacity_reservation_by_splitting(
            SourceCapacityReservationId=sid, InstanceCount=2, ClientToken='shared')
        return response['DestinationCapacityReservation']['CapacityReservationId']

    with ThreadPoolExecutor(max_workers=8) as pool:
        ids = set(pool.map(split, range(16)))
    assert len(ids) == 1
    assert {key: value['TotalInstanceCount'] for key, value in reservations(api).items()} == {
        sid: 6, ids.pop(): 2}


def test_running_usage_moves_atomically_and_stopping_releases_destination(emulator):
    _, endpoint, database = emulator()
    api = client(endpoint)
    source = reserve(api, 2, InstanceMatchCriteria='open')
    sid = source['CapacityReservationId']
    tid = reserve(api, 1, InstanceMatchCriteria='open')['CapacityReservationId']
    # Seed the persisted running state without starting a guest.
    instance = dict(instanceId='i-1234567890abcdef0', instanceState={'name': 'running', 'code': 16},
                    capacityReservationId=sid, capacityReservationSpecification={'capacityReservationPreference': 'open'},
                    placement={'availabilityZone': 'us-east-1a', 'tenancy': 'default'}, instanceType='t3.micro')
    with sqlite3.connect(database) as db:
        db.execute("INSERT INTO ec2_resources(account, region, kind, id, document) VALUES(?, 'us-east-1', 'instance', ?, ?)",
                   (source['OwnerId'], instance['instanceId'], json.dumps(instance)))
    expected = [{'AccountId': source['OwnerId'], 'UsedInstanceCount': 1}]
    assert api.get_capacity_reservation_usage(CapacityReservationId=sid, MaxResults=1)['InstanceUsages'] == expected
    request = dict(SourceCapacityReservationId=sid, DestinationCapacityReservationId=tid,
                   InstanceCount=2, ClientToken='atomic')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject BEFORE INSERT ON ec2_capacity_transfers BEGIN SELECT RAISE(ABORT, 'failed'); END")
    failure('InternalError', api.move_capacity_reservation_instances, **request)
    assert api.get_capacity_reservation_usage(CapacityReservationId=sid)['InstanceUsages'] == expected
    usage(api, tid, 1)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject')
    api.move_capacity_reservation_instances(**request)
    result = api.get_capacity_reservation_usage(CapacityReservationId=tid)
    assert result['InstanceUsages'] == expected
    assert result['TotalInstanceCount'] == 3 and result['AvailableInstanceCount'] == 2

    # A stopped instance releases its slot, even if the transfer is replayed.
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ec2_resources SET document=json_set(document, '$.instanceState.name', 'stopped', "
                   "'$.instanceState.code', 80) WHERE kind='instance' AND id=?", (instance['instanceId'],))
    emulator.stop()
    emulator()
    api.move_capacity_reservation_instances(**request)
    usage(api, tid, 3)
    assert api.get_capacity_reservation_usage(CapacityReservationId=sid)['State'] == 'cancelled'
