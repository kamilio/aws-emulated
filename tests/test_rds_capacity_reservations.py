import datetime as dt
import os
import sqlite3

import pytest
from test_rds import client, error
from test_rds_instances import postgres, create as create_db, sql
from test_rds_mysql import mysql, client as mysql_client, create as create_mysql, sql as mysql_sql


def create(api, name='local', **changes):
    request = dict(DBCapacityReservationName=name, DBInstanceClass='db.t3.micro', Engine='postgres',
                   CapacityPerAvailabilityZone=1, AvailabilityZones=['us-east-1a'])
    request.update(changes)
    return api.create_db_capacity_reservation(**request)['DBCapacityReservation']


def describe(api, identifier):
    return api.describe_db_capacity_reservations(DBCapacityReservationIdentifier=identifier)['DBCapacityReservations'][0]


def set_date(database, identifier, field, value):
    with sqlite3.connect(database) as db:
        db.execute("UPDATE rds_resources SET document=json_set(document,?,?) WHERE kind='dbcr' AND name=?", ('$.' + field, value.isoformat(), identifier))


def test_capacity_reservation_crud_scope_filters_pagination_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    first = create(api, Tags=[{'Key': 'purpose', 'Value': 'local allocation'}])
    identifier = first['DBCapacityReservationIdentifier']
    assert first['State'] == 'active' and identifier.startswith('dbcr-')
    assert first['AvailableCapacityPerAvailabilityZoneList'] == [{'AvailabilityZone': 'us-east-1a', 'AvailableCapacity': 1}]
    assert first['TagList'] == [{'Key': 'purpose', 'Value': 'local allocation'}]
    assert describe(api, 'local') == describe(api, identifier)
    error('DBCapacityReservationAlreadyExists', create, api=api)
    for scoped in [client(endpoint, region='us-west-2'), client(endpoint, account='222222222222')]:
        assert scoped.describe_db_capacity_reservations()['DBCapacityReservations'] == []
        error('DBCapacityReservationNotFound', describe, api=scoped, identifier=identifier)
    for index in range(20):
        create(api, name=f'page-{index}')
    page = api.describe_db_capacity_reservations(MaxRecords=20)
    assert len(page['DBCapacityReservations']) == 20 and 'Marker' in page
    last = api.describe_db_capacity_reservations(MaxRecords=20, Marker=page['Marker'])
    assert len(last['DBCapacityReservations']) == 1 and 'Marker' not in last
    assert len({r['DBCapacityReservationIdentifier'] for r in page['DBCapacityReservations'] + last['DBCapacityReservations']}) == 21
    filtered = api.describe_db_capacity_reservations(Filters=[{'Name': 'db-capacity-reservation-name', 'Values': ['local', 'page-2']}, {'Name': 'availability-zone', 'Values': ['us-east-1a']}])
    assert {d['DBCapacityReservationName'] for d in filtered['DBCapacityReservations']} == {'local', 'page-2'}
    updated = api.modify_db_capacity_reservation(DBCapacityReservationIdentifier=identifier, CapacityPerAvailabilityZone=2,
                  EndDateType='limited', EndDate=dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=1))['DBCapacityReservation']
    assert updated['ReservedCapacityPerAvailabilityZone'] == 2 and updated['AvailableCapacityPerAvailabilityZoneList'][0]['AvailableCapacity'] == 2
    process.terminate(); process.wait(timeout=15); emulator()
    assert describe(api, identifier) == updated
    api.modify_db_capacity_reservation(DBCapacityReservationIdentifier='local', EndDateType='unlimited')
    assert 'EndDate' not in describe(api, identifier)
    cancelled = api.cancel_db_capacity_reservation(DBCapacityReservationIdentifier=identifier)['DBCapacityReservation']
    assert cancelled['State'] == 'cancelled' and cancelled['AvailableCapacityPerAvailabilityZoneList'][0]['AvailableCapacity'] == 0
    error('InvalidDBCapacityReservationState', api.modify_db_capacity_reservation, DBCapacityReservationIdentifier=identifier, CapacityPerAvailabilityZone=3)


def test_capacity_reservation_dates_commitment_and_expiry(emulator):
    _, endpoint, database = emulator()
    api = client(endpoint)
    now = dt.datetime.now(dt.timezone.utc)
    future = create(api, CapacityPerAvailabilityZone=16, StartDate=now + dt.timedelta(days=6), CommitmentDuration=14 * 86400)
    identifier = future['DBCapacityReservationIdentifier']
    assert future['State'] == 'scheduled' and future['AvailableCapacityPerAvailabilityZoneList'][0]['AvailableCapacity'] == 0
    assert future['CommitmentInfo']['CommittedCapacityPerAvailabilityZone'] == 16
    error('InvalidDBCapacityReservationState', api.cancel_db_capacity_reservation, DBCapacityReservationIdentifier=identifier)
    error('InvalidDBCapacityReservationState', api.modify_db_capacity_reservation, DBCapacityReservationIdentifier=identifier, CapacityPerAvailabilityZone=17)
    set_date(database, identifier, 'StartDate', now - dt.timedelta(seconds=1))
    assert describe(api, identifier)['State'] == 'active'
    error('InvalidDBCapacityReservationState', api.cancel_db_capacity_reservation, DBCapacityReservationIdentifier=identifier)
    error('InvalidParameterValue', api.modify_db_capacity_reservation, DBCapacityReservationIdentifier=identifier, CapacityPerAvailabilityZone=15)
    error('InvalidParameterValue', api.modify_db_capacity_reservation, DBCapacityReservationIdentifier=identifier,
          EndDateType='limited', EndDate=now + dt.timedelta(days=1))
    set_date(database, identifier, 'CommitmentInfo.CommitmentEndDate', now - dt.timedelta(seconds=1))
    assert api.cancel_db_capacity_reservation(DBCapacityReservationIdentifier=identifier)['DBCapacityReservation']['State'] == 'cancelled'
    expiring = create(api, name='expiring', EndDate=now + dt.timedelta(days=1))
    set_date(database, expiring['DBCapacityReservationIdentifier'], 'EndDate', now - dt.timedelta(seconds=1))
    expired = describe(api, 'expiring')
    assert expired['State'] == 'expired' and expired['AvailableCapacityPerAvailabilityZoneList'][0]['AvailableCapacity'] == 0
    error('InvalidDBCapacityReservationState', api.cancel_db_capacity_reservation, DBCapacityReservationIdentifier='expiring')


def test_capacity_reservation_validation_is_atomic(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    now = dt.datetime.now(dt.timezone.utc)
    for changes in [dict(DBCapacityReservationName='Upper'), dict(DBCapacityReservationName='dbcr-reserved'),
                    dict(CapacityPerAvailabilityZone=0), dict(AvailabilityZones=[]),
                    dict(AvailabilityZones=['us-west-2a']), dict(AvailabilityZones=['us-east-1a', 'us-east-1a']),
                    dict(LicenseModel='postgresql-license'), dict(EndDate=now - dt.timedelta(seconds=1)),
                    dict(CommitmentDuration=14 * 86400), dict(StartDate=now + dt.timedelta(days=1), CommitmentDuration=14 * 86400),
                    dict(StartDate=now + dt.timedelta(days=6), CommitmentDuration=14 * 86400)]:
        error('InvalidParameterValue', create, api=api, **changes)
    error('DBCapacityReservationUnsupported', create, api=api, Engine='oracle-ee')
    error('DBCapacityReservationUnsupported', create, api=api, DBInstanceClass='db.unknown.large')
    error('InstanceQuotaExceeded', create, api=api, CapacityPerAvailabilityZone=21, AvailabilityZones=['us-east-1a', 'us-east-1b'])
    assert api.describe_db_capacity_reservations()['DBCapacityReservations'] == []
    create(api)
    for changes in [{}, dict(EndDateType='limited'), dict(EndDate=now + dt.timedelta(days=1)), dict(EndDateType='unlimited', EndDate=now + dt.timedelta(days=1))]:
        error('InvalidParameterValue', api.modify_db_capacity_reservation, DBCapacityReservationIdentifier='local', **changes)
    for filters in [[{'Name': 'unknown', 'Values': ['x']}], [{'Name': 'engine', 'Values': []}], [{'Name': 'state', 'Values': ['expired']}]]:
        error('InvalidParameterValue', api.describe_db_capacity_reservations, Filters=filters)
    error('InvalidParameterValue', api.describe_db_capacity_reservations, Marker='bad')
    assert describe(api, 'local')['ReservedCapacityPerAvailabilityZone'] == 1


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_capacity_reservation_real_database_consumption_cancel_and_release(emulator, postgres):
    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    reservation = create(api, CapacityPerAvailabilityZone=2)
    identifier = reservation['DBCapacityReservationIdentifier']
    first = create_db(api, name='reserved-one', DBCapacityReservationIdentifier='local')
    second = create_db(api, name='reserved-two', DBCapacityReservationIdentifier=identifier)
    assert first['DBCapacityReservationIdentifier'] == identifier
    assert sql(postgres, first, state, 'select 41 + 1') == '42'
    assert describe(api, identifier)['AvailableCapacityPerAvailabilityZoneList'][0]['AvailableCapacity'] == 0
    error('InsufficientDBInstanceCapacity', create_db, api=api, name='reserved-third', DBCapacityReservationIdentifier=identifier)
    error('InvalidParameterValue', api.modify_db_capacity_reservation, DBCapacityReservationIdentifier=identifier, CapacityPerAvailabilityZone=1)
    api.delete_db_instance(DBInstanceIdentifier=second['DBInstanceIdentifier'], SkipFinalSnapshot=True)
    assert describe(api, identifier)['AvailableCapacityPerAvailabilityZoneList'][0]['AvailableCapacity'] == 1
    api.cancel_db_capacity_reservation(DBCapacityReservationIdentifier=identifier)
    current = api.describe_db_instances(DBInstanceIdentifier=first['DBInstanceIdentifier'])['DBInstances'][0]
    assert 'DBCapacityReservationIdentifier' not in current and current['DBInstanceStatus'] == 'available'
    assert sql(postgres, first, state, 'select 6 * 7') == '42'
    api.delete_db_instance(DBInstanceIdentifier=first['DBInstanceIdentifier'], SkipFinalSnapshot=True)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL')
def test_mysql_reservation_accounts_for_each_zone_across_restart(emulator, mysql):
    process, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = mysql_client(endpoint)
    reservation = create(api, Engine='mysql', AvailabilityZones=['us-east-1a', 'us-east-1b'])
    identifier = reservation['DBCapacityReservationIdentifier']
    db = create_mysql(api, AvailabilityZone='us-east-1b', DBCapacityReservationIdentifier=identifier)
    assert db['AvailabilityZone'] == 'us-east-1b'
    assert db['DBCapacityReservationIdentifier'] == identifier
    mysql_sql(mysql, state, db['Endpoint'], 'CREATE TABLE jobs(id INT PRIMARY KEY); INSERT INTO jobs VALUES (7)')
    process.terminate()
    process.wait(timeout=30)
    emulator()
    def available():
        return {z['AvailabilityZone']: z['AvailableCapacity']
                for z in describe(api, identifier)['AvailableCapacityPerAvailabilityZoneList']}
    assert available() == {'us-east-1a': 1, 'us-east-1b': 0}
    current = api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0]
    assert mysql_sql(mysql, state, current['Endpoint'], 'SELECT id FROM jobs') == '7'
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    assert available() == {'us-east-1a': 1, 'us-east-1b': 1}
