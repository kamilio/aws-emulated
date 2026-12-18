"""Native PostgreSQL recommendations for Single-AZ and disabled automated backups."""
import os
from datetime import datetime, timedelta, timezone

import pytest

from test_rds import client, error
from test_rds_instances import create, postgres, sql

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1',
    reason='Requires native PostgreSQL')


def recommendations(api, **kwargs):
    return api.describe_db_recommendations(**kwargs)['DBRecommendations']


def test_native_recommendation_status_remedy_and_restart(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    assert recommendations(api) == []
    before = datetime.now(timezone.utc) - timedelta(seconds=1)
    instance = create(api)
    sql(postgres, instance, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    initial = recommendations(api)
    assert {row['TypeId'] for row in initial} == {'single-az', 'backup-retention'}
    assert len({row['RecommendationId'] for row in initial}) == 2
    for row in initial:
        assert row['ResourceArn'] == instance['DBInstanceArn']
        assert row['Status'] == 'active'
        assert row['Category'] == 'reliability'
        assert row['Severity'] in ['high', 'medium', 'low', 'informational']
        assert before <= row['CreatedTime'] <= row['UpdatedTime'] <= datetime.now(timezone.utc)
        assert row['Detection'] and row['Recommendation'] and row['Description']
        action, = row['RecommendedActions']
        assert action['ActionId'] and action['Status'] == 'ready'
        assert action['Operation'] == 'ModifyDBInstance'
        parameters = {item['Key']: item['Value'] for item in action['Parameters']}
        assert parameters['DBInstanceIdentifier'] == 'application'
        if row['TypeId'] == 'single-az':
            assert parameters['MultiAZ'] == 'true'
        else:
            assert parameters['BackupRetentionPeriod'] == '7'
    assert recommendations(api) == initial

    first = initial[0]
    dismissed = api.modify_db_recommendation(RecommendationId=first['RecommendationId'],
        Status='dismissed')['DBRecommendation']
    assert dismissed['Status'] == 'dismissed'
    assert dismissed['CreatedTime'] == first['CreatedTime']
    assert dismissed['UpdatedTime'] >= first['UpdatedTime']
    saved = recommendations(api)
    process.kill()
    process.wait(timeout=15)
    process, _, _ = emulator()
    assert recommendations(api) == saved
    active = api.modify_db_recommendation(RecommendationId=first['RecommendationId'],
        Status='active')['DBRecommendation']
    assert active['Status'] == 'active'
    assert active['RecommendationId'] == first['RecommendationId']
    assert active['CreatedTime'] == first['CreatedTime']

    for row, status in zip(initial, ['applied', 'scheduled']):
        action = row['RecommendedActions'][0]
        pending = api.modify_db_recommendation(RecommendationId=row['RecommendationId'],
            RecommendedActionUpdates=[{'ActionId': action['ActionId'], 'Status': status}])['DBRecommendation']
        assert pending['Status'] == 'pending'
        assert pending['RecommendedActions'][0]['Status'] == status
    # Updating a recommendation records progress; ModifyDBInstance performs the remedy.
    unchanged = api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0]
    assert not unchanged['MultiAZ'] and unchanged['BackupRetentionPeriod'] == 0
    pending = recommendations(api)
    process.kill()
    process.wait(timeout=15)
    process, _, _ = emulator()
    assert recommendations(api) == pending

    api.modify_db_instance(DBInstanceIdentifier='application', MultiAZ=True,
        BackupRetentionPeriod=7, ApplyImmediately=True)
    resolved = recommendations(api)
    assert {row['RecommendationId'] for row in resolved} == {row['RecommendationId'] for row in initial}
    assert all(row['Status'] == 'resolved' for row in resolved)
    assert all(row['RecommendedActions'][0]['Status'] == 'resolved' for row in resolved)
    assert sql(postgres, instance, state, 'SELECT value FROM saved') == '42'
    process.kill()
    process.wait(timeout=15)
    emulator()
    assert recommendations(api) == resolved

    api.modify_db_instance(DBInstanceIdentifier='application', MultiAZ=False,
        BackupRetentionPeriod=0, ApplyImmediately=True)
    reopened = recommendations(api)
    assert all(row['Status'] == 'active' for row in reopened)
    assert {row['RecommendationId'] for row in reopened} == {row['RecommendationId'] for row in initial}
    for row in reopened:
        original = next(item for item in initial if item['RecommendationId'] == row['RecommendationId'])
        assert row['CreatedTime'] == original['CreatedTime']
        assert row['UpdatedTime'] >= original['UpdatedTime']
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)


def test_recommendation_filters_timestamps_scope_and_atomic_errors(emulator, postgres):
    _, endpoint, _ = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    instance = create(api)
    rows = recommendations(api, Locale='en')
    assert len(rows) == 2
    selected = rows[0]
    identifier = selected['RecommendationId']
    for name, value in [('recommendation-id', identifier), ('type-id', selected['TypeId']),
                        ('status', 'active'), ('severity', selected['Severity']),
                        ('dbi-resource-id', instance['DbiResourceId'])]:
        result = recommendations(api, Filters=[{'Name': name, 'Values': [value]}])
        key = {'recommendation-id': 'RecommendationId', 'type-id': 'TypeId',
               'status': 'Status', 'severity': 'Severity'}.get(name)
        assert result == ([row for row in rows if row[key] == value] if key else rows)
    assert recommendations(api, Filters=[{'Name': 'recommendation-id',
        'Values': [row['RecommendationId'] for row in rows]}]) == rows
    assert recommendations(api, Filters=[{'Name': 'recommendation-id', 'Values': [identifier]},
        {'Name': 'status', 'Values': ['resolved']}]) == []
    for name in ['recommendation-id', 'type-id', 'dbi-resource-id', 'cluster-resource-id',
                 'pg-arn', 'cluster-pg-arn']:
        assert recommendations(api, Filters=[{'Name': name, 'Values': ['absent']}]) == []
    earliest = min(row['UpdatedTime'] for row in rows)
    latest = max(row['UpdatedTime'] for row in rows)
    assert recommendations(api, LastUpdatedAfter=earliest - timedelta(seconds=1),
        LastUpdatedBefore=latest + timedelta(seconds=1)) == rows
    assert recommendations(api, LastUpdatedAfter=latest + timedelta(seconds=1)) == []
    assert recommendations(api, LastUpdatedBefore=earliest - timedelta(seconds=1)) == []

    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='111111111111')]:
        assert recommendations(other) == []
        error('InvalidParameterValue', other.modify_db_recommendation,
            RecommendationId=identifier, Status='dismissed')
    error('InvalidParameterValue', api.modify_db_recommendation,
        RecommendationId='missing', Status='dismissed')
    for arguments in [dict(Filters=[{'Name': 'unknown', 'Values': ['value']}]),
                      dict(Filters=[{'Name': 'status', 'Values': ['unknown']}]),
                      dict(Filters=[{'Name': 'severity', 'Values': ['unknown']}]),
                      dict(Locale='unknown'), dict(Marker='invalid'), dict(MaxRecords=19),
                      dict(MaxRecords=101)]:
        error('InvalidParameterValue', api.describe_db_recommendations, **arguments)
    action = selected['RecommendedActions'][0]['ActionId']
    for arguments in [dict(Status='resolved'), dict(Status='pending'),
                      dict(RecommendedActionUpdates=[{'ActionId': action, 'Status': 'ready'}]),
                      dict(RecommendedActionUpdates=[{'ActionId': 'missing', 'Status': 'applied'}]),
                      dict(RecommendedActionUpdates=[
                          {'ActionId': action, 'Status': 'applied'},
                          {'ActionId': 'missing', 'Status': 'scheduled'}])]:
        error('InvalidParameterValue', api.modify_db_recommendation,
            RecommendationId=identifier, **arguments)
        assert recommendations(api) == rows
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)


def test_recommendation_pages_include_resolved_history(emulator, postgres):
    _, endpoint, _ = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    # Reach the RDS minimum page size with only one native server running at a time.
    expected = set()
    for index in range(11):
        name = f'job-{index}'
        instance = create(api, name)
        rows = recommendations(api, Filters=[
            {'Name': 'dbi-resource-id', 'Values': [instance['DbiResourceId']]}])
        expected.update(row['RecommendationId'] for row in rows)
        api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)

    filters = [{'Name': 'status', 'Values': ['resolved']}]
    first = api.describe_db_recommendations(MaxRecords=20, Filters=filters)
    assert len(first['DBRecommendations']) == 20
    error('InvalidParameterValue', api.describe_db_recommendations, Marker=first['Marker'])
    second = api.describe_db_recommendations(Marker=first['Marker'], Filters=filters)
    assert 'Marker' not in second and len(second['DBRecommendations']) == 2
    combined = first['DBRecommendations'] + second['DBRecommendations']
    assert {row['RecommendationId'] for row in combined} == expected
    assert all(row['Status'] == 'resolved' for row in combined)
