import sqlite3
import time

import pytest
from test_rds import client, error


def test_unconfigured_rotation_is_omitted_and_access_time_is_a_utc_day(emulator):
    process, endpoint, state = emulator()
    api = client(endpoint, 'secretsmanager')
    arn = api.create_secret(Name='ordinary', SecretString='initial')['ARN']
    described = api.describe_secret(SecretId=arn)
    assert 'RotationEnabled' not in described and 'LastAccessedDate' not in described
    assert 'RotationEnabled' not in api.list_secrets()['SecretList'][0]
    before = int(time.time() // 86400) * 86400
    api.get_secret_value(SecretId=arn)
    after = int(time.time() // 86400) * 86400
    accessed = api.describe_secret(SecretId=arn)['LastAccessedDate'].timestamp()
    assert accessed in {before, after}
    assert api.list_secrets()['SecretList'][0]['LastAccessedDate'].timestamp() == accessed
    error('ResourceNotFoundException', api.get_secret_value, SecretId=arn, VersionStage='missing')
    assert api.describe_secret(SecretId=arn)['LastAccessedDate'].timestamp() == accessed
    # Read state created by an earlier emulator without changing its credential.
    with sqlite3.connect(state) as db:
        db.execute("UPDATE secrets SET document=json_set(document,'$.RotationEnabled',json('false'),'$.LastAccessedDate',?) WHERE arn=?",(accessed+123.5,arn))
    process.kill(); process.wait(timeout=10); emulator()
    described = api.describe_secret(SecretId=arn)
    assert 'RotationEnabled' not in described
    assert described['LastAccessedDate'].timestamp() == accessed
    assert 'RotationEnabled' not in api.list_secrets()['SecretList'][0]
    assert api.get_secret_value(SecretId=arn)['SecretString'] == 'initial'


@pytest.mark.parametrize('stages', [['AWSCURRENT','AWSPREVIOUS'], ['AWSPREVIOUS','AWSCURRENT']])
def test_explicit_previous_stage_has_one_owner_and_default_rotation_moves_it(emulator, stages):
    _, endpoint, _ = emulator(); api = client(endpoint, 'secretsmanager')
    created = api.create_secret(Name='stages', SecretString='first'); arn = created['ARN']
    second = api.put_secret_value(SecretId=arn, SecretString='second', VersionStages=stages)['VersionId']
    described = api.describe_secret(SecretId=arn)['VersionIdsToStages']
    assert described == {second:['AWSCURRENT','AWSPREVIOUS']}
    all_versions = api.list_secret_version_ids(SecretId=arn, IncludeDeprecated=True)['Versions']
    assert len([v for v in all_versions if 'AWSPREVIOUS' in v['VersionStages']]) == 1
    third = api.put_secret_value(SecretId=arn, SecretString='third')['VersionId']
    assert api.describe_secret(SecretId=arn)['VersionIdsToStages'] == {second:['AWSPREVIOUS'],third:['AWSCURRENT']}
    assert api.get_secret_value(SecretId=arn, VersionId=created['VersionId'])['SecretString'] == 'first'
    assert api.get_secret_value(SecretId=arn, VersionStage='AWSPREVIOUS')['SecretString'] == 'second'


def test_secret_without_a_value_has_no_phantom_versions(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint, 'secretsmanager')
    arn = api.create_secret(Name='metadata-only')['ARN']
    assert api.list_secret_version_ids(SecretId=arn, IncludeDeprecated=True)['Versions'] == []
    error('ResourceNotFoundException', api.get_secret_value, SecretId=arn)
    process.kill(); process.wait(timeout=10); emulator()
    assert api.list_secret_version_ids(SecretId=arn)['Versions'] == []
    value = api.put_secret_value(SecretId=arn, SecretString='created later')
    assert [v['VersionId'] for v in api.list_secret_version_ids(SecretId=arn)['Versions']] == [value['VersionId']]


def test_access_dates_belong_to_the_version_read_and_survive_restart(emulator):
    process, endpoint, state = emulator()
    api = client(endpoint, 'secretsmanager')
    first = api.create_secret(Name='version-access', SecretString='first')
    arn, first_id = first['ARN'], first['VersionId']
    second_id = api.put_secret_value(SecretId=arn, SecretString='second')['VersionId']

    def versions():
        return {v['VersionId']: v for v in api.list_secret_version_ids(SecretId=arn, IncludeDeprecated=True)['Versions']}

    assert all('LastAccessedDate' not in v for v in versions().values())
    before = int(time.time() // 86400) * 86400
    assert api.get_secret_value(SecretId=arn)['SecretString'] == 'second'
    after = int(time.time() // 86400) * 86400
    accessed = versions()[second_id]['LastAccessedDate'].timestamp()
    assert accessed in {before, after}
    assert 'LastAccessedDate' not in versions()[first_id]
    with sqlite3.connect(state) as db:
        db.execute("UPDATE secret_versions SET document=json_set(document,'$.LastAccessedDate',?) WHERE arn=? AND id=?", (accessed-86400, arn, second_id))
    before = int(time.time() // 86400) * 86400
    assert api.get_secret_value(SecretId=arn, VersionStage='AWSPREVIOUS')['SecretString'] == 'first'
    after = int(time.time() // 86400) * 86400
    error('ResourceNotFoundException', api.get_secret_value, SecretId=arn, VersionId=first_id, VersionStage='AWSCURRENT')
    values = versions()
    assert values[first_id]['LastAccessedDate'].timestamp() in {before, after}
    assert values[second_id]['LastAccessedDate'].timestamp() == accessed-86400
    process.kill(); process.wait(timeout=10); emulator()
    assert versions() == values
    assert api.describe_secret(SecretId=arn)['LastAccessedDate'] == values[first_id]['LastAccessedDate']
    assert all('SecretString' not in v and 'SecretBinary' not in v for v in values.values())


def test_access_metadata_writes_roll_back_together(emulator):
    _, endpoint, state = emulator()
    api = client(endpoint, 'secretsmanager')
    arn = api.create_secret(Name='access-rollback', SecretString='value')['ARN']
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER reject_access BEFORE UPDATE ON secrets BEGIN SELECT RAISE(ABORT,'injected access write failure'); END")
    try:
        error('InternalError', api.get_secret_value, SecretId=arn)
    finally:
        with sqlite3.connect(state) as db:
            db.execute('DROP TRIGGER reject_access')
    assert 'LastAccessedDate' not in api.describe_secret(SecretId=arn)
    assert 'LastAccessedDate' not in api.list_secret_version_ids(SecretId=arn)['Versions'][0]
    assert api.get_secret_value(SecretId=arn)['SecretString'] == 'value'
    assert 'LastAccessedDate' in api.list_secret_version_ids(SecretId=arn)['Versions'][0]
