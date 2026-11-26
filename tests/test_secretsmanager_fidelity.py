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
