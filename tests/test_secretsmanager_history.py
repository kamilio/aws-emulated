import json
import os
import sqlite3

from test_rds import client, error


def test_history_reads_stages_and_pagination_survive_upgrade(emulator):
    binary = os.environ.get('AWS_MOCK_SECRETS_BINARY')
    process, endpoint, state = emulator(executable=binary)
    api = client(endpoint, 'secretsmanager')
    created = api.create_secret(Name='history', SecretString='current')
    arn, current = created['ARN'], created['VersionId']
    # Model a long-lived secret without spending the test on writes/rotations.
    history = {f'{index:032}': {'SecretString': str(index) + 'x' * 65500,
               'VersionStages': [], 'CreatedDate': 1700000000 + index}
               for index in range(103)}
    with sqlite3.connect(state) as db:
        db.executemany('INSERT INTO secret_versions(arn,id,document) VALUES(?,?,?)',
                       [(arn, key, json.dumps(value)) for key, value in history.items()])
        # Simulate the persisted schema from before indexed history reads.
        db.execute('DROP INDEX IF EXISTS secret_versions_labeled')
    process.kill(); process.wait(timeout=10); process, _, _ = emulator(executable=binary)

    assert api.get_secret_value(SecretId=arn)['SecretString'] == 'current'
    assert api.get_secret_value(SecretId=arn, VersionId=current)['SecretString'] == 'current'
    old = next(iter(history))
    assert api.get_secret_value(SecretId=arn, VersionId=old)['SecretString'] == history[old]['SecretString']
    error('ResourceNotFoundException', api.get_secret_value, SecretId=arn, VersionId=old, VersionStage='AWSCURRENT')
    error('ResourceNotFoundException', api.get_secret_value, SecretId=arn, VersionStage='absent')
    assert api.describe_secret(SecretId=arn)['VersionIdsToStages'] == {current: ['AWSCURRENT']}
    assert api.list_secrets(MaxResults=1)['SecretList'][0]['SecretVersionsToStages'] == {current: ['AWSCURRENT']}
    assert [v['VersionId'] for v in api.list_secret_version_ids(SecretId=arn)['Versions']] == [current]
    pages = []
    options = {'SecretId': arn, 'IncludeDeprecated': True, 'MaxResults': 7}
    while True:
        page = api.list_secret_version_ids(**options)
        pages.append(page)
        if 'NextToken' not in page:
            break
        options['NextToken'] = page['NextToken']
    versions = [v for page in pages for v in page['Versions']]
    assert len(versions) == 104
    assert [v['VersionId'] for v in versions] == sorted([*history, current])
    assert all(len(page['Versions']) <= 7 for page in pages)
    assert 'NextToken' not in pages[-1]
    assert all('SecretString' not in v and 'SecretBinary' not in v for v in versions)
    accessed = {v['VersionId'] for v in versions if 'LastAccessedDate' in v}
    assert accessed == {old, current}
    assert api.list_secret_version_ids(SecretId=arn, IncludeDeprecated=True, NextToken='104')['Versions'] == []
    for token in ['105', '-1', 'invalid', str(2**64-1)]:
        error('InvalidParameterException', api.list_secret_version_ids, SecretId=arn, IncludeDeprecated=True, NextToken=token)

    api.update_secret_version_stage(SecretId=arn, VersionStage='AWSCURRENT',
                                   MoveToVersionId=old, RemoveFromVersionId=current)
    assert api.get_secret_value(SecretId=arn)['VersionId'] == old
    assert api.get_secret_value(SecretId=arn, VersionStage='AWSPREVIOUS')['VersionId'] == current
    assert api.describe_secret(SecretId=arn)['VersionIdsToStages'] == {old: ['AWSCURRENT'], current: ['AWSPREVIOUS']}
    process.kill(); process.wait(timeout=10); process, _, _ = emulator(executable=binary)
    assert api.get_secret_value(SecretId=arn)['SecretString'] == history[old]['SecretString']


def test_indexed_deletion_cleanup_preserves_active_restored_and_future_secrets(emulator):
    binary = os.environ.get('AWS_MOCK_SECRETS_BINARY')
    process, endpoint, state = emulator(executable=binary)
    api = client(endpoint, 'secretsmanager')
    arns = {name: api.create_secret(Name=name, SecretString=name)['ARN']
            for name in ['active', 'expired', 'future', 'restored']}
    for name in ['expired', 'future', 'restored']:
        api.delete_secret(SecretId=name, RecoveryWindowInDays=7)
    api.restore_secret(SecretId='restored')
    with sqlite3.connect(state) as db:
        db.execute("UPDATE secrets SET document=json_set(document,'$.DeletedDate',1) WHERE arn=?", [arns['expired']])
        db.execute('DROP INDEX IF EXISTS secrets_deletion_date')
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert api.get_secret_value(SecretId='active')['SecretString'] == 'active'
    assert api.get_secret_value(SecretId='restored')['SecretString'] == 'restored'
    error('ResourceNotFoundException', api.describe_secret, SecretId='expired')
    error('InvalidRequestException', api.get_secret_value, SecretId='future')
    assert {v['Name'] for v in api.list_secrets(IncludePlannedDeletion=True)['SecretList']} == {'active', 'future', 'restored'}
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM secret_versions WHERE arn=?', [arns['expired']]).fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM secret_versions').fetchone()[0] == 3
    api.restore_secret(SecretId='future')
    assert api.get_secret_value(SecretId='future')['SecretString'] == 'future'


def test_version_mutations_do_not_rewrite_unrelated_deprecated_values(emulator):
    _, endpoint, state = emulator(executable=os.environ.get('AWS_MOCK_SECRETS_BINARY'))
    api = client(endpoint, 'secretsmanager')
    first = api.create_secret(Name='bounded-writes', SecretString='initial')
    arn = first['ARN']
    untouched, promoted = '0' * 32, '1' * 32
    original = json.dumps({'SecretString': 'historical', 'VersionStages': [], 'CreatedDate': 1700000000})
    with sqlite3.connect(state) as db:
        db.executemany('INSERT INTO secret_versions(arn,id,document) VALUES(?,?,?)',
                       [(arn, version, original) for version in [untouched, promoted]])
        db.execute("CREATE TRIGGER reject_unrelated_history BEFORE UPDATE ON secret_versions WHEN OLD.id='" + untouched + "' BEGIN SELECT RAISE(ABORT,'rewrote unrelated deprecated version'); END")
    second = api.put_secret_value(SecretId=arn, SecretString='second')
    third = api.put_secret_value(SecretId=arn, SecretString='third')
    # Idempotent tokens still find a version after its last stage is removed.
    assert api.put_secret_value(SecretId=arn, SecretString='initial', ClientRequestToken=first['VersionId'])['VersionId'] == first['VersionId']
    assert api.create_secret(Name='bounded-writes', SecretString='initial', ClientRequestToken=first['VersionId'])['VersionId'] == first['VersionId']
    error('ResourceExistsException', api.put_secret_value, SecretId=arn, SecretString='changed historical data', ClientRequestToken=first['VersionId'])
    api.update_secret_version_stage(SecretId=arn, VersionStage='AWSCURRENT', MoveToVersionId=promoted, RemoveFromVersionId=third['VersionId'])
    assert api.get_secret_value(SecretId=arn)['SecretString'] == 'historical'
    assert api.get_secret_value(SecretId=arn, VersionStage='AWSPREVIOUS')['VersionId'] == third['VersionId']
    api.update_secret(SecretId=arn, SecretString='updated')
    assert api.get_secret_value(SecretId=arn)['SecretString'] == 'updated'
    assert api.get_secret_value(SecretId=arn, VersionStage='AWSPREVIOUS')['VersionId'] == promoted
    assert api.get_secret_value(SecretId=arn, VersionId=second['VersionId'])['SecretString'] == 'second'
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT document FROM secret_versions WHERE arn=? AND id=?', [arn, untouched]).fetchone()[0] == original
