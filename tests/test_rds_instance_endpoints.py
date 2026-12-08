"""Applications may use the PostgreSQL default port without per-instance overrides."""
import os
import subprocess

import pytest

from test_rds import client
from test_rds_instances import create, postgres, sql

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def test_default_and_custom_ports_are_isolated_and_survive_restart(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    instances = [create(api, 'first'), create(api, 'second'), create(api, 'custom', Port=15432)]
    assert [instance['Endpoint']['Port'] for instance in instances] == [5432, 5432, 15432]
    assert len({instance['Endpoint']['Address'] for instance in instances}) == 3
    for index, instance in enumerate(instances):
        sql(postgres, instance, state, f'CREATE TABLE saved(value integer); INSERT INTO saved VALUES({index})')
    env = {key: value for key, value in os.environ.items() if not key.startswith('PG')}
    env.update(PGPASSWORD="local'pass\\word1", PGSSLMODE='verify-full',
               PGSSLROOTCERT=str(state.with_suffix('.rds') / 'ca.crt'), PGCONNECT_TIMEOUT='2')
    for index, instance in enumerate(instances[:2]):
        result = subprocess.run([str(postgres / 'psql'), '--no-psqlrc', '--quiet', '--no-align', '--tuples-only',
                                 '--host='+instance['Endpoint']['Address'], '--username=developer', '--dbname=app',
                                 '--command=SELECT value FROM saved'], env=env, capture_output=True, text=True, timeout=10)
        assert result.returncode == 0, result.stderr
        assert result.stdout.strip() == str(index)
    process.terminate(); process.wait(timeout=30); emulator()
    for index, instance in enumerate(instances):
        recovered = api.describe_db_instances(DBInstanceIdentifier=instance['DBInstanceIdentifier'])['DBInstances'][0]
        assert recovered['Endpoint'] == instance['Endpoint']
        assert sql(postgres, recovered, state, 'SELECT value FROM saved') == str(index)
        api.delete_db_instance(DBInstanceIdentifier=instance['DBInstanceIdentifier'], SkipFinalSnapshot=True)


def test_saved_instances_keep_their_original_endpoint(emulator, postgres):
    import json
    import sqlite3

    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    create(api)
    process.terminate(); process.wait(timeout=30)
    # Reproduce state written before public and native ports were separated.
    with sqlite3.connect(state) as db:
        document = json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='db'").fetchone()[0])
        document['Endpoint']['Address'] = '127.0.0.1'
        document['Endpoint']['Port'] = document['Local'].pop('NativePort')
        db.execute("UPDATE rds_resources SET document=? WHERE kind='db'", [json.dumps(document)])
    emulator()
    recovered = api.describe_db_instances()['DBInstances'][0]
    assert recovered['Endpoint'] == document['Endpoint']
    assert sql(postgres, recovered, state, 'SELECT 42') == '42'
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
