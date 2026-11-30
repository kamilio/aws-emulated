"""PGlite backend contract, using the application's existing lease server."""
import json
import os
import socket
import tempfile
from pathlib import Path

import pytest
from test_rds import client, error

pytestmark = pytest.mark.skipif(not os.environ.get('PGLITE_TEST_SERVER'), reason='Set PGLITE_TEST_SERVER to the lease-protocol server executable')


@pytest.fixture
def tmp_path():
    # Unix sockets have a short platform path limit; do not include test names.
    with tempfile.TemporaryDirectory(prefix='rds', dir='.work') as directory:
        yield Path(directory).resolve()


def sql(instance, statement):
    with socket.socket(socket.AF_UNIX) as connection:
        connection.settimeout(10)
        connection.connect(instance['Endpoint']['Address'])
        connection.sendall((json.dumps({'op': 'batch', 'sql': statement, 'results': True}) + '\n').encode())
        reader = connection.makefile('rb')
        header = json.loads(reader.readline())
        assert header['ok'], header
        return [json.loads(reader.readline()) for _ in range(header['count'])]


def test_pglite_lifecycle_permissions_and_persistence(emulator):
    binary = os.environ.get('PGLITE_TEST_EMULATOR')
    process, endpoint, _ = emulator('--pglite-server', os.environ['PGLITE_TEST_SERVER'], executable=binary)
    api = client(endpoint)
    instance = api.create_db_instance(DBInstanceIdentifier='application', DBInstanceClass='db.t3.micro', Engine='postgres',
        EngineVersion='19', MasterUsername='developer', MasterUserPassword='local-password1', DBName='postgres',
        AllocatedStorage=20, BackupRetentionPeriod=0, DeletionProtection=True)['DBInstance']
    assert instance['DBInstanceStatus'] == 'available'
    assert instance['EngineVersion'].startswith('19.')
    assert api.modify_db_instance(DBInstanceIdentifier='application', EngineVersion='19', ApplyImmediately=True)['DBInstance']['EngineVersion'].startswith('19.')
    error('NotImplemented', api.modify_db_instance, DBInstanceIdentifier='application', EngineVersion='16', ApplyImmediately=True)
    assert instance['Endpoint']['Port'] == 0
    path = Path(instance['Endpoint']['Address'])
    assert path.is_socket()
    assert path.stat().st_mode & 0o777 == 0o600
    sql(instance, "CREATE TABLE private(org text, value text); INSERT INTO private VALUES('one','first'),('two','second'); "
        "CREATE ROLE runtime NOLOGIN; GRANT SELECT ON private TO runtime; ALTER TABLE private ENABLE ROW LEVEL SECURITY; "
        "CREATE POLICY tenant ON private TO runtime USING(org=current_setting('app.org',true));")
    assert sql(instance, "BEGIN; SET LOCAL ROLE runtime; SELECT value FROM private; COMMIT") == []
    assert sql(instance, "BEGIN; SET LOCAL ROLE runtime; SET LOCAL app.org='one'; SELECT value FROM private; COMMIT") == [[['t', 'first']]]
    assert len(sql(instance, 'SELECT value FROM private')) == 2
    error('NotImplemented', api.create_db_snapshot, DBInstanceIdentifier='application', DBSnapshotIdentifier='unsupported')
    error('InvalidParameterValue', api.delete_db_instance, DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    api.stop_db_instance(DBInstanceIdentifier='application')
    instance = api.start_db_instance(DBInstanceIdentifier='application')['DBInstance']
    assert instance['Endpoint']['Address'] == str(path)
    assert len(sql(instance, 'SELECT value FROM private')) == 2
    process.kill()
    process.wait(timeout=20)
    _, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    instance = api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0]
    assert instance['DBInstanceStatus'] == 'available'
    assert len(sql(instance, 'SELECT value FROM private')) == 2
    api.modify_db_instance(DBInstanceIdentifier='application', DeletionProtection=False, ApplyImmediately=True)
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    assert not path.parent.exists()


def test_pglite_rejects_unsupported_transport_and_database_options(emulator):
    _, endpoint, _ = emulator('--pglite-server', os.environ['PGLITE_TEST_SERVER'], executable=os.environ.get('PGLITE_TEST_EMULATOR'))
    api = client(endpoint)
    fields = dict(DBInstanceIdentifier='application', DBInstanceClass='db.t3.micro', Engine='postgres',
        MasterUsername='developer', MasterUserPassword='local-password1', AllocatedStorage=20, BackupRetentionPeriod=0)
    for unsupported in [{'Port': 5432}, {'DBName': 'other'}, {'PubliclyAccessible': True}, {'ManageMasterUserPassword': True}]:
        error('NotImplemented', api.create_db_instance, **fields, **unsupported)
    assert api.describe_db_instances()['DBInstances'] == []
