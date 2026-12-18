"""Interrupted native database moves recover before and after source removal."""
import os
import shlex
from concurrent.futures import ThreadPoolExecutor

import pytest
from botocore.exceptions import BotoCoreError

from test_discovered_logs import services, until
from test_rds import client
from test_rds_clusters import create as create_cluster, sql
from test_rds_data_groups import ready
from test_rds_instances import postgres
from test_rds_members import create as create_member

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


@pytest.mark.parametrize('interruption', ['second-restore', 'first-source-drop', 'source-space-drop'])
def test_execute_move_crash_recovers_databases(services, postgres, tmp_path, interruption):
    binaries = tmp_path / 'postgres-bin'
    binaries.mkdir()
    # Installed native tools can themselves be scripts with relative library paths.
    for path in postgres.iterdir():
        wrapper = binaries / path.name
        wrapper.write_text('#!/bin/sh\nexec ' + shlex.quote(str(path)) + ' "$@"\n')
        wrapper.chmod(0o755)
    process, endpoint, state = services('rds', '--postgres-bin', str(binaries))
    api = client(endpoint)
    source = create_cluster(api, 'source', StorageType='aurora-iopt1')
    target = create_cluster(api, 'target', StorageType='aurora-iopt1')
    for name in ['source', 'target']:
        create_member(api, name + '-writer', cluster=name)
    group = api.create_data_group(DBClusterIdentifier='source', DataGroupName='tenant42',
        EnableEndpoint=True, DataGroupEndpointName='tenant42')['DataGroup']
    identifier = group['DataGroupIdentifier']
    group = ready(api, identifier)
    address = dict(source, Endpoint=group['Endpoint'])
    for name, limit, value in [('tenantfirst', 7, 42), ('tenantsecond', 11, 84)]:
        sql(postgres, source, state, f'CREATE DATABASE {name} TABLESPACE tenant42 CONNECTION LIMIT {limit}')
        sql(postgres, address, state,
            f'CREATE TABLE saved(value integer PRIMARY KEY); INSERT INTO saved VALUES ({value})', database=name)
    request = dict(DataGroupIdentifier=identifier, TargetDBClusterIdentifier='target')
    api.move_data_group(**request, MoveOperation='prepare-move')
    ready(api, identifier, 'ready-to-move')
    event_scope = dict(SourceType='data-group', SourceIdentifier=identifier, EventCategories=['failure'])
    assert api.describe_events(**event_scope)['Events'] == []

    marker = tmp_path / 'interrupted'
    # The emulator owns this child. Do not leave an orphan shell waiting forever
    # after SIGKILL, including when an assertion in the test fails.
    pause = f'''touch {shlex.quote(str(marker))}
while kill -0 {process.pid} 2>/dev/null; do sleep 0.05; done
exit 1
'''
    if interruption == 'second-restore':
        first = shlex.quote(str(tmp_path / 'first-restore'))
        (binaries / 'pg_restore').write_text(f'''#!/bin/sh
if mkdir {first} 2>/dev/null; then
    exec {shlex.quote(str(postgres / 'pg_restore'))} "$@"
fi
{pause}''')
    else:
        pattern = ('^DROP DATABASE "tenant(first|second)";?$' if interruption == 'first-source-drop'
                   else '^DROP TABLESPACE "tenant42";?$')
        capture = shlex.quote(str(tmp_path / 'psql-input'))
        (binaries / 'psql').write_text(f'''#!/bin/sh
input={capture}.$$
trap 'rm -f "$input"' EXIT
cat > "$input"
{shlex.quote(str(postgres / 'psql'))} "$@" < "$input"
status=$?
if [ "$status" -eq 0 ] && grep -Eq '{pattern}' "$input"; then
    {pause}
fi
exit "$status"
''')
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(api.move_data_group, **request, MoveOperation='execute-move')
        try:
            until(marker.exists)
            paused = api.describe_data_groups(DataGroupIdentifier=identifier)['DataGroups'][0]
            assert paused['Status'] == 'move-in-progress'
        finally:
            process.kill()
            process.wait(timeout=10)
        # The response might already have acknowledged an asynchronous move.
        try:
            future.result(timeout=15)
        except BotoCoreError:
            assert process.returncode is not None

    process, _, _ = services('rds', '--postgres-bin', str(postgres))
    expected = 'ready-to-move' if interruption == 'second-restore' else 'active'
    recovered = ready(api, identifier, expected)
    assert recovered['DBClusterIdentifier'] == ('source' if interruption == 'second-restore' else 'target')
    for key in ['DataGroupIdentifier', 'DataGroupArn', 'Endpoint', 'ReaderEndpoint']:
        assert recovered[key] == group[key]
    limits = "SELECT datname,datconnlimit FROM pg_database WHERE datname IN ('tenantfirst','tenantsecond') ORDER BY datname"
    assert sql(postgres, address, state, limits) == 'tenantfirst|7\ntenantsecond|11'
    for name, value in [('tenantfirst', '42'), ('tenantsecond', '84')]:
        assert sql(postgres, address, state, 'SELECT value FROM saved', database=name) == value
    assert not list(state.with_suffix('.rds').glob('*/data-move-*'))
    assert sql(postgres, target, state, "SELECT count(*) FROM pg_tablespace WHERE left(spcname, 3)='dg_'") == '0'

    failures = api.describe_events(**event_scope)['Events']
    if interruption == 'second-restore':
        assert len(failures) == 1
        assert failures[0]['SourceType'] == 'data-group'
        assert failures[0]['SourceIdentifier'] == identifier
        assert failures[0]['SourceArn'] == group['DataGroupArn']
        assert failures[0]['EventCategories'] == ['failure']
        assert 'RDS-EVENT-0534' in failures[0]['Message']
        process.terminate()
        process.wait(timeout=30)
        services('rds', '--postgres-bin', str(postgres))
        recovered = ready(api, identifier, expected)
        assert api.describe_events(**event_scope)['Events'] == failures
    else:
        assert failures == []

    if interruption == 'second-restore':
        assert recovered['TargetDBClusterIdentifier'] == 'target'
        assert sql(postgres, target, state,
            "SELECT count(*) FROM pg_database WHERE datname IN ('tenantfirst','tenantsecond')") == '0'
        assert sql(postgres, target, state,
            "SELECT count(*) FROM pg_tablespace WHERE spcname='tenant42'") == '0'
        api.move_data_group(**request, MoveOperation='execute-move')
        recovered = ready(api, identifier)

    assert recovered['DBClusterIdentifier'] == 'target'
    assert api.describe_events(**event_scope)['Events'] == failures
    assert not recovered.get('TargetDBClusterIdentifier')
    assert recovered['Endpoint'] == group['Endpoint']
    assert sql(postgres, address, state, limits) == 'tenantfirst|7\ntenantsecond|11'
    for name, value in [('tenantfirst', '42'), ('tenantsecond', '84')]:
        assert sql(postgres, address, state, 'SELECT value FROM saved', database=name) == value
    assert sql(postgres, source, state,
        "SELECT count(*) FROM pg_database WHERE datname IN ('tenantfirst','tenantsecond')") == '0'
    assert sql(postgres, source, state,
        "SELECT count(*) FROM pg_tablespace WHERE spcname='tenant42'") == '0'
    assert not list(state.with_suffix('.rds').glob('*/data-move-*'))
    for name in ['tenantfirst', 'tenantsecond']:
        sql(postgres, target, state, f'DROP DATABASE {name}')
    api.delete_data_group(DataGroupIdentifier=identifier)
    until(lambda: not api.describe_data_groups()['DataGroups'])
    for name in ['source', 'target']:
        api.delete_db_instance(DBInstanceIdentifier=name + '-writer')
        api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)
