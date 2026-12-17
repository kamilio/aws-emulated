"""Engine discovery describes the configured native runtime for AWS configuration tools."""
import os
from pathlib import Path

import pytest

from test_discovered_logs import services
from test_rds import client, error
from test_rds_instances import postgres
from test_rds_clusters import sql

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


@pytest.mark.parametrize('major', ['16', '17'])
def test_engine_catalog_filters_match_usable_native_aurora(services, postgres, major):
    if major == '17':
        if not os.environ.get('AWS_MOCK_POSTGRES17_BIN'):
            pytest.skip('Set AWS_MOCK_POSTGRES17_BIN for PostgreSQL 17')
        postgres = Path(os.environ['AWS_MOCK_POSTGRES17_BIN']).resolve()
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    versions = api.describe_db_engine_versions()['DBEngineVersions']
    assert {entry['Engine'] for entry in versions} >= {'postgres', 'aurora-postgresql'}
    selected = api.describe_db_engine_versions(Engine='aurora-postgresql', EngineVersion=major, DefaultOnly=True)['DBEngineVersions']
    assert len(selected) == 1
    engine = selected[0]
    assert engine['EngineVersion'].startswith(major+'.')
    assert engine['DBParameterGroupFamily'] == 'aurora-postgresql'+major
    assert engine['Status'] == 'available' and engine['SupportedEngineModes'] == ['provisioned', 'serverless']
    assert engine['ExportableLogTypes'] == ['postgresql']
    assert engine['ServerlessV2FeaturesSupport'] == dict(MinCapacity=0, MaxCapacity=256)
    assert api.describe_db_engine_versions(DBParameterGroupFamily=engine['DBParameterGroupFamily'])['DBEngineVersions'] == selected
    assert api.describe_db_engine_versions(Filters=[dict(Name='engine', Values=['aurora-postgresql']),
        dict(Name='engine-mode', Values=['provisioned']), dict(Name='status', Values=['available'])])['DBEngineVersions'] == selected
    assert api.describe_db_engine_versions(Engine='aurora-postgresql', Filters=[dict(Name='engine-mode', Values=['serverless'])])['DBEngineVersions'] == selected
    assert api.describe_db_engine_versions(Engine='postgres', Filters=[dict(Name='engine-mode', Values=['serverless'])])['DBEngineVersions'] == []
    assert api.describe_db_engine_versions(Filters=[dict(Name='status', Values=['deprecated'])])['DBEngineVersions'] == []
    error('InvalidParameterValue', api.describe_db_engine_versions, Filters=[dict(Name='unknown', Values=['x'])])
    error('InvalidParameterValue', api.describe_db_engine_versions, MaxRecords=19)
    error('InvalidParameterValue', api.describe_db_engine_versions, Marker='invalid')
    cluster = api.create_db_cluster(DBClusterIdentifier='from-catalog', Engine=engine['Engine'], EngineVersion=engine['EngineVersion'],
        MasterUsername='developer', MasterUserPassword="local'pass\\word1", DatabaseName='app', BackupRetentionPeriod=0)['DBCluster']
    assert sql(postgres, cluster, state, 'SHOW server_version').split()[0] == engine['EngineVersion']
    api.delete_db_cluster(DBClusterIdentifier='from-catalog', SkipFinalSnapshot=True)


def test_missing_native_runtime_explains_manual_dependency_configuration(services, tmp_path):
    binaries = tmp_path / 'missing-postgres'
    binaries.mkdir()
    _, endpoint, _ = services('rds', '--postgres-bin', str(binaries))
    api = client(endpoint)
    response = error('InternalError', api.describe_db_engine_versions, Engine='postgres')
    message = response['Error']['Message']
    assert 'install PostgreSQL' in message and 'client tools' in message and 'AWS_MOCK_POSTGRES_BIN' in message
    assert api.describe_db_clusters()['DBClusters'] == []
