"""Aurora endpoint discovery returns usable native addresses through the AWS Query API."""
import os

import pytest

from test_discovered_logs import services
from test_rds import client, error
from test_rds_clusters import create as cluster
from test_rds_instances import postgres, sql
from test_rds_members import create as member

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def test_builtin_endpoint_discovery_filters_scope_and_restart(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    assert api.describe_db_cluster_endpoints()['DBClusterEndpoints'] == []
    document = cluster(api)
    member(api)
    member(api, 'reader')
    endpoints = api.describe_db_cluster_endpoints(DBClusterIdentifier=document['DBClusterArn'])['DBClusterEndpoints']
    assert endpoints == [dict(DBClusterIdentifier='application', Endpoint=document[field],
                             EndpointType=kind, Status='available')
                         for kind, field in [('WRITER', 'Endpoint'), ('READER', 'ReaderEndpoint')]]
    for native in endpoints:
        address = {'Endpoint': {'Address': native['Endpoint'], 'Port': document['Port']}}
        assert sql(postgres, address, state, 'SELECT pg_is_in_recovery()') == ('t' if native['EndpointType'] == 'READER' else 'f')
    assert api.describe_db_cluster_endpoints(Filters=[dict(Name='db-cluster-endpoint-type', Values=['reader'])])['DBClusterEndpoints'] == endpoints[1:]
    assert api.describe_db_cluster_endpoints(Filters=[dict(Name='db-cluster-endpoint-status', Values=['AVAILABLE'])])['DBClusterEndpoints'] == endpoints
    for name, value in [('db-cluster-endpoint-custom-type', 'any'), ('db-cluster-endpoint-id', 'custom'), ('db-cluster-endpoint-type', 'custom')]:
        assert api.describe_db_cluster_endpoints(Filters=[dict(Name=name, Values=[value])])['DBClusterEndpoints'] == []
    assert api.describe_db_cluster_endpoints(DBClusterEndpointIdentifier='missing')['DBClusterEndpoints'] == []
    for scoped in [client(endpoint, region='eu-west-1'), client(endpoint, account='111122223333')]:
        assert scoped.describe_db_cluster_endpoints()['DBClusterEndpoints'] == []
        error('DBClusterNotFoundFault', scoped.describe_db_cluster_endpoints, DBClusterIdentifier='application')
    for arguments in [dict(MaxRecords=19), dict(Marker='invalid'), dict(Filters=[dict(Name='unknown', Values=['reader'])])]:
        error('InvalidParameterValue', api.describe_db_cluster_endpoints, **arguments)
    process.terminate(); process.wait(timeout=30)
    services('rds', '--postgres-bin', str(postgres))
    assert api.describe_db_cluster_endpoints()['DBClusterEndpoints'] == endpoints
    for name in ['reader', 'writer']:
        api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    assert api.describe_db_cluster_endpoints()['DBClusterEndpoints'] == []
