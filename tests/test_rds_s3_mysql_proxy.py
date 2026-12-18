"""Verify restored data through the Aurora writer and RDS Proxy."""
import pytest

from test_rds_mysql import PASSWORD, mysql, pytestmark, sql
from test_rds_proxy_target_types import proxy
from test_rds_s3_mysql import source_backup


@pytest.mark.parametrize("source_backup", ["full", "nested"], indirect=True)
def test_s3_restore_aurora_writer_behind_proxy(emulator, mysql, source_backup):
    api, state, version, prefix = source_backup
    api.restore_db_cluster_from_s3(
        DBClusterIdentifier='target', Engine='aurora-mysql',
        MasterUsername='developer', MasterUserPassword=PASSWORD,
        DatabaseName='app', BackupRetentionPeriod=0,
        SourceEngine='mysql', SourceEngineVersion=version,
        S3BucketName='mysql-import', S3Prefix=prefix + '/',
        S3IngestionRoleArn='arn:aws:iam::000000000000:role/local-s3-import')
    api.create_db_instance(DBInstanceIdentifier='target-writer', DBClusterIdentifier='target',
                           Engine='aurora-mysql', DBInstanceClass='db.r6g.large')
    address = dict(Address=proxy(api, api.meta.endpoint_url)['Endpoint'], Port=3306)
    targets = api.register_db_proxy_targets(DBProxyName='target-proxy', DBClusterIdentifiers=['target'])
    assert targets['DBProxyTargets'][0]['TargetHealth']['State'] == 'AVAILABLE'
    expected = '1,2' if prefix == 'full' else '1,3,5'
    assert sql(mysql, state, address, 'SELECT GROUP_CONCAT(id ORDER BY id) FROM saved') == expected
    sql(mysql, state, address, "INSERT INTO saved VALUES(4,'proxy')")
    emulator.stop()
    emulator()
    assert sql(mysql, state, address, 'SELECT body FROM saved WHERE id=4') == 'proxy'
