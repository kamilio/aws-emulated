"""Verify restored data through the Aurora writer and RDS Proxy."""
from test_rds_mysql import PASSWORD, mysql, pytestmark, sql
from test_rds_proxy_target_types import proxy
from test_rds_s3_mysql import source_backup


def test_s3_restore_aurora_writer_behind_proxy(emulator, mysql, source_backup):
    api, state, version = source_backup
    api.restore_db_cluster_from_s3(
        DBClusterIdentifier='target', Engine='aurora-mysql',
        MasterUsername='developer', MasterUserPassword=PASSWORD,
        DatabaseName='app', BackupRetentionPeriod=0,
        SourceEngine='mysql', SourceEngineVersion=version,
        S3BucketName='mysql-import', S3Prefix='full/',
        S3IngestionRoleArn='arn:aws:iam::000000000000:role/local-s3-import')
    api.create_db_instance(DBInstanceIdentifier='target-writer', DBClusterIdentifier='target',
                           Engine='aurora-mysql', DBInstanceClass='db.r6g.large')
    address = dict(Address=proxy(api, api.meta.endpoint_url)['Endpoint'], Port=3306)
    targets = api.register_db_proxy_targets(DBProxyName='target-proxy', DBClusterIdentifiers=['target'])
    assert targets['DBProxyTargets'][0]['TargetHealth']['State'] == 'AVAILABLE'
    assert sql(mysql, state, address, 'SELECT COUNT(*) FROM saved') == '2'
    sql(mysql, state, address, "INSERT INTO saved VALUES(4,'proxy')")
    emulator.stop()
    emulator()
    assert sql(mysql, state, address, 'SELECT body FROM saved WHERE id=4') == 'proxy'
