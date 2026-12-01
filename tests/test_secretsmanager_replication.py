import os
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_sns import client


def test_secret_replicas_sync_values_versions_metadata_and_survive_restart(emulator):
    binary=os.environ.get('AWS_MOCK_SECRETS_BINARY')
    process,endpoint,_=emulator(executable=binary)
    primary=client(endpoint,'secretsmanager');replica=client(endpoint,'secretsmanager',region='eu-west-1')
    secret=primary.create_secret(Name='replicated-secret',SecretString='first',Description='primary',Tags=[{'Key':'stage','Value':'initial'}],AddReplicaRegions=[{'Region':'eu-west-1'}])
    arn=secret['ARN'];regional=arn.replace(':us-east-1:',':eu-west-1:')
    assert secret['ReplicationStatus'][0]['Status']=='InSync'
    assert primary.describe_secret(SecretId=arn)['PrimaryRegion']=='us-east-1'
    assert replica.describe_secret(SecretId=regional)['PrimaryRegion']=='us-east-1'
    assert [row['ARN'] for row in replica.list_secrets(Filters=[{'Key':'primary-region','Values':['us-east-1']}])['SecretList']]==[regional]
    assert replica.list_secrets(Filters=[{'Key':'primary-region','Values':['eu-west-1']}])['SecretList']==[]
    value=replica.get_secret_value(SecretId=regional)
    assert value['SecretString']=='first' and value['VersionId']==secret['VersionId']
    second=primary.put_secret_value(SecretId=arn,SecretBinary=b'new binary\0')
    assert replica.get_secret_value(SecretId=regional)['SecretBinary']==b'new binary\0'
    assert replica.get_secret_value(SecretId=regional,VersionStage='AWSPREVIOUS')['SecretString']=='first'
    primary.update_secret_version_stage(SecretId=arn,VersionStage='AWSCURRENT',MoveToVersionId=secret['VersionId'],RemoveFromVersionId=second['VersionId'])
    primary.update_secret(SecretId=arn,Description='updated')
    primary.tag_resource(SecretId=arn,Tags=[{'Key':'stage','Value':'updated'}])
    assert replica.describe_secret(SecretId=regional)['Description']=='updated'
    assert replica.describe_secret(SecretId=regional)['Tags']==[{'Key':'stage','Value':'updated'}]
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert replica.get_secret_value(SecretId=regional)['SecretString']=='first'
    assert replica.get_secret_value(SecretId=regional,VersionId=second['VersionId'])['SecretBinary']==b'new binary\0'
    for operation,kwargs in [(replica.put_secret_value,{'SecretString':'forbidden'}),(replica.update_secret,{'Description':'forbidden'}),(replica.delete_secret,{'ForceDeleteWithoutRecovery':True}),(replica.tag_resource,{'Tags':[{'Key':'x','Value':'y'}]})]:
        with pytest.raises(ClientError,match='InvalidRequestException'):operation(SecretId=regional,**kwargs)
    with pytest.raises(ClientError,match='InvalidRequestException'):primary.delete_secret(SecretId=arn,ForceDeleteWithoutRecovery=True)
    for other in [client(endpoint,'secretsmanager',account='111111111111',region='eu-west-1'),client(endpoint,'secretsmanager',region='ap-southeast-1')]:
        with pytest.raises(ClientError,match='ResourceNotFoundException'):other.get_secret_value(SecretId=regional)
    primary.remove_regions_from_replication(SecretId=arn,RemoveReplicaRegions=['eu-west-1'])
    with pytest.raises(ClientError,match='ResourceNotFoundException'):replica.describe_secret(SecretId=regional)
    primary.delete_secret(SecretId=arn,ForceDeleteWithoutRecovery=True)


def test_replication_conflicts_require_explicit_overwrite_and_promotion_detaches(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_SECRETS_BINARY'))
    primary=client(endpoint,'secretsmanager');replica=client(endpoint,'secretsmanager',region='eu-west-1')
    original=replica.create_secret(Name='conflict',SecretString='unrelated')
    source=primary.create_secret(Name='conflict',SecretString='source')
    status=primary.replicate_secret_to_regions(SecretId=source['ARN'],AddReplicaRegions=[{'Region':'eu-west-1'},{'Region':'ap-southeast-1'}])['ReplicationStatus']
    assert {row['Region']:row['Status'] for row in status}=={'eu-west-1':'Failed','ap-southeast-1':'InSync'}
    assert replica.get_secret_value(SecretId=original['ARN'])['SecretString']=='unrelated'
    primary.remove_regions_from_replication(SecretId=source['ARN'],RemoveReplicaRegions=['eu-west-1'])
    assert replica.get_secret_value(SecretId=original['ARN'])['SecretString']=='unrelated'
    status=primary.replicate_secret_to_regions(SecretId=source['ARN'],AddReplicaRegions=[{'Region':'eu-west-1'}],ForceOverwriteReplicaSecret=True)['ReplicationStatus']
    assert all(row['Status']=='InSync' for row in status)
    regional=source['ARN'].replace(':us-east-1:',':eu-west-1:')
    with pytest.raises(ClientError,match='ResourceNotFoundException'):replica.describe_secret(SecretId=original['ARN'])
    assert replica.stop_replication_to_replica(SecretId=regional)['ARN']==regional
    assert 'PrimaryRegion' not in replica.describe_secret(SecretId=regional)
    replica.put_secret_value(SecretId=regional,SecretString='independent')
    primary.put_secret_value(SecretId=source['ARN'],SecretString='changed primary')
    assert replica.get_secret_value(SecretId=regional)['SecretString']=='independent'
    assert [row['Region'] for row in primary.describe_secret(SecretId=source['ARN'])['ReplicationStatus']]==['ap-southeast-1']
    primary.remove_regions_from_replication(SecretId=source['ARN'],RemoveReplicaRegions=['ap-southeast-1'])
    primary.delete_secret(SecretId=source['ARN'],ForceDeleteWithoutRecovery=True)
    assert replica.get_secret_value(SecretId=regional)['SecretString']=='independent'


def test_replica_write_failure_keeps_old_data_and_supports_explicit_retry(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_SECRETS_BINARY'))
    primary=client(endpoint,'secretsmanager');replica=client(endpoint,'secretsmanager',region='eu-west-1')
    source=primary.create_secret(Name='atomic',SecretString='original',AddReplicaRegions=[{'Region':'eu-west-1'}])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_replica_version BEFORE UPDATE ON secret_versions WHEN OLD.arn LIKE '%:eu-west-1:%' BEGIN SELECT RAISE(ABORT,'injected'); END")
    primary.put_secret_value(SecretId=source['ARN'],SecretString='updated')
    assert primary.get_secret_value(SecretId=source['ARN'])['SecretString']=='updated'
    assert primary.describe_secret(SecretId=source['ARN'])['ReplicationStatus'][0]['Status']=='Failed'
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_replica_version')
    assert replica.get_secret_value(SecretId='atomic')['SecretString']=='original'
    primary.replicate_secret_to_regions(SecretId=source['ARN'],AddReplicaRegions=[{'Region':'eu-west-1'}])
    assert replica.get_secret_value(SecretId='atomic')['SecretString']=='updated'


def test_invalid_replication_regions_do_not_create_partial_primary_or_replicas(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_SECRETS_BINARY'))
    api=client(endpoint,'secretsmanager')
    for regions in [[{'Region':'us-east-1'}],[{'Region':'cn-north-1'}],[{'Region':'not-a-region'}],[{'Region':'eu-west-1'},{'Region':'us-east-1'}]]:
        with pytest.raises(ClientError,match='InvalidParameterException'):
            api.create_secret(Name='invalid',SecretString='value',AddReplicaRegions=regions)
        assert api.list_secrets()['SecretList']==[]
    assert client(endpoint,'secretsmanager',region='eu-west-1').list_secrets()['SecretList']==[]


def test_force_overwrite_promoted_secret_discards_independent_versions(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_SECRETS_BINARY'))
    primary=client(endpoint,'secretsmanager');replica=client(endpoint,'secretsmanager',region='eu-west-1')
    source=primary.create_secret(Name='promoted',SecretString='source',AddReplicaRegions=[{'Region':'eu-west-1'}])
    regional=source['ARN'].replace(':us-east-1:',':eu-west-1:')
    replica.stop_replication_to_replica(SecretId=regional)
    extra=replica.put_secret_value(SecretId=regional,SecretString='independent extra version')
    status=primary.replicate_secret_to_regions(SecretId=source['ARN'],AddReplicaRegions=[{'Region':'eu-west-1'}])['ReplicationStatus']
    assert status[0]['Status']=='Failed'
    assert replica.get_secret_value(SecretId=regional)['VersionId']==extra['VersionId']
    primary.replicate_secret_to_regions(SecretId=source['ARN'],AddReplicaRegions=[{'Region':'eu-west-1'}],ForceOverwriteReplicaSecret=True)
    assert replica.get_secret_value(SecretId=regional)['SecretString']=='source'
    with pytest.raises(ClientError,match='ResourceNotFoundException'):replica.get_secret_value(SecretId=regional,VersionId=extra['VersionId'])


def test_replication_cannot_replace_or_clone_service_owned_credentials(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_SECRETS_BINARY'))
    primary=client(endpoint,'secretsmanager');replica=client(endpoint,'secretsmanager',region='eu-west-1')
    source=primary.create_secret(Name='owned',SecretString='source')
    owned=replica.create_secret(Name='owned',SecretString='managed password')
    with sqlite3.connect(database) as db:
        db.execute("UPDATE secrets SET document=json_set(document,'$.OwningService','rds') WHERE arn=?",(owned['ARN'],))
    status=primary.replicate_secret_to_regions(SecretId=source['ARN'],AddReplicaRegions=[{'Region':'eu-west-1'}],ForceOverwriteReplicaSecret=True)['ReplicationStatus']
    assert status[0]['Status']=='Failed'
    assert replica.get_secret_value(SecretId=owned['ARN'])['SecretString']=='managed password'
    with pytest.raises(ClientError,match='InvalidRequestException'):replica.replicate_secret_to_regions(SecretId=owned['ARN'],AddReplicaRegions=[{'Region':'ap-southeast-1'}])


def test_forced_overwrite_does_not_reuse_promoted_versions_with_the_same_token(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_SECRETS_BINARY'))
    primary = client(endpoint, 'secretsmanager')
    replica = client(endpoint, 'secretsmanager', region='eu-west-1')
    source = primary.create_secret(Name='forked-history', SecretString='original', AddReplicaRegions=[{'Region': 'eu-west-1'}])
    arn = source['ARN']
    replica.stop_replication_to_replica(SecretId='forked-history')
    token = '1' * 32
    primary.put_secret_value(SecretId=arn, SecretString='primary branch', ClientRequestToken=token)
    replica.put_secret_value(SecretId='forked-history', SecretString='independent branch', ClientRequestToken=token)
    result = primary.replicate_secret_to_regions(SecretId=arn, AddReplicaRegions=[{'Region': 'eu-west-1'}], ForceOverwriteReplicaSecret=True)
    assert result['ReplicationStatus'][0]['Status'] == 'InSync'
    assert replica.get_secret_value(SecretId='forked-history')['SecretString'] == 'primary branch'
    assert replica.get_secret_value(SecretId='forked-history', VersionId=source['VersionId'])['SecretString'] == 'original'
