import os
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_kms_mac import client


def test_replicas_share_crypto_but_keep_regional_configuration_and_restart(emulator):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    primary = client(endpoint)
    replica = client(endpoint, region='eu-west-1')
    key = primary.create_key(MultiRegion=True, Description='primary', Tags=[{'TagKey':'owner','TagValue':'primary'}])['KeyMetadata']
    identifier = key['KeyId']
    assert identifier.startswith('mrk-') and len(identifier) == 36
    assert key['MultiRegionConfiguration'] == {'MultiRegionKeyType':'PRIMARY','PrimaryKey':{'Arn':key['Arn'],'Region':'us-east-1'},'ReplicaKeys':[]}
    context = {'tenant':'local'}
    before = primary.encrypt(KeyId=identifier, Plaintext=b'before replication', EncryptionContext=context)['CiphertextBlob']
    result = primary.replicate_key(KeyId=key['Arn'], ReplicaRegion='eu-west-1', Description='replica', Tags=[{'TagKey':'owner','TagValue':'replica'}])
    regional = result['ReplicaKeyMetadata']
    assert regional['KeyId'] == identifier and regional['Arn'] != key['Arn']
    assert result['ReplicaTags'] == [{'TagKey':'owner','TagValue':'replica'}]
    assert regional['MultiRegionConfiguration']['MultiRegionKeyType'] == 'REPLICA'
    for api, metadata in [(primary,key),(replica,regional)]:
        assert api.decrypt(CiphertextBlob=before, EncryptionContext=context)['Plaintext'] == b'before replication'
        api.create_alias(AliasName='alias/multi',TargetKeyId=identifier)
        assert api.list_aliases(KeyId=identifier)['Aliases'][0]['TargetKeyId'] == identifier
        assert any(row == {'KeyId':identifier,'KeyArn':metadata['Arn']} for row in api.list_keys()['Keys'])
    after = replica.encrypt(KeyId='alias/multi',Plaintext=b'from replica')['CiphertextBlob']
    assert primary.decrypt(CiphertextBlob=after)['Plaintext'] == b'from replica'
    replica.disable_key(KeyId=identifier)
    with pytest.raises(ClientError,match='DisabledException'):replica.decrypt(CiphertextBlob=after)
    assert primary.decrypt(CiphertextBlob=after)['Plaintext'] == b'from replica'
    replica.enable_key(KeyId=identifier)
    for other in [client(endpoint,region='ap-southeast-1'),client(endpoint,account='111111111111')]:
        with pytest.raises(ClientError,match='AccessDeniedException' if other.meta.region_name=='us-east-1' else 'NotFoundException'):other.decrypt(CiphertextBlob=after)
    with pytest.raises(ClientError,match='NotFoundException'):replica.describe_key(KeyId=key['Arn'])
    for api in [primary,replica]:
        metadata=api.describe_key(KeyId=identifier)['KeyMetadata']
        assert metadata['MultiRegionConfiguration']['ReplicaKeys']==[{'Arn':regional['Arn'],'Region':'eu-west-1'}]
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert primary.decrypt(CiphertextBlob=after)['Plaintext']==b'from replica'
    assert replica.decrypt(CiphertextBlob=before,EncryptionContext=context)['Plaintext']==b'before replication'
    assert primary.list_resource_tags(KeyId=identifier)['Tags']==[{'TagKey':'owner','TagValue':'primary'}]
    assert replica.list_resource_tags(KeyId=identifier)['Tags']==[{'TagKey':'owner','TagValue':'replica'}]


def test_multi_region_rotation_preserves_every_region_and_rolls_back_as_a_group(emulator):
    binary=os.environ.get('AWS_MOCK_KMS_BINARY')
    process,endpoint,database=emulator(executable=binary)
    api=client(endpoint);west=client(endpoint,region='eu-west-1')
    key=api.create_key(MultiRegion=True)['KeyMetadata']['KeyId']
    api.replicate_key(KeyId=key,ReplicaRegion='eu-west-1')
    api.enable_key_rotation(KeyId=key,RotationPeriodInDays=90)
    assert west.get_key_rotation_status(KeyId=key)['RotationPeriodInDays']==90
    assert west.get_key_rotation_status(KeyId=key)['KeyRotationEnabled']
    ciphertexts=[api.encrypt(KeyId=key,Plaintext=b'original')['CiphertextBlob']]
    for operation in [west.rotate_key_on_demand,west.enable_key_rotation,west.disable_key_rotation]:
        with pytest.raises(ClientError,match='UnsupportedOperationException'):operation(KeyId=key)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_replica_rotation BEFORE UPDATE OF material ON kms_keys WHEN OLD.region='eu-west-1' BEGIN SELECT RAISE(ABORT,'injected'); END")
    with pytest.raises(ClientError):api.rotate_key_on_demand(KeyId=key)
    assert api.list_key_rotations(KeyId=key)['Rotations']==[]
    assert west.list_key_rotations(KeyId=key)['Rotations']==[]
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_replica_rotation')
    api.rotate_key_on_demand(KeyId=key)
    ciphertexts.append(west.encrypt(KeyId=key,Plaintext=b'rotated')['CiphertextBlob'])
    with sqlite3.connect(database) as db:
        db.execute("UPDATE kms_keys SET rotation=json_set(rotation,'$.NextRotationDate',0) WHERE region='us-east-1' AND json_extract(metadata,'$.KeyId')=?",(key,))
    # Access through a replica must also observe a due primary rotation.
    ciphertexts.append(west.encrypt(KeyId=key,Plaintext=b'automatic')['CiphertextBlob'])
    for operation in [api.list_key_rotations,west.list_key_rotations]:
        assert [row['RotationType'] for row in operation(KeyId=key)['Rotations']]==['ON_DEMAND','AUTOMATIC']
    third=client(endpoint,region='ap-southeast-1')
    api.replicate_key(KeyId=key,ReplicaRegion='ap-southeast-1')
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    for member in [api,west,third]:
        assert [member.decrypt(CiphertextBlob=blob)['Plaintext'] for blob in ciphertexts]==[b'original',b'rotated',b'automatic']


@pytest.mark.parametrize(('spec','usage'),[('RSA_2048','ENCRYPT_DECRYPT'),('ECC_NIST_P256','SIGN_VERIFY'),('HMAC_256','GENERATE_VERIFY_MAC')])
def test_multi_region_asymmetric_and_hmac_material(spec,usage,emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    primary=client(endpoint);replica=client(endpoint,region='eu-west-1')
    key=primary.create_key(MultiRegion=True,KeySpec=spec,KeyUsage=usage)['KeyMetadata']['KeyId']
    primary.replicate_key(KeyId=key,ReplicaRegion='eu-west-1')
    if usage=='ENCRYPT_DECRYPT':
        blob=primary.encrypt(KeyId=key,Plaintext=b'rsa',EncryptionAlgorithm='RSAES_OAEP_SHA_256')['CiphertextBlob']
        assert replica.decrypt(KeyId=key,CiphertextBlob=blob,EncryptionAlgorithm='RSAES_OAEP_SHA_256')['Plaintext']==b'rsa'
    elif usage=='SIGN_VERIFY':
        signature=primary.sign(KeyId=key,Message=b'signed',SigningAlgorithm='ECDSA_SHA_256')['Signature']
        assert replica.verify(KeyId=key,Message=b'signed',Signature=signature,SigningAlgorithm='ECDSA_SHA_256')['SignatureValid']
        assert primary.get_public_key(KeyId=key)['PublicKey']==replica.get_public_key(KeyId=key)['PublicKey']
    else:
        mac=primary.generate_mac(KeyId=key,Message=b'mac',MacAlgorithm='HMAC_SHA_256')['Mac']
        assert replica.verify_mac(KeyId=key,Message=b'mac',Mac=mac,MacAlgorithm='HMAC_SHA_256')['MacValid']


def test_replication_validation_is_atomic_and_scoped(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api=client(endpoint);key=api.create_key(MultiRegion=True)['KeyMetadata']['KeyId']
    ordinary=api.create_key()['KeyMetadata']['KeyId']
    for identifier,region,error in [(ordinary,'eu-west-1','UnsupportedOperationException'),(key,'cn-north-1','UnsupportedOperationException'),(key,'us-east-1','AlreadyExistsException'),(key,'not-a-region','ValidationException')]:
        with pytest.raises(ClientError,match=error):api.replicate_key(KeyId=identifier,ReplicaRegion=region)
    api.disable_key(KeyId=key)
    with pytest.raises(ClientError,match='DisabledException'):api.replicate_key(KeyId=key,ReplicaRegion='eu-west-1')
    api.enable_key(KeyId=key)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_replica BEFORE INSERT ON kms_keys WHEN NEW.region='eu-west-1' BEGIN SELECT RAISE(ABORT,'injected'); END")
    with pytest.raises(ClientError):api.replicate_key(KeyId=key,ReplicaRegion='eu-west-1')
    assert api.describe_key(KeyId=key)['KeyMetadata']['MultiRegionConfiguration']['ReplicaKeys']==[]
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_replica')
    api.replicate_key(KeyId=key,ReplicaRegion='eu-west-1')
    with pytest.raises(ClientError,match='AlreadyExistsException'):api.replicate_key(KeyId=key,ReplicaRegion='eu-west-1')
    with pytest.raises(ClientError,match='UnsupportedOperationException'):client(endpoint,region='eu-west-1').replicate_key(KeyId=key,ReplicaRegion='ap-southeast-1')


def test_primary_deletion_waits_for_last_replica_and_cancellation_preserves_data(emulator):
    binary=os.environ.get('AWS_MOCK_KMS_BINARY')
    process,endpoint,database=emulator(executable=binary)
    primary=client(endpoint);replica=client(endpoint,region='eu-west-1')
    key=primary.create_key(MultiRegion=True)['KeyMetadata']['KeyId']
    primary.replicate_key(KeyId=key,ReplicaRegion='eu-west-1')
    replica.create_alias(AliasName='alias/regional',TargetKeyId=key)
    primary_grant=primary.create_grant(KeyId=key,GranteePrincipal='arn:aws:iam::000000000000:root',Operations=['Decrypt'])
    replica.create_grant(KeyId=key,GranteePrincipal='arn:aws:iam::000000000000:root',Operations=['Decrypt'])
    blob=primary.encrypt(KeyId=key,Plaintext=b'preserve until deletion')['CiphertextBlob']
    pending=primary.schedule_key_deletion(KeyId=key,PendingWindowInDays=7)
    assert pending['KeyState']=='PendingReplicaDeletion' and 'DeletionDate' not in pending
    metadata=primary.describe_key(KeyId=key)['KeyMetadata']
    assert metadata['PendingDeletionWindowInDays']==7 and 'DeletionDate' not in metadata
    assert replica.decrypt(CiphertextBlob=blob)['Plaintext']==b'preserve until deletion'
    with pytest.raises(ClientError,match='KMSInvalidStateException'):primary.encrypt(KeyId=key,Plaintext=b'blocked')
    primary.cancel_key_deletion(KeyId=key)
    metadata=primary.describe_key(KeyId=key)['KeyMetadata']
    assert metadata['KeyState']=='Disabled' and 'PendingDeletionWindowInDays' not in metadata
    primary.enable_key(KeyId=key)
    assert primary.decrypt(CiphertextBlob=blob)['Plaintext']==b'preserve until deletion'
    primary.schedule_key_deletion(KeyId=key,PendingWindowInDays=7)
    replica.schedule_key_deletion(KeyId=key,PendingWindowInDays=7)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE kms_keys SET metadata=json_set(metadata,'$.DeletionDate',0) WHERE region='eu-west-1' AND json_extract(metadata,'$.KeyId')=?",(key,))
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    metadata=primary.describe_key(KeyId=key)['KeyMetadata']
    assert metadata['KeyState']=='PendingDeletion' and 'PendingDeletionWindowInDays' not in metadata
    from datetime import datetime,timezone
    remaining=(metadata['DeletionDate']-datetime.now(timezone.utc)).total_seconds()
    assert 6.99*86400<remaining<=7*86400
    assert metadata['MultiRegionConfiguration']['ReplicaKeys']==[]
    with pytest.raises(ClientError,match='NotFoundException'):replica.describe_key(KeyId=key)
    assert not any(row['AliasName']=='alias/regional' for row in replica.list_aliases()['Aliases'])
    primary.cancel_key_deletion(KeyId=key);primary.enable_key(KeyId=key)
    assert primary.decrypt(CiphertextBlob=blob)['Plaintext']==b'preserve until deletion'
    assert primary.list_grants(KeyId=key)['Grants'][0]['GrantId']==primary_grant['GrantId']
    with sqlite3.connect(database) as db:assert db.execute('SELECT COUNT(*) FROM kms_grants').fetchone()==(1,)


def test_imported_replicas_require_matching_independently_imported_material(emulator):
    from test_kms_import import import_material,parameters,wrapped
    binary=os.environ.get('AWS_MOCK_KMS_BINARY')
    process,endpoint,_=emulator(executable=binary)
    primary=client(endpoint);replica=client(endpoint,region='eu-west-1')
    key=primary.create_key(MultiRegion=True,Origin='EXTERNAL')['KeyMetadata']['KeyId']
    with pytest.raises(ClientError,match='KMSInvalidStateException'):primary.replicate_key(KeyId=key,ReplicaRegion='eu-west-1')
    material=os.urandom(32);import_material(primary,key,material)
    blob=primary.encrypt(KeyId=key,Plaintext=b'imported shared data')['CiphertextBlob']
    metadata=primary.replicate_key(KeyId=key,ReplicaRegion='eu-west-1')['ReplicaKeyMetadata']
    assert metadata['KeyState']=='PendingImport' and not metadata['Enabled']
    assert all(field not in metadata for field in ['ValidTo','ExpirationModel','CurrentKeyMaterialId'])
    with pytest.raises(ClientError,match='KMSInvalidStateException'):replica.decrypt(CiphertextBlob=blob)
    token=parameters(replica,key)
    with pytest.raises(ClientError,match='IncorrectKeyMaterialException'):import_material(replica,key,os.urandom(32),token)
    with pytest.raises(ClientError,match='InvalidImportTokenException'):primary.import_key_material(KeyId=key,ImportToken=token['ImportToken'],EncryptedKeyMaterial=wrapped(token,material),ExpirationModel='KEY_MATERIAL_DOES_NOT_EXPIRE')
    import_material(replica,key,material,token)
    assert replica.decrypt(CiphertextBlob=blob)['Plaintext']==b'imported shared data'
    primary.delete_imported_key_material(KeyId=key)
    assert replica.decrypt(CiphertextBlob=blob)['Plaintext']==b'imported shared data'
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert primary.describe_key(KeyId=key)['KeyMetadata']['KeyState']=='PendingImport'
    assert replica.decrypt(CiphertextBlob=blob)['Plaintext']==b'imported shared data'
    import_material(primary,key,material)
    assert primary.decrypt(CiphertextBlob=blob)['Plaintext']==b'imported shared data'


def test_multi_region_data_keys_context_and_reencrypt(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    primary=client(endpoint);replica=client(endpoint,region='eu-west-1')
    key=primary.create_key(MultiRegion=True)['KeyMetadata']['KeyId']
    primary.replicate_key(KeyId=key,ReplicaRegion='eu-west-1')
    for result,plain,cipher in [(primary.generate_data_key(KeyId=key,KeySpec='AES_256',EncryptionContext={'a':'b'}),'Plaintext','CiphertextBlob'),(primary.generate_data_key_pair(KeyId=key,KeyPairSpec='ECC_NIST_P256',EncryptionContext={'a':'b'}),'PrivateKeyPlaintext','PrivateKeyCiphertextBlob')]:
        assert replica.decrypt(CiphertextBlob=result[cipher],KeyId=key,EncryptionContext={'a':'b'})['Plaintext']==result[plain]
        with pytest.raises(ClientError,match='InvalidCiphertextException'):replica.decrypt(CiphertextBlob=result[cipher],EncryptionContext={'a':'wrong'})
    target=replica.create_key()['KeyMetadata']['KeyId']
    encrypted=primary.encrypt(KeyId=key,Plaintext=b'cross-region reencrypt')['CiphertextBlob']
    moved=replica.re_encrypt(CiphertextBlob=encrypted,SourceKeyId=key,DestinationKeyId=target,DestinationEncryptionContext={'target':'local'})
    assert moved['SourceKeyId'].startswith('arn:aws:kms:eu-west-1:')
    assert replica.decrypt(CiphertextBlob=moved['CiphertextBlob'],EncryptionContext={'target':'local'})['Plaintext']==b'cross-region reencrypt'


def test_multi_region_keys_survive_omitting_module_and_keep_scoped_grants(emulator):
    reduced=os.environ.get('AWS_MOCK_NO_KMS_BINARY')
    if not reduced:pytest.skip('set AWS_MOCK_NO_KMS_BINARY to an S3-only executable')
    binary=os.environ.get('AWS_MOCK_KMS_BINARY')
    process,endpoint,_=emulator(executable=binary)
    primary=client(endpoint);replica=client(endpoint,region='eu-west-1')
    key=primary.create_key(MultiRegion=True)['KeyMetadata']['KeyId']
    primary.replicate_key(KeyId=key,ReplicaRegion='eu-west-1')
    grants=[]
    for api in [primary,replica]:
        grants.append(api.create_grant(KeyId=key,Name='regional',GranteePrincipal='arn:aws:iam::000000000000:root',Operations=['Decrypt']))
    assert grants[0]['GrantId']!=grants[1]['GrantId']
    blob=primary.encrypt(KeyId=key,Plaintext=b'module independence')['CiphertextBlob']
    primary.rotate_key_on_demand(KeyId=key)
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=reduced)
    import boto3
    s3=boto3.client('s3',endpoint_url=endpoint,aws_access_key_id='test',aws_secret_access_key='test',region_name='us-east-1')
    s3.create_bucket(Bucket='regional-module-preservation')
    s3.put_object(Bucket='regional-module-preservation',Key='object',Body=b'independent S3')
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    for api,grant in zip([primary,replica],grants):
        assert api.list_grants(KeyId=key)['Grants'][0]['GrantId']==grant['GrantId']
        assert api.decrypt(CiphertextBlob=blob)['Plaintext']==b'module independence'
    assert s3.get_object(Bucket='regional-module-preservation',Key='object')['Body'].read()==b'independent S3'
