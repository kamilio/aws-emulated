"""Public KMS foreign-key lookup and operation-specific authorization.

https://docs.aws.amazon.com/kms/latest/developerguide/key-policy-modifying-external-accounts.html
"""
import pytest
from botocore.exceptions import ClientError
from test_kms_authorization import owners, permission, resource, denied
from test_discovered_logs import services
from test_discovered_credentials import api, ACCOUNT
from test_iam_authorization import policy, grant

FOREIGN='444455556666'


@pytest.fixture
def shared(owners):
    o=owners
    owner=api('kms',o['endpoint'],account=FOREIGN)
    key=owner.create_key()['KeyMetadata']['Arn']
    owner.put_key_policy(KeyId=key,PolicyName='default',Policy=policy(resource(f'arn:aws:iam::{FOREIGN}:root'),resource(o['user']['Arn'])),BypassPolicyLockoutSafetyCheck=True)
    permission(o,grant('kms:*',key))
    return dict(o,owner=owner,foreign=key)


def test_foreign_key_arn_and_ciphertext_inference(shared):
    s=shared;c=s['caller'];key=s['foreign']
    assert c.describe_key(KeyId=key)['KeyMetadata']['AWSAccountId']==FOREIGN
    blob=c.encrypt(KeyId=key,Plaintext=b'cross account',EncryptionContext={'tenant':ACCOUNT})['CiphertextBlob']
    for hint in [{},{'KeyId':key}]:
        assert c.decrypt(CiphertextBlob=blob,EncryptionContext={'tenant':ACCOUNT},**hint)['Plaintext']==b'cross account'
    assert s['owner'].decrypt(CiphertextBlob=blob,EncryptionContext={'tenant':ACCOUNT})['Plaintext']==b'cross account'


def test_alias_arns_resolve_in_owner_account_but_names_and_ids_are_local(shared):
    s=shared;key=s['foreign'];c=s['caller']
    alias=s['owner'].create_alias(AliasName='alias/shared',TargetKeyId=key)
    arn=f'arn:aws:kms:us-east-1:{FOREIGN}:alias/shared'
    assert c.encrypt(KeyId=arn,Plaintext=b'alias')['KeyId']==key
    assert c.describe_key(KeyId=arn)['KeyMetadata']['Arn']==key
    for identifier in ['alias/shared',key.rsplit('/',1)[1],key.replace('us-east-1','eu-west-1'),key.replace('arn:aws:','arn:aws-cn:')]:
        with pytest.raises(ClientError,match='NotFoundException'):c.describe_key(KeyId=identifier)
    with pytest.raises(ClientError,match='InvalidArnException'):c.create_grant(KeyId=arn,GranteePrincipal=s['user']['Arn'],Operations=['Encrypt'])
    with pytest.raises(ClientError,match='InvalidArnException'):c.get_key_rotation_status(KeyId=arn)


def test_foreign_access_requires_both_policies_and_live_denies(shared):
    s=shared;c=s['caller'];key=s['foreign']
    permission(s,grant('kms:DescribeKey'))
    denied(c.encrypt,KeyId=key,Plaintext=b'missing IAM')
    permission(s,grant('kms:*'))
    s['owner'].put_key_policy(KeyId=key,PolicyName='default',Policy=policy(resource(f'arn:aws:iam::{FOREIGN}:root')))
    denied(c.encrypt,KeyId=key,Plaintext=b'missing key policy')
    s['owner'].put_key_policy(KeyId=key,PolicyName='default',Policy=policy(resource(f'arn:aws:iam::{FOREIGN}:root'),resource(f'arn:aws:iam::{ACCOUNT}:root')))
    assert c.encrypt(KeyId=key,Plaintext=b'both')['KeyId']==key
    permission(s,grant('kms:*'),grant('kms:Encrypt',key,effect='Deny'))
    denied(c.encrypt,KeyId=key,Plaintext=b'explicit deny')


def test_bootstrap_root_still_needs_foreign_key_policy(shared):
    s=shared;key=s['foreign'];root=s['root']
    denied(root.encrypt,KeyId=key,Plaintext=b'foreign root')
    s['owner'].put_key_policy(KeyId=key,PolicyName='default',Policy=policy(resource(f'arn:aws:iam::{FOREIGN}:root'),resource(f'arn:aws:iam::{ACCOUNT}:root')))
    assert root.encrypt(KeyId=key,Plaintext=b'granted root')['KeyId']==key
    denied(root.disable_key,KeyId=key)
    denied(root.put_key_policy,KeyId=key,PolicyName='default',Policy=policy(resource('*')))


def test_foreign_management_permissions_have_no_effect(shared):
    s=shared;c=s['caller'];key=s['foreign']
    operations=[(c.disable_key,{}),(c.enable_key,{}),(c.schedule_key_deletion,{'PendingWindowInDays':7}),
                (c.enable_key_rotation,{}),(c.rotate_key_on_demand,{}),(c.list_key_rotations,{}),
                (c.get_key_policy,{'PolicyName':'default'}),(c.list_key_policies,{}),
                (c.put_key_policy,{'PolicyName':'default','Policy':policy(resource('*'))}),
                (c.update_key_description,{'Description':'foreign modification'}),
                (c.tag_resource,{'Tags':[{'TagKey':'x','TagValue':'y'}]}),(c.list_resource_tags,{})]
    for call,fields in operations:denied(call,KeyId=key,**fields)
    assert s['owner'].describe_key(KeyId=key)['KeyMetadata']['KeyState']=='Enabled'
    permission(s,grant('kms:*'))
    assert key not in [k['KeyArn'] for k in c.list_keys()['Keys']]
    assert all(alias['AliasArn'].split(':')[4]==ACCOUNT for alias in c.list_aliases()['Aliases'])


def test_foreign_data_keys_and_key_pairs(shared):
    s=shared;c=s['caller'];key=s['foreign'];context={'tenant':'shared'}
    generated=c.generate_data_key(KeyId=key,KeySpec='AES_256',EncryptionContext=context)
    assert c.decrypt(CiphertextBlob=generated['CiphertextBlob'],EncryptionContext=context)['Plaintext']==generated['Plaintext']
    hidden=c.generate_data_key_without_plaintext(KeyId=key,NumberOfBytes=17)
    assert 'Plaintext' not in hidden and len(c.decrypt(CiphertextBlob=hidden['CiphertextBlob'])['Plaintext'])==17
    for method in [c.generate_data_key_pair,c.generate_data_key_pair_without_plaintext]:
        result=method(KeyId=key,KeyPairSpec='ECC_NIST_P256',EncryptionContext=context)
        private=c.decrypt(CiphertextBlob=result['PrivateKeyCiphertextBlob'],EncryptionContext=context)['Plaintext']
        assert result['KeyId']==key and private
        if 'PrivateKeyPlaintext' in result:assert private==result['PrivateKeyPlaintext']


def test_reencrypt_enforces_source_and_destination_accounts(shared):
    s=shared;c=s['caller'];source=s['foreign'];target=s['key']
    blob=s['owner'].encrypt(KeyId=source,Plaintext=b'move',EncryptionContext={'stage':'old'})['CiphertextBlob']
    fields=dict(CiphertextBlob=blob,DestinationKeyId=target,SourceEncryptionContext={'stage':'old'},DestinationEncryptionContext={'stage':'new'})
    permission(s,grant('kms:ReEncryptFrom',source))
    denied(c.re_encrypt,**fields)
    permission(s,grant('kms:ReEncryptFrom',source),grant('kms:ReEncryptTo',target))
    result=c.re_encrypt(**fields)
    assert result['SourceKeyId']==source and result['KeyId']==target
    assert s['root'].decrypt(CiphertextBlob=result['CiphertextBlob'],EncryptionContext={'stage':'new'})['Plaintext']==b'move'
    permission(s,grant('kms:ReEncryptTo',source),grant('kms:ReEncryptFrom',target))
    result=c.re_encrypt(CiphertextBlob=result['CiphertextBlob'],DestinationKeyId=source,SourceEncryptionContext={'stage':'new'})
    assert s['owner'].decrypt(CiphertextBlob=result['CiphertextBlob'])['Plaintext']==b'move'
    permission(s,grant('kms:*'))
    with pytest.raises(ClientError,match='IncorrectKeyException'):c.decrypt(CiphertextBlob=blob,KeyId=target,EncryptionContext={'stage':'old'})


def shared_key(s,**options):
    key=s['owner'].create_key(**options)['KeyMetadata']['Arn']
    s['owner'].put_key_policy(KeyId=key,PolicyName='default',Policy=policy(resource(f'arn:aws:iam::{FOREIGN}:root'),resource(s['user']['Arn'])))
    permission(s,grant('kms:*'))
    return key


def test_foreign_signatures_macs_and_key_agreement(shared):
    s=shared;c=s['caller']
    signing=shared_key(s,KeySpec='ECC_NIST_P256',KeyUsage='SIGN_VERIFY')
    signature=c.sign(KeyId=signing,Message=b'signed',SigningAlgorithm='ECDSA_SHA_256')['Signature']
    assert c.verify(KeyId=signing,Message=b'signed',SigningAlgorithm='ECDSA_SHA_256',Signature=signature)['SignatureValid']
    assert c.get_public_key(KeyId=signing)['KeyId']==signing
    mac=shared_key(s,KeySpec='HMAC_256',KeyUsage='GENERATE_VERIFY_MAC')
    result=c.generate_mac(KeyId=mac,Message=b'mac',MacAlgorithm='HMAC_SHA_256')
    assert c.verify_mac(KeyId=mac,Message=b'mac',MacAlgorithm='HMAC_SHA_256',Mac=result['Mac'])['MacValid']
    first=shared_key(s,KeySpec='ECC_NIST_P256',KeyUsage='KEY_AGREEMENT')
    second=shared_key(s,KeySpec='ECC_NIST_P256',KeyUsage='KEY_AGREEMENT')
    a=c.derive_shared_secret(KeyId=first,KeyAgreementAlgorithm='ECDH',PublicKey=c.get_public_key(KeyId=second)['PublicKey'])['SharedSecret']
    b=c.derive_shared_secret(KeyId=second,KeyAgreementAlgorithm='ECDH',PublicKey=c.get_public_key(KeyId=first)['PublicKey'])['SharedSecret']
    assert a==b


def test_foreign_asymmetric_encryption(shared):
    s=shared;c=s['caller'];key=shared_key(s,KeySpec='RSA_2048',KeyUsage='ENCRYPT_DECRYPT')
    encrypted=c.encrypt(KeyId=key,Plaintext=b'rsa',EncryptionAlgorithm='RSAES_OAEP_SHA_256')['CiphertextBlob']
    assert c.decrypt(KeyId=key,CiphertextBlob=encrypted,EncryptionAlgorithm='RSAES_OAEP_SHA_256')['Plaintext']==b'rsa'


def test_grants_are_stored_under_key_owner_and_retirement_is_not_a_bearer_token(shared):
    s=shared;c=s['caller'];key=s['foreign']
    grant_args=dict(KeyId=key,GranteePrincipal=s['user']['Arn'],Operations=['Encrypt'],RetiringPrincipal=s['user']['Arn'])
    result=c.create_grant(**grant_args,Name='cross-account')
    assert c.create_grant(**grant_args,Name='cross-account')['GrantId']==result['GrantId']
    listed=c.list_grants(KeyId=key)['Grants']
    assert len(listed)==1 and listed[0]['IssuingAccount']==f'arn:aws:iam::{ACCOUNT}:root'
    assert s['owner'].list_grants(KeyId=key)['Grants']==listed
    # The caller's root does not inherit a user's explicit retirement grant.
    foreign_grant=s['owner'].create_grant(**grant_args)
    denied(s['root'].retire_grant,GrantToken=foreign_grant['GrantToken'])
    s['owner'].revoke_grant(KeyId=key,GrantId=foreign_grant['GrantId'])
    permission(s,grant('kms:RetireGrant',effect='Deny'))
    denied(c.retire_grant,GrantToken=result['GrantToken'])
    s['iam'].delete_user_policy(UserName='caller',PolicyName='access')
    c.retire_grant(GrantToken=result['GrantToken'])
    assert s['owner'].list_grants(KeyId=key)['Grants']==[]
    permission(s,grant('kms:*',key))
    result=c.create_grant(**grant_args)
    c.revoke_grant(KeyId=key,GrantId=result['GrantId'])
    assert s['owner'].list_grants(KeyId=key)['Grants']==[]


def test_foreign_resource_conditions_and_rotation_status(shared):
    s=shared;c=s['caller'];key=s['foreign']
    s['owner'].create_alias(AliasName='alias/shared',TargetKeyId=key)
    permission(s,grant('kms:*',key,{'StringEquals':{'aws:ResourceAccount':FOREIGN,'kms:CallerAccount':ACCOUNT},'ForAnyValue:StringEquals':{'kms:ResourceAliases':'alias/shared'}}))
    assert c.encrypt(KeyId=key,Plaintext=b'correct owner')['KeyId']==key
    assert c.get_key_rotation_status(KeyId=key)['KeyId']==key
    s['owner'].delete_alias(AliasName='alias/shared')
    denied(c.encrypt,KeyId=key,Plaintext=b'missing alias')


def test_foreign_ciphertext_and_grants_survive_restart(shared,emulator,services):
    s=shared;c=s['caller'];key=s['foreign']
    blob=c.encrypt(KeyId=key,Plaintext=b'persisted')['CiphertextBlob']
    result=c.create_grant(KeyId=key,GranteePrincipal=s['user']['Arn'],Operations=['Encrypt'])
    s['kp'].kill();s['kp'].wait(timeout=15)
    if s['independent']:services('kms')
    else:emulator(executable=__import__('os').environ['AWS_MOCK_KMS_IAM_BINARY'])
    assert c.decrypt(CiphertextBlob=blob)['Plaintext']==b'persisted'
    assert c.list_grants(KeyId=key)['Grants'][0]['GrantId']==result['GrantId']
    s['owner'].revoke_grant(KeyId=key,GrantId=result['GrantId'])


def test_grant_issued_by_caller_account_establishes_foreign_key_trust(shared):
    # AWS's policy-evaluation flowchart distinguishes a caller-issued grant from
    # a grant issued by the foreign owner: only the former establishes key trust.
    s=shared;c=s['caller'];key=s['foreign']
    args=dict(KeyId=key,GranteePrincipal=s['user']['Arn'],Operations=['Encrypt'],Constraints={'EncryptionContextEquals':{'tenant':ACCOUNT}})
    foreign=s['owner'].create_grant(**args)
    s['iam'].delete_user_policy(UserName='caller',PolicyName='access')
    denied(c.encrypt,KeyId=key,Plaintext=b'not trusted',EncryptionContext={'tenant':ACCOUNT})
    permission(s,grant('kms:CreateGrant',key))
    own=c.create_grant(**args)
    s['iam'].delete_user_policy(UserName='caller',PolicyName='access')
    assert c.encrypt(KeyId=key,Plaintext=b'trusted',EncryptionContext={'tenant':ACCOUNT})['KeyId']==key
    denied(c.encrypt,KeyId=key,Plaintext=b'wrong context')
    permission(s,grant('kms:Encrypt',effect='Deny'))
    denied(c.encrypt,KeyId=key,Plaintext=b'denied',EncryptionContext={'tenant':ACCOUNT})
    s['iam'].delete_user_policy(UserName='caller',PolicyName='access')
    s['root'].retire_grant(GrantToken=own['GrantToken'])
    denied(c.encrypt,KeyId=key,Plaintext=b'retired',EncryptionContext={'tenant':ACCOUNT})
    s['owner'].revoke_grant(KeyId=key,GrantId=foreign['GrantId'])


@pytest.mark.parametrize('region',['us-east-1','cn-north-1','us-gov-west-1'])
def test_partition_scoped_foreign_keys_and_managed_aliases(owners,region):
    owner=api('kms',owners['endpoint'],account=FOREIGN,region=region)
    caller=api('kms',owners['endpoint'],account=ACCOUNT,region=region)
    partition='aws-cn' if region.startswith('cn-') else 'aws-us-gov' if region.startswith('us-gov-') else 'aws'
    key=owner.create_key()['KeyMetadata']['Arn']
    owner.put_key_policy(KeyId=key,PolicyName='default',Policy=policy(resource(f'arn:{partition}:iam::{FOREIGN}:root'),resource(f'arn:{partition}:iam::{ACCOUNT}:root')))
    blob=caller.encrypt(KeyId=key,Plaintext=b'scoped')['CiphertextBlob']
    assert caller.decrypt(CiphertextBlob=blob)['Plaintext']==b'scoped'
    managed=f'arn:{partition}:kms:{region}:{FOREIGN}:alias/aws/sqs'
    with pytest.raises(ClientError,match='NotFoundException'):caller.describe_key(KeyId=managed)
    owner.describe_key(KeyId='alias/aws/sqs')
    denied(caller.encrypt,KeyId=managed,Plaintext=b'foreign managed key')


def test_foreign_multi_region_replica_uses_regional_policy(shared):
    s=shared;c=s['caller'];owner=s['owner']
    key=owner.create_key(MultiRegion=True)['KeyMetadata']['Arn']
    owner.put_key_policy(KeyId=key,PolicyName='default',Policy=policy(resource(f'arn:aws:iam::{FOREIGN}:root'),resource(s['user']['Arn'])))
    owner.replicate_key(KeyId=key,ReplicaRegion='eu-west-1')
    permission(s,grant('kms:*'))
    blob=c.encrypt(KeyId=key,Plaintext=b'multi-region')['CiphertextBlob']
    replica=api('kms',s['endpoint'],s['credentials'],region='eu-west-1')
    denied(replica.decrypt,CiphertextBlob=blob)
    remote_owner=api('kms',s['endpoint'],account=FOREIGN,region='eu-west-1')
    arn=key.replace('us-east-1','eu-west-1')
    remote_owner.put_key_policy(KeyId=arn,PolicyName='default',Policy=policy(resource(f'arn:aws:iam::{FOREIGN}:root'),resource(s['user']['Arn'])))
    assert replica.decrypt(CiphertextBlob=blob)['Plaintext']==b'multi-region'
