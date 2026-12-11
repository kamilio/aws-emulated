"""KMS key-policy delegation and live grants with colocated or independent IAM."""
import json
import os

import pytest
from botocore.exceptions import ClientError
from test_discovered_credentials import api, ACCOUNT
from test_discovered_logs import services
from test_iam_authorization import policy, grant


@pytest.fixture(params=[False, True], ids=['combined', 'independent'])
def owners(request, emulator, services, tmp_path):
    if request.param:
        ip, ie, _ = services('iam')
        _, ste, _ = services('sts')
        kp, ke, _ = services('kms')
    else:
        binary = os.environ.get('AWS_MOCK_KMS_IAM_BINARY')
        if not binary:
            pytest.skip('Set AWS_MOCK_KMS_IAM_BINARY to cli,kms,iam,sts')
        kp, ke, _ = emulator(executable=binary)
        ip = kp
        ie = ste = ke
    iam = api('iam', ie)
    user = iam.create_user(UserName='caller', Tags=[{'Key': 'Team', 'Value': 'app'}])['User']
    credentials = iam.create_access_key(UserName='caller')['AccessKey']
    root = api('kms', ke)
    key = root.create_key(Tags=[{'TagKey': 'Team', 'TagValue': 'app'}])['KeyMetadata']['Arn']
    return dict(root=root, caller=api('kms', ke, credentials), iam=iam, user=user, key=key,
                credentials=credentials, ip=ip, kp=kp, independent=request.param, sts=api('sts', ste), endpoint=ke)


def permission(o, *statements):
    o['iam'].put_user_policy(UserName='caller', PolicyName='access', PolicyDocument=policy(*statements))


def denied(call, **fields):
    with pytest.raises(ClientError) as caught:
        call(**fields)
    assert caught.value.response['Error']['Code'] == 'AccessDeniedException', caught.value.response
    assert caught.value.response['ResponseMetadata']['HTTPStatusCode'] == 400


def key_policy(o, *statements):
    o['root'].put_key_policy(KeyId=o['key'], PolicyName='default', Policy=policy(*statements), BypassPolicyLockoutSafetyCheck=True)


def resource(principal, action='kms:*', **fields):
    return dict(Effect='Allow', Principal={'AWS': principal}, Action=action, Resource='*', **fields)


def test_default_deny_and_scoped_identity_permissions(owners):
    o = owners; caller = o['caller']; key = o['key']
    blob = o['root'].encrypt(KeyId=key, Plaintext=b'secret')['CiphertextBlob']
    for call, fields in [(caller.encrypt, dict(KeyId=key, Plaintext=b'x')),
                         (caller.decrypt, dict(CiphertextBlob=blob)),
                         (caller.describe_key, dict(KeyId=key)), (caller.list_keys, {}),
                         (caller.create_key, {}), (caller.generate_random, {})]:
        denied(call, **fields)
    permission(o, grant(['kms:Encrypt', 'kms:Decrypt'], key))
    assert caller.decrypt(CiphertextBlob=blob)['Plaintext'] == b'secret'
    assert caller.encrypt(KeyId=key, Plaintext=b'x')['KeyId'] == key
    denied(caller.describe_key, KeyId=key)
    other = o['root'].create_key()['KeyMetadata']['Arn']
    denied(caller.encrypt, KeyId=other, Plaintext=b'x')
    permission(o, grant('kms:*'), grant('kms:Decrypt', key, effect='Deny'))
    denied(caller.decrypt, CiphertextBlob=blob)
    assert caller.describe_key(KeyId=key)['KeyMetadata']['Arn'] == key


def test_identity_allow_requires_key_policy_delegation(owners):
    o = owners; key = o['key']; caller = o['caller']
    permission(o, grant('kms:*'))
    key_policy(o, resource(f'arn:aws:iam::{ACCOUNT}:user/someone-else'))
    denied(caller.encrypt, KeyId=key, Plaintext=b'x')
    key_policy(o, resource(f'arn:aws:iam::{ACCOUNT}:root', 'kms:DescribeKey'))
    assert caller.describe_key(KeyId=key)['KeyMetadata']['Arn'] == key
    denied(caller.encrypt, KeyId=key, Plaintext=b'x')
    key_policy(o, resource(o['user']['Arn'], 'kms:Encrypt'))
    o['iam'].delete_user_policy(UserName='caller', PolicyName='access')
    assert caller.encrypt(KeyId=key, Plaintext=b'x')['KeyId'] == key
    permission(o, grant('kms:Encrypt', effect='Deny'))
    denied(caller.encrypt, KeyId=key, Plaintext=b'x')


def test_encryption_context_tags_and_request_conditions(owners):
    o = owners; key = o['key']; caller = o['caller']
    conditions = {'StringEquals': {'kms:EncryptionContext:Team': '${aws:PrincipalTag/Team}',
                                  'aws:ResourceTag/Team': 'app', 'kms:CallerAccount': ACCOUNT},
                  'ForAllValues:StringEquals': {'kms:EncryptionContextKeys': ['Team']}}
    permission(o, grant('kms:Encrypt', key, conditions))
    denied(caller.encrypt, KeyId=key, Plaintext=b'x')
    denied(caller.encrypt, KeyId=key, Plaintext=b'x', EncryptionContext={'Team': 'other'})
    denied(caller.encrypt, KeyId=key, Plaintext=b'x', EncryptionContext={'Team': 'app', 'Extra': 'x'})
    assert caller.encrypt(KeyId=key, Plaintext=b'x', EncryptionContext={'Team': 'app'})['KeyId'] == key
    permission(o, grant('kms:Encrypt', key, {'StringEquals': {'kms:ViaService': 'secretsmanager.us-east-1.amazonaws.com'}}))
    denied(caller.encrypt, KeyId=key, Plaintext=b'x', EncryptionContext={'kms:ViaService': 'secretsmanager.us-east-1.amazonaws.com'})


def test_reencrypt_requires_both_keys_and_distinct_contexts(owners):
    o = owners; caller = o['caller']; source = o['key']
    target = o['root'].create_key()['KeyMetadata']['Arn']
    blob = o['root'].encrypt(KeyId=source, Plaintext=b'original', EncryptionContext={'phase': 'source'})['CiphertextBlob']
    fields = dict(CiphertextBlob=blob, DestinationKeyId=target, SourceEncryptionContext={'phase': 'source'}, DestinationEncryptionContext={'phase': 'target'})
    permission(o, grant('kms:ReEncryptFrom', source, {'StringEquals': {'kms:EncryptionContext:phase': 'source'}}))
    denied(caller.re_encrypt, **fields)
    permission(o, grant('kms:ReEncryptFrom', source, {'StringEquals': {'kms:EncryptionContext:phase': 'source'}}),
               grant('kms:ReEncryptTo', target, {'StringEquals': {'kms:EncryptionContext:phase': 'target'}}))
    result = caller.re_encrypt(**fields)
    assert o['root'].decrypt(CiphertextBlob=result['CiphertextBlob'], EncryptionContext={'phase': 'target'})['Plaintext'] == b'original'
    denied(caller.re_encrypt, **dict(fields, DestinationEncryptionContext={'phase': 'wrong'}))


@pytest.mark.parametrize('constraint', ['EncryptionContextEquals', 'EncryptionContextSubset'])
def test_grants_context_revocation_and_explicit_denies(owners, constraint):
    o = owners; caller = o['caller']; key = o['key']
    g = o['root'].create_grant(KeyId=key, GranteePrincipal=o['user']['Arn'], Operations=['Encrypt', 'DescribeKey'], Constraints={constraint: {'Team': 'app'}})
    assert caller.describe_key(KeyId=key)['KeyMetadata']['Arn'] == key
    denied(caller.encrypt, KeyId=key, Plaintext=b'x')
    assert caller.encrypt(KeyId=key, Plaintext=b'x', EncryptionContext={'Team': 'app'}, GrantTokens=[g['GrantToken']])['KeyId'] == key
    if constraint == 'EncryptionContextEquals':
        denied(caller.encrypt, KeyId=key, Plaintext=b'x', EncryptionContext={'Team': 'app', 'extra': 'yes'})
    else:
        assert caller.encrypt(KeyId=key, Plaintext=b'x', EncryptionContext={'Team': 'app', 'extra': 'yes'})['KeyId'] == key
    permission(o, grant('kms:Encrypt', effect='Deny'))
    denied(caller.encrypt, KeyId=key, Plaintext=b'x', EncryptionContext={'Team': 'app'})
    o['iam'].delete_user_policy(UserName='caller', PolicyName='access')
    o['root'].revoke_grant(KeyId=key, GrantId=g['GrantId'])
    denied(caller.encrypt, KeyId=key, Plaintext=b'x', EncryptionContext={'Team': 'app'})


def test_grant_delegation_cannot_expand_operations_or_constraints(owners):
    o = owners; caller = o['caller']; key = o['key']
    o['root'].create_grant(KeyId=key, GranteePrincipal=o['user']['Arn'], Operations=['CreateGrant', 'Encrypt'], Constraints={'EncryptionContextSubset': {'Team': 'app'}})
    fields = dict(KeyId=key, GranteePrincipal=f'arn:aws:iam::{ACCOUNT}:user/recipient', Operations=['Encrypt'])
    denied(caller.create_grant, **fields)
    denied(caller.create_grant, **dict(fields, Operations=['Decrypt'], Constraints={'EncryptionContextSubset': {'Team': 'app'}}))
    denied(caller.create_grant, **dict(fields, Constraints={'EncryptionContextSubset': {'Team': 'other'}}))
    assert caller.create_grant(**fields, Constraints={'EncryptionContextEquals': {'Team': 'app', 'Extra': 'x'}})['GrantId']


def test_retiring_principal_token_is_not_a_bearer_credential(owners):
    o = owners; key = o['key']; caller = o['caller']
    fields = dict(KeyId=key, GranteePrincipal=f'arn:aws:iam::{ACCOUNT}:user/recipient', Operations=['Encrypt'])
    g = o['root'].create_grant(**fields)
    denied(caller.retire_grant, GrantToken=g['GrantToken'])
    g = o['root'].create_grant(**fields, RetiringPrincipal=o['user']['Arn'])
    caller.retire_grant(GrantToken=g['GrantToken'])
    assert g['GrantId'] not in [x['GrantId'] for x in o['root'].list_grants(KeyId=key)['Grants']]
    g = o['root'].create_grant(**fields, RetiringPrincipal=o['user']['Arn'])
    permission(o, grant('kms:RetireGrant', effect='Deny'))
    denied(caller.retire_grant, GrantToken=g['GrantToken'])


def test_alias_requires_alias_and_key_permissions(owners):
    o = owners; caller = o['caller']; key = o['key']; alias = 'alias/application'
    alias_arn = f'arn:aws:kms:us-east-1:{ACCOUNT}:{alias}'
    permission(o, grant('kms:CreateAlias', key))
    denied(caller.create_alias, AliasName=alias, TargetKeyId=key)
    permission(o, grant('kms:CreateAlias', [key, alias_arn]))
    caller.create_alias(AliasName=alias, TargetKeyId=key)
    permission(o, grant('kms:Encrypt', key, {'StringEquals': {'kms:RequestAlias': alias}}))
    assert caller.encrypt(KeyId=alias, Plaintext=b'x')['KeyId'] == key
    denied(caller.encrypt, KeyId=key, Plaintext=b'x')
    permission(o, grant('kms:DeleteAlias', alias_arn))
    denied(caller.delete_alias, AliasName=alias)
    permission(o, grant('kms:DeleteAlias', [key, alias_arn]))
    caller.delete_alias(AliasName=alias)


def test_put_policy_lockout_check_and_bypass(owners):
    o = owners; caller = o['caller']; key = o['key']
    permission(o, grant('kms:*'))
    replacement = policy(resource(o['user']['Arn'], 'kms:Encrypt'))
    with pytest.raises(ClientError) as caught:
        caller.put_key_policy(KeyId=key, PolicyName='default', Policy=replacement)
    assert caught.value.response['Error']['Code'] == 'MalformedPolicyDocumentException'
    caller.put_key_policy(KeyId=key, PolicyName='default', Policy=replacement, BypassPolicyLockoutSafetyCheck=True)
    denied(caller.put_key_policy, KeyId=key, PolicyName='default', Policy=replacement, BypassPolicyLockoutSafetyCheck=True)


def test_live_policy_owner_and_credential_revocation(owners):
    o = owners; caller = o['caller']; key = o['key']
    permission(o, grant('kms:Encrypt', key))
    assert caller.encrypt(KeyId=key, Plaintext=b'x')['KeyId'] == key
    permission(o, grant('kms:Encrypt', key, effect='Deny'))
    denied(caller.encrypt, KeyId=key, Plaintext=b'x')
    o['iam'].update_access_key(UserName='caller', AccessKeyId=o['credentials']['AccessKeyId'], Status='Inactive')
    with pytest.raises(ClientError) as caught:
        caller.encrypt(KeyId=key, Plaintext=b'x')
    assert caught.value.response['Error']['Code'] == 'InvalidClientTokenId'


def test_create_tags_policy_safety_and_global_permissions(owners):
    o = owners; caller = o['caller']
    permission(o, grant('kms:CreateKey'), grant('kms:PutKeyPolicy'))
    denied(caller.create_key, Tags=[{'TagKey': 'Team', 'TagValue': 'app'}])
    permission(o, grant(['kms:CreateKey', 'kms:PutKeyPolicy']), grant('kms:TagResource', condition={'StringEquals': {'aws:RequestTag/Team': 'app'}}))
    denied(caller.create_key, Tags=[{'TagKey': 'Team', 'TagValue': 'other'}])
    created = caller.create_key(Tags=[{'TagKey': 'Team', 'TagValue': 'app'}])['KeyMetadata']['Arn']
    assert o['root'].list_resource_tags(KeyId=created)['Tags'] == [{'TagKey': 'Team', 'TagValue': 'app'}]
    replacement = policy(resource(o['user']['Arn'], 'kms:Encrypt'))
    with pytest.raises(ClientError) as caught:
        caller.create_key(Policy=replacement)
    assert caught.value.response['Error']['Code'] == 'MalformedPolicyDocumentException'
    caller.create_key(Policy=replacement, BypassPolicyLockoutSafetyCheck=True)
    denied(caller.list_aliases)
    denied(caller.list_retirable_grants, RetiringPrincipal=o['user']['Arn'])
    permission(o, grant(['kms:ListKeys', 'kms:ListAliases', 'kms:ListRetirableGrants', 'kms:GenerateRandom']))
    assert caller.list_keys()['Keys']
    caller.list_aliases()
    assert caller.list_retirable_grants(RetiringPrincipal=o['user']['Arn'])['Grants'] == []
    assert len(caller.generate_random(NumberOfBytes=17)['Plaintext']) == 17


def test_grant_policy_conditions_and_key_policy_deny(owners):
    o = owners; caller = o['caller']; key = o['key']
    target = f'arn:aws:iam::{ACCOUNT}:user/recipient'
    fields = dict(KeyId=key, GranteePrincipal=target, Operations=['Encrypt'])
    conditions = {'StringEquals': {'kms:GranteePrincipal': target}, 'ForAllValues:StringEquals': {'kms:GrantOperations': ['Encrypt']}}
    permission(o, grant('kms:CreateGrant', key, conditions))
    denied(caller.create_grant, **dict(fields, Operations=['Encrypt', 'Decrypt']))
    denied(caller.create_grant, **dict(fields, GranteePrincipal=o['user']['Arn']))
    assert caller.create_grant(**fields)['GrantId']
    g = o['root'].create_grant(KeyId=key, GranteePrincipal=o['user']['Arn'], Operations=['Encrypt'])
    key_policy(o, dict(resource(o['user']['Arn'], 'kms:Encrypt'), Effect='Deny'))
    denied(caller.encrypt, KeyId=key, Plaintext=b'x', GrantTokens=[g['GrantToken']])


def test_update_alias_requires_both_target_keys(owners):
    o = owners; caller = o['caller']; key = o['key']; alias = 'alias/movable'
    target = o['root'].create_key()['KeyMetadata']['Arn']
    o['root'].create_alias(AliasName=alias, TargetKeyId=key)
    arn = f'arn:aws:kms:us-east-1:{ACCOUNT}:{alias}'
    permission(o, grant('kms:UpdateAlias', [arn, target]))
    denied(caller.update_alias, AliasName=alias, TargetKeyId=target)
    assert o['root'].describe_key(KeyId=alias)['KeyMetadata']['Arn'] == key
    permission(o, grant('kms:UpdateAlias', [arn, key, target]))
    caller.update_alias(AliasName=alias, TargetKeyId=target)
    assert o['root'].describe_key(KeyId=alias)['KeyMetadata']['Arn'] == target


def test_iam_boundary_and_direct_user_resource_policy(owners):
    o = owners; caller = o['caller']; key = o['key']; iam = o['iam']
    boundary = iam.create_policy(PolicyName='boundary', PolicyDocument=policy(grant('kms:DescribeKey')))['Policy']['Arn']
    iam.put_user_permissions_boundary(UserName='caller', PermissionsBoundary=boundary)
    permission(o, grant('kms:*'))
    denied(caller.encrypt, KeyId=key, Plaintext=b'x')
    assert caller.describe_key(KeyId=key)['KeyMetadata']['Arn'] == key
    key_policy(o, resource(o['user']['Arn'], 'kms:Encrypt'))
    assert caller.encrypt(KeyId=key, Plaintext=b'x')['KeyId'] == key
    iam.create_policy_version(PolicyArn=boundary, SetAsDefault=True, PolicyDocument=policy(grant('kms:Encrypt', effect='Deny')))
    denied(caller.encrypt, KeyId=key, Plaintext=b'x')


def test_assumed_role_grants_and_boundary(owners):
    o = owners; iam = o['iam']; key = o['key']
    role = iam.create_role(RoleName='worker', AssumeRolePolicyDocument=policy(resource(f'arn:aws:iam::{ACCOUNT}:root', 'sts:AssumeRole')))['Role']
    credentials = o['sts'].assume_role(RoleArn=role['Arn'], RoleSessionName='worker-session')['Credentials']
    caller = api('kms', o['endpoint'], credentials)
    denied(caller.encrypt, KeyId=key, Plaintext=b'x')
    g = o['root'].create_grant(KeyId=key, GranteePrincipal=role['Arn'], Operations=['Encrypt', 'RetireGrant'])
    assert caller.encrypt(KeyId=key, Plaintext=b'x')['KeyId'] == key
    boundary = iam.create_policy(PolicyName='role-boundary', PolicyDocument=policy(grant('kms:DescribeKey')))['Policy']['Arn']
    iam.put_role_permissions_boundary(RoleName='worker', PermissionsBoundary=boundary)
    denied(caller.encrypt, KeyId=key, Plaintext=b'x')
    iam.delete_role_permissions_boundary(RoleName='worker')
    caller.retire_grant(KeyId=key, GrantId=g['GrantId'])
    denied(caller.encrypt, KeyId=key, Plaintext=b'x')


def test_crypto_families_and_management_permissions(owners):
    o = owners; caller = o['caller']; root = o['root']; key = o['key']
    signing = root.create_key(KeySpec='ECC_NIST_P256', KeyUsage='SIGN_VERIFY')['KeyMetadata']['Arn']
    signature = root.sign(KeyId=signing, Message=b'message', SigningAlgorithm='ECDSA_SHA_256')['Signature']
    mac = root.create_key(KeySpec='HMAC_256', KeyUsage='GENERATE_VERIFY_MAC')['KeyMetadata']['Arn']
    message_mac = root.generate_mac(KeyId=mac, Message=b'message', MacAlgorithm='HMAC_SHA_256')['Mac']
    operations = [
        ('GetPublicKey', caller.get_public_key, dict(KeyId=signing)),
        ('Sign', caller.sign, dict(KeyId=signing, Message=b'message', SigningAlgorithm='ECDSA_SHA_256')),
        ('Verify', caller.verify, dict(KeyId=signing, Message=b'message', SigningAlgorithm='ECDSA_SHA_256', Signature=signature)),
        ('GenerateMac', caller.generate_mac, dict(KeyId=mac, Message=b'message', MacAlgorithm='HMAC_SHA_256')),
        ('VerifyMac', caller.verify_mac, dict(KeyId=mac, Message=b'message', MacAlgorithm='HMAC_SHA_256', Mac=message_mac)),
        ('GenerateDataKey', caller.generate_data_key, dict(KeyId=key, KeySpec='AES_256')),
        ('GenerateDataKeyWithoutPlaintext', caller.generate_data_key_without_plaintext, dict(KeyId=key, KeySpec='AES_256')),
        ('GetKeyPolicy', caller.get_key_policy, dict(KeyId=key, PolicyName='default')),
        ('ListKeyPolicies', caller.list_key_policies, dict(KeyId=key)),
        ('ListResourceTags', caller.list_resource_tags, dict(KeyId=key)),
        ('TagResource', caller.tag_resource, dict(KeyId=key, Tags=[{'TagKey': 'Extra', 'TagValue': 'x'}])),
        ('UntagResource', caller.untag_resource, dict(KeyId=key, TagKeys=['Extra'])),
        ('UpdateKeyDescription', caller.update_key_description, dict(KeyId=key, Description='updated')),
        ('DisableKey', caller.disable_key, dict(KeyId=key)),
        ('EnableKey', caller.enable_key, dict(KeyId=key)),
        ('EnableKeyRotation', caller.enable_key_rotation, dict(KeyId=key)),
        ('GetKeyRotationStatus', caller.get_key_rotation_status, dict(KeyId=key)),
        ('DisableKeyRotation', caller.disable_key_rotation, dict(KeyId=key)),
        ('ScheduleKeyDeletion', caller.schedule_key_deletion, dict(KeyId=key)),
        ('CancelKeyDeletion', caller.cancel_key_deletion, dict(KeyId=key)),
    ]
    for action, call, fields in operations:
        permission(o, grant('kms:ListKeys'))
        denied(call, **fields)
        permission(o, grant('kms:' + action, fields['KeyId']))
        call(**fields)


def test_request_metadata_reaches_crypto_worker(owners):
    o = owners; caller = o['caller']; key = o['key']
    permission(o, grant('kms:Encrypt', key, {'StringLike': {'aws:UserAgent': '*Boto3*'}}))
    assert caller.encrypt(KeyId=key, Plaintext=b'x')['KeyId'] == key
    permission(o, grant('kms:Encrypt', key, {'StringLike': {'aws:UserAgent': '*unmatched*'}}))
    denied(caller.encrypt, KeyId=key, Plaintext=b'x')


def test_independent_owner_outage_and_restart(owners, services):
    o = owners
    if not o['independent']:
        pytest.skip('Separate IAM process required for outage')
    permission(o, grant('kms:Encrypt', o['key']))
    assert o['caller'].encrypt(KeyId=o['key'], Plaintext=b'x')['KeyId'] == o['key']
    o['ip'].terminate(); o['ip'].wait(timeout=10)
    with pytest.raises(ClientError):
        o['caller'].encrypt(KeyId=o['key'], Plaintext=b'x')
    services('iam')
    assert o['caller'].encrypt(KeyId=o['key'], Plaintext=b'x')['KeyId'] == o['key']


def test_denied_managed_alias_does_not_create_a_key(owners):
    o = owners
    before = o['root'].list_keys()['Keys']
    denied(o['caller'].describe_key, KeyId='alias/aws/secretsmanager')
    assert o['root'].list_keys()['Keys'] == before


def test_default_encryption_algorithm_conditions(owners):
    o = owners
    permission(o, grant('kms:Encrypt', o['key'], {'StringEquals': {'kms:EncryptionAlgorithm': 'SYMMETRIC_DEFAULT'}}))
    assert o['caller'].encrypt(KeyId=o['key'], Plaintext=b'x')['KeyId'] == o['key']


def test_deprecated_key_spec_cannot_bypass_create_conditions(owners):
    o = owners
    permission(o, grant('kms:CreateKey', condition={'StringEquals': {'kms:KeySpec': 'SYMMETRIC_DEFAULT'}}), grant('kms:PutKeyPolicy'))
    denied(o['caller'].create_key, CustomerMasterKeySpec='ECC_NIST_P256', KeyUsage='SIGN_VERIFY')
    assert o['caller'].create_key()['KeyMetadata']['KeySpec'] == 'SYMMETRIC_DEFAULT'


def test_replication_requires_destination_creation_and_safe_policy(owners):
    o = owners; caller = o['caller']
    key = o['root'].create_key(MultiRegion=True, KeySpec='ECC_NIST_P256', KeyUsage='SIGN_VERIFY')['KeyMetadata']['Arn']
    fields = dict(KeyId=key, ReplicaRegion='us-west-2')
    permission(o, grant('kms:ReplicateKey', key))
    denied(caller.replicate_key, **fields)
    permission(o, grant('kms:ReplicateKey', key), grant('kms:CreateKey', condition={'StringEquals': {'kms:KeySpec': 'SYMMETRIC_DEFAULT'}}))
    denied(caller.replicate_key, **fields)
    permission(o, grant('kms:ReplicateKey', key), grant('kms:CreateKey', condition={'StringEquals': {'aws:RequestedRegion': 'us-west-2', 'kms:KeySpec': 'ECC_NIST_P256'}}), grant('kms:PutKeyPolicy'))
    unsafe = policy(resource(o['user']['Arn'], 'kms:Sign'))
    with pytest.raises(ClientError) as caught:
        caller.replicate_key(**fields, Policy=unsafe)
    assert caught.value.response['Error']['Code'] == 'MalformedPolicyDocumentException'
    assert caller.replicate_key(**fields)['ReplicaKeyMetadata']['KeySpec'] == 'ECC_NIST_P256'
