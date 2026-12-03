"""Bucket ACL configuration persists and respects Object Ownership independently of other services."""
import concurrent.futures
import copy
import json
import sqlite3

import pytest
import requests
from botocore.exceptions import ClientError

from test_sns import client
from test_logs_cli import cli

DELIVERY = 'c4c1ede66af53448b93c283ce9448c4ba468c9432aa01d700d3878632f77d2d0'
GROUP = 'http://acs.amazonaws.com/groups/'


def rejected(code, call, **arguments):
    with pytest.raises(ClientError) as error: call(**arguments)
    assert error.value.response['Error']['Code'] == code, error.value.response


def acl(api, bucket):
    result = api.get_bucket_acl(Bucket=bucket)
    return {key:result[key] for key in ['Owner','Grants']}


def ownership(api, bucket, mode):
    api.put_bucket_ownership_controls(Bucket=bucket,OwnershipControls={'Rules':[{'ObjectOwnership':mode}]})


def test_defaults_creation_headers_and_persistent_explicit_grants(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint,'s3')
    api.create_bucket(Bucket='default-ownership')
    assert api.get_bucket_ownership_controls(Bucket='default-ownership')['OwnershipControls']['Rules'] == [{'ObjectOwnership':'BucketOwnerEnforced'}]
    original = acl(api,'default-ownership'); owner = original['Owner']['ID']
    assert original['Grants'] == [{'Grantee':{'Type':'CanonicalUser','ID':owner},'Permission':'FULL_CONTROL'}]
    rejected('AccessControlListNotSupported',api.put_bucket_acl,Bucket='default-ownership',ACL='private')
    rejected('InvalidBucketAclWithObjectOwnership',api.create_bucket,Bucket='invalid-default',ACL='public-read')
    rejected('InvalidBucketAclWithObjectOwnership',api.create_bucket,Bucket='invalid-grant',GrantRead=f'id="{owner}"')
    rejected('InvalidBucketAclWithBlockPublicAccessError',api.create_bucket,Bucket='invalid-public',ObjectOwnership='BucketOwnerPreferred',ACL='public-read')
    assert {b['Name'] for b in api.list_buckets()['Buckets']} == {'default-ownership'}
    api.create_bucket(Bucket='delivery-acl',ObjectOwnership='BucketOwnerPreferred',GrantFullControl=f'id="{DELIVERY}"')
    expected = acl(api,'delivery-acl')
    assert expected['Grants'] == [original['Grants'][0],{'Grantee':{'Type':'CanonicalUser','ID':DELIVERY},'Permission':'FULL_CONTROL'}]
    api.put_object(Bucket='delivery-acl',Key='persistent',Body=b'payload')
    process.kill(); process.wait(timeout=10); emulator()
    assert acl(api,'delivery-acl') == expected
    assert api.get_object(Bucket='delivery-acl',Key='persistent')['Body'].read() == b'payload'
    assert json.loads(cli(endpoint,'s3api','get-bucket-acl','--bucket','delivery-acl'))['Grants'] == expected['Grants']


@pytest.mark.parametrize('canned,grants', [
    ('private',[]), ('bucket-owner-read',[]), ('bucket-owner-full-control',[]), ('aws-exec-read',[]),
    ('public-read',[('global/AllUsers','READ')]),
    ('public-read-write',[('global/AllUsers','READ'),('global/AllUsers','WRITE')]),
    ('authenticated-read',[('global/AuthenticatedUsers','READ')]),
    ('log-delivery-write',[('s3/LogDelivery','WRITE'),('s3/LogDelivery','READ_ACP')]),
])
def test_canned_acl_replaces_previous_grants(emulator,canned,grants):
    _, endpoint, _ = emulator(); api = client(endpoint,'s3')
    api.create_bucket(Bucket='canned-acl',ObjectOwnership='ObjectWriter',GrantRead=f'id="{DELIVERY}"')
    owner = acl(api,'canned-acl')['Owner']['ID']
    api.put_bucket_acl(Bucket='canned-acl',ACL=canned)
    expected = [{'Grantee':{'Type':'CanonicalUser','ID':owner},'Permission':'FULL_CONTROL'}]
    expected += [{'Grantee':{'Type':'Group','URI':GROUP+uri},'Permission':permission} for uri,permission in grants]
    assert acl(api,'canned-acl')['Grants'] == expected


def test_explicit_policy_validation_scope_and_atomic_storage(emulator):
    _, endpoint, database = emulator(); api = client(endpoint,'s3',account='111122223333')
    api.create_bucket(Bucket='scoped-acl',ObjectOwnership='BucketOwnerPreferred')
    initial = acl(api,'scoped-acl')
    desired = copy.deepcopy(initial)
    desired['Grants'] += [{'Grantee':{'Type':'CanonicalUser','ID':DELIVERY},'Permission':'FULL_CONTROL'},
                          {'Grantee':{'Type':'Group','URI':GROUP+'s3/LogDelivery'},'Permission':'WRITE'}]
    api.put_bucket_acl(Bucket='scoped-acl',AccessControlPolicy=desired)
    assert acl(api,'scoped-acl') == desired
    rejected('AccessDenied',api.get_bucket_acl,Bucket='scoped-acl',ExpectedBucketOwner='999999999999')
    rejected('AccessDenied',client(endpoint,'s3').put_bucket_acl,Bucket='scoped-acl',ACL='private')
    rejected('NoSuchBucket',api.get_bucket_acl,Bucket='absent')
    invalid = copy.deepcopy(desired); invalid['Owner']['ID'] = '999999999999'
    rejected('InvalidArgument',api.put_bucket_acl,Bucket='scoped-acl',AccessControlPolicy=invalid)
    for change in [lambda p:p['Grants'][0].update(Permission='UNKNOWN'),
                   lambda p:p['Grants'][2]['Grantee'].update(URI='https://unrecognized.test/group')]:
        invalid = copy.deepcopy(desired); change(invalid)
        rejected('InvalidArgument',api.put_bucket_acl,Bucket='scoped-acl',AccessControlPolicy=invalid)
    rejected('InvalidRequest',api.put_bucket_acl,Bucket='scoped-acl',ACL='private',AccessControlPolicy=desired)
    rejected('InvalidRequest',api.put_bucket_acl,Bucket='scoped-acl',ACL='private',GrantRead=f'id="{DELIVERY}"')
    rejected('NotImplemented',api.put_bucket_acl,Bucket='scoped-acl',GrantRead='emailAddress="local@example.test"')
    for value in ['id=unquoted','junk id="abc"', 'id="abc",garbage', 'id=""', 'uri="https://unknown.test"']:
        rejected('InvalidArgument',api.put_bucket_acl,Bucket='scoped-acl',GrantRead=value)
    excessive = copy.deepcopy(desired); excessive['Grants'] = [desired['Grants'][0]] * 101
    rejected('InvalidArgument',api.put_bucket_acl,Bucket='scoped-acl',AccessControlPolicy=excessive)
    assert acl(api,'scoped-acl') == desired
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_acl BEFORE UPDATE OF configuration ON s3_buckets BEGIN SELECT RAISE(FAIL,'failed ACL write'); END")
    rejected('InternalError',api.put_bucket_acl,Bucket='scoped-acl',ACL='private')
    assert acl(api,'scoped-acl') == desired
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_acl')
    api.put_bucket_acl(Bucket='scoped-acl',AccessControlPolicy=initial)
    assert acl(api,'scoped-acl') == initial


def test_public_access_block_and_ownership_transitions(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint,'s3')
    api.create_bucket(Bucket='blocked-acl',ObjectOwnership='ObjectWriter')
    api.put_bucket_acl(Bucket='blocked-acl',ACL='public-read')
    public = acl(api,'blocked-acl')
    rejected('InvalidBucketAclWithObjectOwnership',api.put_bucket_ownership_controls,Bucket='blocked-acl',OwnershipControls={'Rules':[{'ObjectOwnership':'BucketOwnerEnforced'}]})
    assert acl(api,'blocked-acl') == public
    api.put_public_access_block(Bucket='blocked-acl',PublicAccessBlockConfiguration={'BlockPublicAcls':True})
    for canned in ['public-read','public-read-write','authenticated-read']:
        rejected('AccessDenied',api.put_bucket_acl,Bucket='blocked-acl',ACL=canned)
    # S3's log-delivery group is a service grantee, not a public grant.
    api.put_bucket_acl(Bucket='blocked-acl',ACL='log-delivery-write')
    api.put_bucket_acl(Bucket='blocked-acl',ACL='private'); ownership(api,'blocked-acl','BucketOwnerEnforced')
    rejected('AccessControlListNotSupported',api.put_bucket_acl,Bucket='blocked-acl',ACL='log-delivery-write')
    api.delete_bucket_ownership_controls(Bucket='blocked-acl')
    rejected('OwnershipControlsNotFoundError',api.get_bucket_ownership_controls,Bucket='blocked-acl')
    api.put_bucket_acl(Bucket='blocked-acl',GrantFullControl=f'id="{DELIVERY}"')
    assert acl(api,'blocked-acl')['Grants'][-1]['Grantee']['ID'] == DELIVERY


def test_legacy_buckets_retain_acl_capability_and_other_configuration(emulator):
    process, endpoint, database = emulator(); api = client(endpoint,'s3')
    api.create_bucket(Bucket='legacy-acl')
    api.put_bucket_tagging(Bucket='legacy-acl',Tagging={'TagSet':[{'Key':'keep','Value':'yes'}]})
    api.put_object(Bucket='legacy-acl',Key='retained',Body=b'old data')
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE s3_buckets SET configuration=json_remove(configuration,'$.ownershipControls','$.acl') WHERE name='legacy-acl'")
    emulator()
    rejected('OwnershipControlsNotFoundError',api.get_bucket_ownership_controls,Bucket='legacy-acl')
    api.put_bucket_acl(Bucket='legacy-acl',ACL='log-delivery-write')
    assert len(acl(api,'legacy-acl')['Grants']) == 3
    assert api.get_object(Bucket='legacy-acl',Key='retained')['Body'].read() == b'old data'
    assert api.get_bucket_tagging(Bucket='legacy-acl')['TagSet'] == [{'Key':'keep','Value':'yes'}]


def test_ownership_and_acl_concurrent_changes_cannot_commit_incompatible_state(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint,'s3')
    api.create_bucket(Bucket='racing-acl',ObjectOwnership='ObjectWriter')
    def enforce():
        try: ownership(api,'racing-acl','BucketOwnerEnforced'); return 'enforced'
        except ClientError as error:
            assert error.response['Error']['Code'] == 'InvalidBucketAclWithObjectOwnership'; return 'rejected'
    def share():
        try: api.put_bucket_acl(Bucket='racing-acl',GrantRead=f'id="{DELIVERY}"'); return 'shared'
        except ClientError as error:
            assert error.response['Error']['Code'] == 'AccessControlListNotSupported'; return 'rejected'
    for _ in range(10):
        ownership(api,'racing-acl','ObjectWriter'); api.put_bucket_acl(Bucket='racing-acl',ACL='private')
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            first, second = pool.submit(enforce), pool.submit(share)
            result = {first.result(),second.result()}
        assert result in [{'enforced','rejected'},{'shared','rejected'}]


def test_malformed_ownership_and_acl_xml_leave_previous_state(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint,'s3')
    api.create_bucket(Bucket='xml-acl',ObjectOwnership='ObjectWriter')
    before = acl(api,'xml-acl')
    for body in ['<OwnershipControls/>','<OwnershipControls><Rule><ObjectOwnership>ObjectWriter</ObjectOwnership></Rule><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>']:
        response = requests.put(endpoint+'/xml-acl?ownershipControls',data=body,timeout=5)
        assert response.status_code == 400 and 'MalformedXML' in response.text
    for body in ['<AccessControlPolicy/>','<Wrong/>','<AccessControlPolicy><Owner><ID>000000000000</ID></Owner><AccessControlList><Grant/></AccessControlList></AccessControlPolicy>']:
        response = requests.put(endpoint+'/xml-acl?acl',data=body,timeout=5)
        assert response.status_code == 400 and 'MalformedXML' in response.text
    assert acl(api,'xml-acl') == before
