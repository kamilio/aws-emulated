import os
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_kms_mac import client


def test_key_and_alias_pages_do_not_skip_after_earlier_items_are_deleted(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api=client(endpoint)
    keys=sorted(api.create_key()['KeyMetadata']['KeyId'] for _ in range(7))
    catalog=api.list_keys(Limit=1000)['Keys']
    boundary=next(index for index,row in enumerate(catalog) if row['KeyId']==keys[1])+1
    first=api.list_keys(Limit=boundary)
    assert first['Keys']==catalog[:boundary]
    for key in keys[:2]:api.schedule_key_deletion(KeyId=key)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE kms_keys SET metadata=json_set(metadata,'$.DeletionDate',0) WHERE json_extract(metadata,'$.KeyState')='PendingDeletion'")
    second=api.list_keys(Limit=2,Marker=first['NextMarker'])
    assert second['Keys']==catalog[boundary:boundary+2]
    for index in range(7):api.create_alias(AliasName=f'alias/pagination-{index}',TargetKeyId=keys[-1])
    first=api.list_aliases(KeyId=keys[-1],Limit=2)
    for row in first['Aliases']:api.delete_alias(AliasName=row['AliasName'])
    second=api.list_aliases(KeyId=keys[-1],Limit=2,Marker=first['NextMarker'])
    assert [row['AliasName'] for row in second['Aliases']]==['alias/pagination-2','alias/pagination-3']


def test_listing_tokens_bind_account_region_operation_and_key_filter_and_survive_restart(emulator):
    binary=os.environ.get('AWS_MOCK_KMS_BINARY')
    process,endpoint,_=emulator(executable=binary)
    api=client(endpoint)
    keys=[api.create_key()['KeyMetadata'] for _ in range(3)]
    for index in range(4):api.create_alias(AliasName=f'alias/scope-{index}',TargetKeyId=keys[0]['KeyId'])
    all_keys=api.list_keys(Limit=1000)['Keys']
    key_page=api.list_keys(Limit=1)
    alias_page=api.list_aliases(KeyId=keys[0]['KeyId'],Limit=1)
    unfiltered=api.list_aliases(Limit=1)
    bad=[(api.list_aliases,dict(Marker=key_page['NextMarker'])),
        (api.list_keys,dict(Marker=alias_page['NextMarker'])),
        (api.list_aliases,dict(KeyId=keys[1]['KeyId'],Marker=alias_page['NextMarker'])),
        (api.list_aliases,dict(Marker=alias_page['NextMarker'])),
        (api.list_aliases,dict(KeyId=keys[0]['KeyId'],Marker=unfiltered['NextMarker']))]
    for other in [client(endpoint,account='111111111111'),client(endpoint,region='eu-west-1')]:
        bad += [(other.list_keys,dict(Marker=key_page['NextMarker'])),(other.list_aliases,dict(Marker=unfiltered['NextMarker']))]
    for operation,args in bad:
        with pytest.raises(ClientError,match='InvalidMarkerException'):operation(**args)
    for marker in ['', 'garbage', 'MTAw']:
        with pytest.raises(ClientError,match='InvalidMarkerException'):api.list_keys(Marker=marker)
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    rest=api.list_keys(Marker=key_page['NextMarker'],Limit=1000)
    assert key_page['Keys']+rest['Keys']==all_keys
    # A key ARN and key ID select the same resource and therefore the same token scope.
    rest=api.list_aliases(KeyId=keys[0]['Arn'],Marker=alias_page['NextMarker'],Limit=100)
    assert [r['AliasName'] for r in rest['Aliases']]==[f'alias/scope-{index}' for index in range(1,4)]
    assert not rest['Truncated'] and 'NextMarker' not in rest


def test_listing_large_pages_and_alias_updates_keep_correct_resource_metadata(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api=client(endpoint);keys=[api.create_key()['KeyMetadata'] for _ in range(2)]
    managed=api.list_aliases()['Aliases']
    for index in range(110):api.create_alias(AliasName=f'alias/catalog-{index:03}',TargetKeyId=keys[0]['KeyId'])
    pages=list(api.get_paginator('list_aliases').paginate(KeyId=keys[0]['Arn'],PaginationConfig={'PageSize':17}))
    aliases=[row for page in pages for row in page['Aliases']]
    assert len(aliases)==110 and len({row['AliasName'] for row in aliases})==110
    assert sum(len(page['Aliases']) for page in api.get_paginator('list_aliases').paginate())==110+len(managed)
    assert all(row['AliasArn'].endswith(':'+row['AliasName']) and row['TargetKeyId']==keys[0]['KeyId'] for row in aliases)
    first=api.list_aliases(KeyId=keys[0]['KeyId'],Limit=2)
    api.update_alias(AliasName='alias/catalog-000',TargetKeyId=keys[1]['KeyId'])
    after=api.list_aliases(KeyId=keys[0]['KeyId'],Marker=first['NextMarker'])
    assert after['Aliases'][0]['AliasName']=='alias/catalog-002'
    updated=api.list_aliases(KeyId=keys[1]['KeyId'])['Aliases']
    assert len(updated)==1 and updated[0]['LastUpdatedDate']>=updated[0]['CreationDate']
    for operation,limit in [(api.list_keys,0),(api.list_keys,1001),(api.list_aliases,0),(api.list_aliases,101)]:
        with pytest.raises(ClientError,match='ValidationException'):operation(Limit=limit)


def test_tag_pages_survive_earlier_deletion_and_bind_to_the_key(emulator):
    binary=os.environ.get('AWS_MOCK_KMS_BINARY')
    process,endpoint,_=emulator(executable=binary)
    api=client(endpoint);keys=[api.create_key()['KeyMetadata']['KeyId'] for _ in range(2)]
    for key in keys:api.tag_resource(KeyId=key,Tags=[{'TagKey':f'tag-{i}','TagValue':str(i)} for i in range(6)])
    first=api.list_resource_tags(KeyId=keys[0],Limit=2)
    api.untag_resource(KeyId=keys[0],TagKeys=['tag-0','tag-1'])
    with pytest.raises(ClientError,match='InvalidMarkerException'):
        api.list_resource_tags(KeyId=keys[1],Marker=first['NextMarker'])
    with pytest.raises(ClientError,match='InvalidMarkerException'):
        api.list_keys(Marker=first['NextMarker'])
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    rest=api.list_resource_tags(KeyId=keys[0],Marker=first['NextMarker'])
    assert [tag['TagKey'] for tag in rest['Tags']]==[f'tag-{i}' for i in range(2,6)]
    assert not rest['Truncated']


def test_tag_markers_fit_the_wire_limit_with_maximum_utf8_and_escaped_keys(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api=client(endpoint);key=api.create_key()['KeyMetadata']['KeyId']
    names=['\0'*128, '💥'*128, '🦊'*128]
    api.tag_resource(KeyId=key,Tags=[{'TagKey':name,'TagValue':''} for name in names])
    marker=None;seen=[]
    while True:
        result=api.list_resource_tags(KeyId=key,Limit=1,**({'Marker':marker} if marker else {}))
        seen += [tag['TagKey'] for tag in result['Tags']]
        marker=result.get('NextMarker')
        if not marker:break
        assert len(marker)<=1024
    assert seen==names
