"""Bucket analytics and Intelligent-Tiering configurations use the AWS XML APIs."""
import copy
import sqlite3
import time

import pytest
import requests
from botocore.exceptions import ClientError
from test_sns import client
from test_scheduler import wait


def value(kind, identifier='daily'):
    result = {'Id':identifier, 'Filter':{'And':{'Prefix':'data/&<', 'Tags':[
        {'Key':'owner','Value':'me&<'}, {'Key':'empty','Value':''}]}}}
    if kind == 'intelligent_tiering':
        result.update(Status='Enabled', Tierings=[{'Days':90,'AccessTier':'ARCHIVE_ACCESS'},
            {'Days':180,'AccessTier':'DEEP_ARCHIVE_ACCESS'}])
    else:
        result['StorageClassAnalysis'] = {'DataExport':{'OutputSchemaVersion':'V_1',
            'Destination':{'S3BucketDestination':{'Format':'CSV','Bucket':'arn:aws:s3:::reports',
                'BucketAccountId':'000000000000','Prefix':'exports/&<'}}}}
    return result


def api_methods(api, kind):
    name = 'IntelligentTieringConfiguration' if kind == 'intelligent_tiering' else 'AnalyticsConfiguration'
    put = getattr(api, f'put_bucket_{kind}_configuration')
    return (lambda bucket, document: put(Bucket=bucket,Id=document['Id'],**{name:document}),
            getattr(api, f'get_bucket_{kind}_configuration'),
            getattr(api, f'list_bucket_{kind}_configurations'),
            getattr(api, f'delete_bucket_{kind}_configuration'), name)


@pytest.mark.parametrize('kind',['analytics','intelligent_tiering'])
def test_configuration_roundtrip_restart_pagination_replacement_and_bucket_lifetime(emulator,name,kind):
    process, endpoint, _ = emulator()
    api=client(endpoint,'s3'); api.create_bucket(Bucket=name)
    put,get,list_,delete,field=api_methods(api,kind)
    original=value(kind)
    put(name,original)
    assert get(Bucket=name,Id='daily')[field] == original
    changed=copy.deepcopy(original); changed['Filter']={'Prefix':''}
    if kind=='analytics': changed['StorageClassAnalysis']={}
    else: changed['Status']='Disabled'
    put(name,changed)
    assert get(Bucket=name,Id='daily')[field] == changed
    delete(Bucket=name,Id='daily'); delete(Bucket=name,Id='daily')
    with pytest.raises(ClientError,match='NoSuchConfiguration'):get(Bucket=name,Id='daily')
    for i in range(101):put(name,value(kind,f'id-{i:03}'))
    page=list_(Bucket=name)
    assert page['IsTruncated'] and len(page[field+'List'])==100
    token=page['NextContinuationToken']
    process.kill();process.wait(timeout=10);emulator()
    last=list_(Bucket=name,ContinuationToken=token)
    assert not last['IsTruncated'] and [v['Id'] for v in last[field+'List']]==['id-100']
    assert last['ContinuationToken']==token
    other=api_methods(api,'analytics' if kind=='intelligent_tiering' else 'intelligent_tiering')[2]
    with pytest.raises(ClientError,match='InvalidArgument'):other(Bucket=name,ContinuationToken=token)
    api.delete_bucket(Bucket=name);api.create_bucket(Bucket=name)
    assert not list_(Bucket=name).get(field+'List')
    with pytest.raises(ClientError,match='InvalidArgument'):list_(Bucket=name,ContinuationToken=token)


@pytest.mark.parametrize('kind',['analytics','intelligent_tiering'])
def test_configuration_invalid_xml_is_atomic(emulator,name,kind):
    _,endpoint,_=emulator();api=client(endpoint,'s3');api.create_bucket(Bucket=name)
    put,get,_,_,field=api_methods(api,kind);original=value(kind);put(name,original)
    bad=[]
    changed=copy.deepcopy(original);changed['Filter']={'Prefix':'a','Tag':{'Key':'k','Value':'v'}};bad.append(changed)
    changed=copy.deepcopy(original);changed['Filter']={'And':{'Tags':[{'Key':'same','Value':'a'},{'Key':'same','Value':'b'}]}};bad.append(changed)
    if kind=='intelligent_tiering':
        for days,tier in [(89,'ARCHIVE_ACCESS'),(179,'DEEP_ARCHIVE_ACCESS'),(731,'ARCHIVE_ACCESS')]:
            changed=copy.deepcopy(original);changed['Tierings']=[{'Days':days,'AccessTier':tier}];bad.append(changed)
        changed=copy.deepcopy(original);changed['Tierings']*=2;bad.append(changed)
        changed=copy.deepcopy(original);changed['Status']='Unknown';bad.append(changed)
    else:
        changed=copy.deepcopy(original);changed['StorageClassAnalysis']['DataExport']['OutputSchemaVersion']='V_2';bad.append(changed)
        changed=copy.deepcopy(original);changed['StorageClassAnalysis']['DataExport']['Destination']['S3BucketDestination']['Bucket']='not-an-arn';bad.append(changed)
    for document in bad:
        with pytest.raises(ClientError,match='InvalidArgument'):put(name,document)
        assert get(Bucket=name,Id='daily')[field]==original
    query='intelligent-tiering' if kind=='intelligent_tiering' else kind
    response=requests.put(f'{endpoint}/{name}?{query}&id=daily',data=f'<{field}><Id>daily</Id><Id>daily</Id></{field}>',timeout=5)
    assert response.status_code==400
    assert get(Bucket=name,Id='daily')[field]==original


def test_intelligent_tiers_filter_access_restore_restart_and_versions(emulator,name):
    process,endpoint,state=emulator();api=client(endpoint,'s3');api.create_bucket(Bucket=name)
    api.put_bucket_versioning(Bucket=name,VersioningConfiguration={'Status':'Enabled'})
    config={'Id':'archive','Filter':{'And':{'Prefix':'data/','Tags':[{'Key':'archive','Value':'yes'}]}},
        'Status':'Enabled','Tierings':[{'Days':90,'AccessTier':'ARCHIVE_ACCESS'},{'Days':180,'AccessTier':'DEEP_ARCHIVE_ACCESS'}]}
    api.put_bucket_intelligent_tiering_configuration(Bucket=name,Id='archive',IntelligentTieringConfiguration=config)
    body=b'x'*131072
    versions=[api.put_object(Bucket=name,Key='data/versioned',Body=body,StorageClass='INTELLIGENT_TIERING',Tagging='archive=yes')['VersionId'] for _ in range(2)]
    for key,tags,data in [('data/unmatched','archive=no',body),('elsewhere','archive=yes',body),('data/small','archive=yes',b'small'),('data/read','archive=no',body),('data/head','archive=no',body)]:
        api.put_object(Bucket=name,Key=key,Body=data,StorageClass='INTELLIGENT_TIERING',Tagging=tags)
    at=int(time.time())
    with sqlite3.connect(state) as db:
        db.execute('UPDATE s3_objects SET modified=?,accessed=? WHERE bucket=?',(at-200*86400,at-200*86400,name))
        db.execute('UPDATE s3_objects SET accessed=? WHERE bucket=? AND key=? AND version=?',(at-100*86400,name,'data/versioned',versions[1]))
    older=dict(Bucket=name,Key='data/versioned',VersionId=versions[0]);newer=dict(Bucket=name,Key='data/versioned',VersionId=versions[1])
    wait(lambda: api.head_object(**older).get('ArchiveStatus')=='DEEP_ARCHIVE_ACCESS')
    assert api.head_object(**newer)['ArchiveStatus']=='ARCHIVE_ACCESS'
    for request in [older,newer]:
        with pytest.raises(ClientError,match='InvalidObjectState'):api.get_object(**request)
    for key in ['data/unmatched','elsewhere','data/small']:
        assert 'ArchiveStatus' not in api.head_object(Bucket=name,Key=key)
        assert api.get_object(Bucket=name,Key=key)['Body'].read()==(b'small' if key.endswith('small') else body)
    api.head_object(Bucket=name,Key='data/head')
    api.get_object(Bucket=name,Key='data/read',Range='bytes=0-1')['Body'].read()
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT accessed FROM s3_objects WHERE bucket=? AND key=?',(name,'data/head')).fetchone()[0]==at-200*86400
        assert db.execute('SELECT access_tier FROM s3_objects WHERE bucket=? AND key=?',(name,'data/read')).fetchone()[0]=='FREQUENT_ACCESS'
    process.kill();process.wait(timeout=10);emulator()
    assert api.head_object(**older)['ArchiveStatus']=='DEEP_ARCHIVE_ACCESS'
    with pytest.raises(ClientError,match='InvalidArgument'):api.restore_object(**older,RestoreRequest={'Days':1})
    with pytest.raises(ClientError,match='InvalidArgument'):api.restore_object(**older,RestoreRequest={'GlacierJobParameters':{'Tier':'Expedited'}})
    api.restore_object(**older,RestoreRequest={'GlacierJobParameters':{'Tier':'Standard'}})
    assert 'ArchiveStatus' not in api.head_object(**older)
    assert api.get_object(**older)['Body'].read()==body
    assert api.head_object(**newer)['ArchiveStatus']=='ARCHIVE_ACCESS'
    api.delete_bucket_intelligent_tiering_configuration(Bucket=name,Id='archive')
    assert api.head_object(**newer)['ArchiveStatus']=='ARCHIVE_ACCESS'


def test_tiering_sweep_reaches_later_versions_and_buckets(emulator,name):
    _,endpoint,state=emulator();api=client(endpoint,'s3')
    body=b'x'*131072
    # More than one version batch and more than one bucket batch must make progress.
    for i in range(17):
        bucket=f'{name}-{i:02}'
        api.create_bucket(Bucket=bucket)
        api.put_object(Bucket=bucket,Key='last',Body=body,StorageClass='INTELLIGENT_TIERING')
    bucket=f'{name}-00'
    for i in range(257):api.put_object(Bucket=bucket,Key=f'key-{i:03}',Body=body,StorageClass='INTELLIGENT_TIERING')
    with sqlite3.connect(state) as db:
        db.execute('UPDATE s3_objects SET modified=?,accessed=?',(int(time.time())-31*86400,)*2)
    def transitioned():
        with sqlite3.connect(state) as db:
            return db.execute("SELECT count(*) FROM s3_objects WHERE access_tier='INFREQUENT_ACCESS'").fetchone()[0]==274
    wait(transitioned,timeout=15)


@pytest.mark.parametrize('kind',['analytics','intelligent_tiering'])
def test_configuration_limit_allows_replacement_and_recovers_after_delete(emulator,name,kind):
    _,endpoint,state=emulator();api=client(endpoint,'s3');api.create_bucket(Bucket=name)
    put,get,_,delete,field=api_methods(api,kind)
    key='intelligent-tiering' if kind=='intelligent_tiering' else kind
    import json
    with sqlite3.connect(state) as db:
        config=json.loads(db.execute('SELECT configuration FROM s3_buckets WHERE name=?',(name,)).fetchone()[0])
        config[key]={f'id-{i}':value(kind,f'id-{i}') for i in range(1000)}
        db.execute('UPDATE s3_buckets SET configuration=? WHERE name=?',(json.dumps(config),name))
    with pytest.raises(ClientError,match='TooManyConfigurations'):put(name,value(kind,'new'))
    replacement=value(kind,'id-0');replacement.pop('Filter');put(name,replacement)
    assert get(Bucket=name,Id='id-0')[field]==replacement
    delete(Bucket=name,Id='id-1');put(name,value(kind,'new'))


def test_legacy_objects_gain_tiering_columns_without_losing_bytes(emulator,name):
    process,endpoint,state=emulator();api=client(endpoint,'s3');api.create_bucket(Bucket=name)
    api.put_object(Bucket=name,Key='data',Body=b'preserved',StorageClass='INTELLIGENT_TIERING')
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(state) as db:
        db.execute('ALTER TABLE s3_objects DROP COLUMN accessed')
        db.execute('ALTER TABLE s3_objects DROP COLUMN access_tier')
    emulator()
    assert api.get_object(Bucket=name,Key='data')['Body'].read()==b'preserved'
