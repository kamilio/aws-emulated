"""Local reservations use simulated prices; no cache runtime or external purchases."""
import json
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest
from botocore.exceptions import ClientError
from test_sns import client


def offering(api, **filters):
    return api.describe_reserved_cache_nodes_offerings(**dict(ProductDescription='valkey',CacheNodeType='cache.t4g.micro',Duration='1',OfferingType='No Upfront',**filters))['ReservedCacheNodesOfferings'][0]


def test_reserved_catalog_filters_and_bound_pagination(emulator):
    _,address,_=emulator();api=client(address,'elasticache')
    pages=list(api.get_paginator('describe_reserved_cache_nodes_offerings').paginate(PaginationConfig={'PageSize':20}))
    values=[v for page in pages for v in page['ReservedCacheNodesOfferings']]
    assert len(pages)==3 and len(values)==54
    assert len({v['ReservedCacheNodesOfferingId'] for v in values})==54
    assert {v['ProductDescription'] for v in values}=={'redis','valkey','memcached'}
    for v in values:
        assert v['FixedPrice']==v['UsagePrice']==0.0
        assert v['ReservedCacheNodesOfferingId'].startswith('local-')
        assert v['RecurringCharges']==[{'RecurringChargeAmount':0.0,'RecurringChargeFrequency':'Hourly'}]
    selected=offering(api)
    assert api.describe_reserved_cache_nodes_offerings(ReservedCacheNodesOfferingId=selected['ReservedCacheNodesOfferingId'])['ReservedCacheNodesOfferings']==[selected]
    assert api.describe_reserved_cache_nodes_offerings(Duration='31536000')['ReservedCacheNodesOfferings']==api.describe_reserved_cache_nodes_offerings(Duration='1')['ReservedCacheNodesOfferings']
    token=pages[0]['Marker']
    for other,kwargs in [(api,{'ProductDescription':'redis'}),(client(address,'elasticache',region='us-west-2'),{}),(client(address,'elasticache',account='111111111111'),{})]:
        with pytest.raises(ClientError,match='InvalidParameterValue'):other.describe_reserved_cache_nodes_offerings(Marker=token,**kwargs)
    assert api.describe_reserved_cache_nodes_offerings(OfferingType='Light Utilization')['ReservedCacheNodesOfferings']==[]
    assert api.describe_reserved_cache_nodes_offerings(CacheNodeType='cache.unknown')['ReservedCacheNodesOfferings']==[]
    with pytest.raises(ClientError,match='ReservedCacheNodesOfferingNotFound'):
        api.describe_reserved_cache_nodes_offerings(ReservedCacheNodesOfferingId='missing')
    for args in [{'Duration':'2'},{'OfferingType':'bogus'},{'MaxRecords':19},{'MaxRecords':101},{'Marker':'broken'}]:
        with pytest.raises(ClientError,match='InvalidParameterValue'):api.describe_reserved_cache_nodes_offerings(**args)


def test_reserved_purchase_persistence_tags_and_isolation(emulator):
    process,address,database=emulator();api=client(address,'elasticache');offer=offering(api)
    saved=api.purchase_reserved_cache_nodes_offering(ReservedCacheNodesOfferingId=offer['ReservedCacheNodesOfferingId'],ReservedCacheNodeId='my-reservation',CacheNodeCount=3,Tags=[{'Key':'env','Value':'dev'}])['ReservedCacheNode']
    assert saved['CacheNodeCount']==3 and saved['State']=='active'
    assert saved['StartTime'].tzinfo and abs((datetime.now(timezone.utc)-saved['StartTime']).total_seconds())<10
    for k,v in offer.items():assert saved[k]==v
    arn=saved['ReservationARN'];assert arn.endswith(':reserved-instance:my-reservation')
    assert api.list_tags_for_resource(ResourceName=arn)['TagList']==[{'Key':'env','Value':'dev'}]
    api.add_tags_to_resource(ResourceName=arn,Tags=[{'Key':'team','Value':'cache'}]);api.remove_tags_from_resource(ResourceName=arn,TagKeys=['env'])
    assert api.list_tags_for_resource(ResourceName=arn)['TagList']==[{'Key':'team','Value':'cache'}]
    with pytest.raises(ClientError,match='ReservedCacheNodeAlreadyExists') as duplicate:
        api.purchase_reserved_cache_nodes_offering(ReservedCacheNodesOfferingId=offer['ReservedCacheNodesOfferingId'],ReservedCacheNodeId='my-reservation')
    assert duplicate.value.response['ResponseMetadata']['HTTPStatusCode']==404
    for other in [client(address,'elasticache',region='us-west-2'),client(address,'elasticache',account='111111111111')]:
        assert other.describe_reserved_cache_nodes()['ReservedCacheNodes']==[]
        with pytest.raises(ClientError,match='ReservedCacheNodeNotFound'):other.describe_reserved_cache_nodes(ReservedCacheNodeId='my-reservation')
    process.kill();process.wait(timeout=10);emulator()
    assert api.describe_reserved_cache_nodes(ReservedCacheNodeId='my-reservation')['ReservedCacheNodes']==[saved]
    assert api.list_tags_for_resource(ResourceName=arn)['TagList']==[{'Key':'team','Value':'cache'}]
    assert api.describe_cache_clusters()['CacheClusters']==[]
    assert api.describe_reserved_cache_nodes(ReservedCacheNodesOfferingId='missing')['ReservedCacheNodes']==[]
    assert api.describe_reserved_cache_nodes(ProductDescription='redis')['ReservedCacheNodes']==[]
    assert api.describe_reserved_cache_nodes(CacheNodeType=saved['CacheNodeType'],Duration='31536000',OfferingType='No Upfront')['ReservedCacheNodes']==[saved]
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM elasticache_resources WHERE kind='reserved-instance'").fetchone()[0]==1


def test_reserved_purchase_validation_atomicity_and_expiry(emulator):
    _,address,database=emulator();api=client(address,'elasticache');offer=offering(api)['ReservedCacheNodesOfferingId']
    for args in [{'CacheNodeCount':0},{'CacheNodeCount':-1},{'ReservedCacheNodeId':'bad--name'},{'Tags':[{'Key':str(i),'Value':'x'} for i in range(51)]}]:
        with pytest.raises(ClientError):api.purchase_reserved_cache_nodes_offering(ReservedCacheNodesOfferingId=offer,**args)
    with pytest.raises(ClientError,match='ReservedCacheNodesOfferingNotFound'):
        api.purchase_reserved_cache_nodes_offering(ReservedCacheNodesOfferingId='missing')
    with pytest.raises(ClientError,match='ReservedCacheNodesOfferingNotFound'):
        client(address,'elasticache',region='us-west-2').purchase_reserved_cache_nodes_offering(ReservedCacheNodesOfferingId=offer)
    assert api.describe_reserved_cache_nodes()['ReservedCacheNodes']==[]
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER refuse_reservation BEFORE INSERT ON elasticache_resources WHEN NEW.kind='reserved-instance' BEGIN SELECT RAISE(ABORT,'purchase failure'); END")
    with pytest.raises(ClientError):api.purchase_reserved_cache_nodes_offering(ReservedCacheNodesOfferingId=offer)
    assert api.describe_reserved_cache_nodes()['ReservedCacheNodes']==[]
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER refuse_reservation')
    purchased=api.purchase_reserved_cache_nodes_offering(ReservedCacheNodesOfferingId=offer)['ReservedCacheNode']
    assert purchased['CacheNodeCount']==1
    with sqlite3.connect(database) as db:
        row=db.execute("SELECT document FROM elasticache_resources WHERE kind='reserved-instance'").fetchone()[0];doc=json.loads(row)
        doc['StartTime']=(datetime.now(timezone.utc)-timedelta(days=366)).isoformat()
        db.execute("UPDATE elasticache_resources SET document=? WHERE kind='reserved-instance'",(json.dumps(doc),))
    assert api.describe_reserved_cache_nodes()['ReservedCacheNodes'][0]['State']=='retired'
    with sqlite3.connect(database) as db:
        assert json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='reserved-instance'").fetchone()[0])['State']=='retired'


def test_reserved_purchases_paginate_and_reject_cross_operation_markers(emulator):
    _,address,_=emulator();api=client(address,'elasticache');offer=offering(api)['ReservedCacheNodesOfferingId']
    for n in range(23):api.purchase_reserved_cache_nodes_offering(ReservedCacheNodesOfferingId=offer,ReservedCacheNodeId=f'reservation-{n:02}')
    first=api.describe_reserved_cache_nodes(MaxRecords=20)
    second=api.describe_reserved_cache_nodes(Marker=first['Marker'])
    assert len(first['ReservedCacheNodes'])==20 and len(second['ReservedCacheNodes'])==3
    ids=[v['ReservedCacheNodeId'] for v in first['ReservedCacheNodes']+second['ReservedCacheNodes']]
    assert ids==[f'reservation-{n:02}' for n in range(23)]
    with pytest.raises(ClientError,match='InvalidParameterValue'):api.describe_reserved_cache_nodes_offerings(Marker=first['Marker'])
    with pytest.raises(ClientError,match='InvalidParameterValue'):api.describe_reserved_cache_nodes(Marker=first['Marker'],Duration='1')


def test_reserved_duplicate_purchase_is_atomic_under_concurrency(emulator):
    from concurrent.futures import ThreadPoolExecutor
    _,address,database=emulator();api=client(address,'elasticache');offer=offering(api)['ReservedCacheNodesOfferingId']
    def buy(_):
        try:
            api.purchase_reserved_cache_nodes_offering(ReservedCacheNodesOfferingId=offer,ReservedCacheNodeId='once',CacheNodeCount=2)
            return 'ok'
        except ClientError as error:return error.response['Error']['Code']
    with ThreadPoolExecutor(max_workers=8) as pool:results=list(pool.map(buy,range(8)))
    assert results.count('ok')==1 and results.count('ReservedCacheNodeAlreadyExists')==7
    other=client(address,'elasticache',account='111111111111')
    assert other.purchase_reserved_cache_nodes_offering(ReservedCacheNodesOfferingId=offer,ReservedCacheNodeId='once')['ReservedCacheNode']['CacheNodeCount']==1
    assert api.describe_reserved_cache_nodes()['ReservedCacheNodes'][0]['CacheNodeCount']==2
    with sqlite3.connect(database) as db:assert db.execute("SELECT count(*) FROM elasticache_resources WHERE kind='reserved-instance'").fetchone()[0]==2
