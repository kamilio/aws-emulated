import copy

import pytest

from test_cloudfront import cache_policy, client, config, failure


@pytest.mark.parametrize('kind,field,shape,missing', [
    ('cache','CachePolicyId','CachePolicy','NoSuchCachePolicy'),
    ('origin_request','OriginRequestPolicyId','OriginRequestPolicy','NoSuchOriginRequestPolicy'),
    ('response_headers','ResponseHeadersPolicyId','ResponseHeadersPolicy','NoSuchResponseHeadersPolicy'),
])
def test_policy_reverse_lists_match_default_and_ordered_behaviors(emulator,kind,field,shape,missing):
    process,endpoint,_=emulator();api=client(endpoint)
    if kind=='cache': created=cache_policy(api)
    elif kind=='origin_request':
        created=api.create_origin_request_policy(OriginRequestPolicyConfig={'Name':'origin','HeadersConfig':{'HeaderBehavior':'none'},'CookiesConfig':{'CookieBehavior':'none'},'QueryStringsConfig':{'QueryStringBehavior':'none'}})
    else:
        created=api.create_response_headers_policy(ResponseHeadersPolicyConfig={'Name':'response','CustomHeadersConfig':{'Quantity':1,'Items':[{'Header':'X-Test','Value':'yes','Override':True}]}})
    policy_id=created[shape]['Id'];listing=getattr(api,'list_distributions_by_'+kind+'_policy_id')
    assert listing(**{field:policy_id})['DistributionIdList']['Quantity']==0
    ids=[]
    for i in range(4):
        cfg=config(str(i));behavior=cfg['DefaultCacheBehavior']
        if kind=='cache': behavior.pop('ForwardedValues');behavior.pop('MinTTL')
        elif kind=='origin_request':
            behavior.pop('ForwardedValues');behavior.pop('MinTTL');behavior['CachePolicyId']='4135ea2d-6df8-44a3-9df3-4b5a84be39ad'
        if i in [0,2]: behavior[field]=policy_id
        if i in [1,2]:
            ordered=copy.deepcopy(behavior);ordered[field]=policy_id;ordered['PathPattern']='/assets/*'
            cfg['CacheBehaviors']={'Quantity':1,'Items':[ordered]}
        # Unmatched distributions still require a valid caching mode.
        if kind=='cache' and field not in behavior:
            behavior['CachePolicyId']='4135ea2d-6df8-44a3-9df3-4b5a84be39ad'
        item=api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        if i!=3: ids.append(item)
    rows=[];marker=''
    for _ in range(5):
        page=listing(**{field:policy_id},Marker=marker,MaxItems='1')['DistributionIdList']
        assert page['Quantity']==len(page.get('Items',[]))==1
        rows+=page['Items']
        if not page['IsTruncated']:break
        marker=page['NextMarker']
    assert rows==sorted(ids)
    assert 'Items' not in listing(**{field:policy_id},Marker=rows[-1])['DistributionIdList']
    failure('InvalidArgument',listing,**{field:policy_id},Marker='unknown')
    failure('InvalidArgument',listing,**{field:policy_id},MaxItems='0')
    failure(missing,listing,**{field:'missing'})
    other=getattr(client(endpoint,key='222222222222'),'list_distributions_by_'+kind+'_policy_id')
    failure(missing,other,**{field:policy_id})
    assert getattr(client(endpoint,region='eu-west-1'),'list_distributions_by_'+kind+'_policy_id')(**{field:policy_id})['DistributionIdList']['Items']==rows
    process.kill();process.wait(timeout=10);emulator()
    assert listing(**{field:policy_id})['DistributionIdList']['Items']==rows
    # Remove a reference through normal update and verify no stale reverse index exists.
    current=api.get_distribution_config(Id=ids[0]);cfg=current['DistributionConfig']
    cfg['DefaultCacheBehavior'].pop(field)
    if kind=='cache':cfg['DefaultCacheBehavior']['CachePolicyId']='4135ea2d-6df8-44a3-9df3-4b5a84be39ad'
    api.update_distribution(Id=ids[0],IfMatch=current['ETag'],DistributionConfig=cfg)
    assert set(listing(**{field:policy_id})['DistributionIdList']['Items'])==set(ids[1:])
    current=api.get_distribution_config(Id=ids[1]);current['DistributionConfig']['Enabled']=False
    changed=api.update_distribution(Id=ids[1],IfMatch=current['ETag'],DistributionConfig=current['DistributionConfig'])
    api.delete_distribution(Id=ids[1],IfMatch=changed['ETag'])
    assert listing(**{field:policy_id})['DistributionIdList']['Items']==[ids[2]]


def test_managed_policy_lookup_is_scoped_and_empty_lists_are_valid(emulator):
    _,endpoint,_=emulator();api=client(endpoint)
    pid='4135ea2d-6df8-44a3-9df3-4b5a84be39ad'
    cfg=config();cfg['DefaultCacheBehavior'].pop('ForwardedValues');cfg['DefaultCacheBehavior'].pop('MinTTL');cfg['DefaultCacheBehavior']['CachePolicyId']=pid
    identifier=api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
    assert api.list_distributions_by_cache_policy_id(CachePolicyId=pid)['DistributionIdList']['Items']==[identifier]
    assert client(endpoint,key='222222222222').list_distributions_by_cache_policy_id(CachePolicyId=pid)['DistributionIdList']['Quantity']==0
    china=client(endpoint,region='cn-north-1')
    china.meta.events.register('before-sign.cloudfront',lambda request,**kw:request.context.update(signing={'region':'cn-north-1'}))
    assert china.list_distributions_by_cache_policy_id(CachePolicyId=pid)['DistributionIdList']['Quantity']==0


def test_anycast_existing_binding_reverse_lookup_uses_distribution_summaries(emulator):
    _,endpoint,_=emulator();api=client(endpoint);ids=[]
    primary, other = [api.create_anycast_ip_list(Name=name, IpCount=3)['AnycastIpList']['Id']
                      for name in ['local-anycast','other-anycast']]
    for i in range(3):
        cfg=config(str(i));cfg['AnycastIpListId']=primary if i<2 else other
        identifier=api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        if i<2:ids.append(identifier)
    first=api.list_distributions_by_anycast_ip_list_id(AnycastIpListId=primary,MaxItems='1')['DistributionList']
    assert first['IsTruncated'] and first['Quantity']==1 and first['Items'][0]['Id']==min(ids)
    assert first['Items'][0]['AnycastIpListId']==primary and 'DefaultCacheBehavior' in first['Items'][0]
    last=api.list_distributions_by_anycast_ip_list_id(AnycastIpListId=primary,Marker=first['NextMarker'])['DistributionList']
    assert not last['IsTruncated'] and last['Items'][0]['Id']==max(ids)
    failure('EntityNotFound',api.list_distributions_by_anycast_ip_list_id,AnycastIpListId='missing')
    failure('EntityNotFound',client(endpoint,key='222222222222').list_distributions_by_anycast_ip_list_id,AnycastIpListId=primary)
    failure('InvalidArgument',api.list_distributions_by_anycast_ip_list_id,AnycastIpListId=primary,MaxItems='0')
