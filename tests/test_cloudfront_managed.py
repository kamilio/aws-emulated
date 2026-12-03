import copy
import json
import sqlite3

import pytest
import requests

from test_cloudfront import cache_policy, client, config, failure, origin
from test_logs_cli import cli


@pytest.mark.parametrize('kind,name,count', [('cache','CachePolicy',7),('origin_request','OriginRequestPolicy',8),('response_headers','ResponseHeadersPolicy',5)])
def test_managed_catalog_pagination_scope_immutability_and_restart(emulator,kind,name,count):
    process,endpoint,database=emulator();api=client(endpoint)
    listing=getattr(api,'list_'+kind+'_policies');read=getattr(api,'get_'+kind+'_policy')
    rows=[];marker=''
    while True:
        page=listing(Type='managed',MaxItems='2',Marker=marker)[name+'List']
        assert page['Quantity']==len(page.get('Items',[]))
        rows+=page.get('Items',[]);marker=page.get('NextMarker')
        if not marker:break
    assert len(rows)==count and len({row[name]['Id'] for row in rows})==count
    cli_rows=json.loads(cli(endpoint,'cloudfront','list-'+kind.replace('_','-')+'-policies','--type','managed'))[name+'List']['Items']
    assert {row[name]['Id'] for row in cli_rows}=={row[name]['Id'] for row in rows}
    for row in rows:
        assert row['Type']=='managed'
        policy=row[name];result=read(Id=policy['Id'])
        assert result[name]==policy
        assert getattr(client(endpoint,key='222222222222',region='cn-north-1'),'get_'+kind+'_policy')(Id=policy['Id'])[name]==policy
        configured=getattr(api,'get_'+kind+'_policy_config')(Id=policy['Id'])
        assert configured[name+'Config']==policy[name+'Config']
        failure(name+'AlreadyExists',getattr(api,'create_'+kind+'_policy'),**{name+'Config':policy[name+'Config']})
        failure('IllegalUpdate',getattr(api,'update_'+kind+'_policy'),Id=policy['Id'],IfMatch=result['ETag'],**{name+'Config':policy[name+'Config']})
        failure('IllegalDelete',getattr(api,'delete_'+kind+'_policy'),Id=policy['Id'],IfMatch=result['ETag'])
    assert listing(Type='custom')[name+'List']['Quantity']==0
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM cloudfront_policies').fetchone()[0]==0
    if kind=='cache':
        own=cache_policy(api,'account-policy')['CachePolicy']['Id']
        all_rows=listing()[name+'List']['Items']
        assert len(all_rows)==count+1
        assert next(row['Type'] for row in all_rows if row[name]['Id']==own)=='custom'
        assert client(endpoint,key='222222222222').list_cache_policies()['CachePolicyList']['Quantity']==count
    first=read(Id=rows[0][name]['Id'])
    process.kill();process.wait(timeout=10);emulator()
    reread=read(Id=rows[0][name]['Id'])
    assert reread[name]==first[name] and reread['ETag']==first['ETag']


def test_managed_policies_control_real_origin_requests_and_responses(emulator,origin):
    port,seen=origin;process,endpoint,_=emulator();api=client(endpoint)
    c=config(port=port);behavior=c['DefaultCacheBehavior'];behavior.pop('ForwardedValues')
    behavior['AllowedMethods']={'Quantity':3,'Items':['GET','HEAD','OPTIONS']}
    behavior.update(CachePolicyId='658327ea-f89d-4fab-a63d-7e88639e58f6',OriginRequestPolicyId='b689b0a8-53d0-40ab-baf2-68738e2966ac',ResponseHeadersPolicyId='eaab4381-ed33-4a86-88ca-d9558dc6cd63')
    created=api.create_distribution(DistributionConfig=c);identifier=created['Distribution']['Id'];target=endpoint+'/_cloudfront/'+identifier
    def traffic():
        response=requests.get(target+'/asset?keep=1&keep=2',headers={'Host':'viewer.test','Authorization':'Bearer local','X-Application':'forward','Cookie':'session=local','Accept-Encoding':'gzip, br','Origin':'https://app.test'},timeout=10)
        assert response.status_code==200 and response.content==b'origin\x00\xff/asset?keep=1&keep=2'
        sent={k.lower():v for k,v in seen[-1][2].items()}
        assert sent['host']=='127.0.0.1:'+str(port)
        assert sent['authorization']=='Bearer local' and sent['cookie']=='session=local' and sent['x-application']=='forward'
        assert sent['accept-encoding']=='br,gzip'
        for header,value in {'X-Content-Type-Options':'nosniff','X-Frame-Options':'SAMEORIGIN','Referrer-Policy':'strict-origin-when-cross-origin','Strict-Transport-Security':'max-age=31536000','X-XSS-Protection':'1; mode=block','Access-Control-Allow-Origin':'*'}.items():
            assert response.headers[header]==value
        assert 'Access-Control-Allow-Methods' not in response.headers and 'Access-Control-Expose-Headers' not in response.headers
        response=requests.options(target+'/asset',headers={'Origin':'https://app.test','Access-Control-Request-Method':'GET'},timeout=10)
        assert response.status_code==200 and response.headers['Access-Control-Expose-Headers']=='*'
        assert set(response.headers['Access-Control-Allow-Methods'].replace(' ','').split(','))=={'GET','HEAD','PUT','POST','PATCH','DELETE','OPTIONS'}
        assert 'Access-Control-Allow-Headers' not in response.headers
        response=requests.get(target+'/asset',timeout=10)
        assert 'Access-Control-Allow-Origin' not in response.headers
        response=requests.options(target+'/managed-origin-headers',headers={'Origin':'https://app.test','Access-Control-Request-Method':'GET'},timeout=10)
        assert response.headers['Access-Control-Allow-Origin']=='https://backend.test'
        assert 'Access-Control-Allow-Methods' not in response.headers
        assert response.headers['X-Frame-Options']=='DENY' and response.headers['X-Content-Type-Options']=='nosniff'
    traffic();process.kill();process.wait(timeout=10);emulator();traffic()
    c=api.get_distribution_config(Id=identifier)
    updated=copy.deepcopy(c['DistributionConfig']);b=updated['DefaultCacheBehavior']
    b['CachePolicyId']='4135ea2d-6df8-44a3-9df3-4b5a84be39ad';b['OriginRequestPolicyId']='59781a5b-3903-41f3-afcb-af62929ccde1';b['ResponseHeadersPolicyId']='60669652-455b-4ae9-85a4-c4c02393f86c'
    api.update_distribution(Id=identifier,IfMatch=c['ETag'],DistributionConfig=updated)
    response=requests.get(target+'/asset?drop=1',headers={'Origin':'https://app.test','Authorization':'Bearer drop','Cookie':'drop=1','X-Application':'drop'},timeout=10)
    assert response.content==b'origin\x00\xff/asset'
    sent={k.lower():v for k,v in seen[-1][2].items()}
    assert sent['origin']=='https://app.test' and all(k not in sent for k in ['authorization','cookie','x-application'])
    assert response.headers['Access-Control-Allow-Origin']=='*'
    assert all(k not in response.headers for k in ['X-Frame-Options','Access-Control-Allow-Methods','Access-Control-Allow-Headers','Access-Control-Expose-Headers'])


@pytest.mark.parametrize('policy_id',['216adef6-5c7f-47e4-b989-5492eafa07d3','33f36d7e-f396-46d9-90e0-52428a34d9dc','b689b0a8-53d0-40ab-baf2-68738e2966ac','775133bc-15f2-49f9-abea-afb2e0bf67d2'])
def test_managed_s3_origin_query_restrictions_preserve_custom_policy_behavior(emulator,policy_id):
    import os
    from test_cloudfront_s3 import s3, oac, distribution, grant, policy, url
    binary=os.environ.get('AWS_MOCK_CLOUDFRONT_S3_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_CLOUDFRONT_S3_BINARY')
    _,endpoint,_=emulator(executable=binary);api=client(endpoint);objects=s3(endpoint)
    objects.create_bucket(Bucket='managed-assets');objects.put_object(Bucket='managed-assets',Key='index.html',Body=b'asset',ContentType='text/plain')
    access=oac(api);created=distribution(api,'managed-assets',access=access['OriginAccessControl']['Id'])
    policy(objects,'managed-assets',grant('managed-assets',{'Service':'cloudfront.amazonaws.com'},created['Distribution']['ARN']))
    c=created['Distribution']['DistributionConfig'];b=c['DefaultCacheBehavior'];b.pop('ForwardedValues')
    b.update(CachePolicyId='4135ea2d-6df8-44a3-9df3-4b5a84be39ad',OriginRequestPolicyId=policy_id)
    changed=api.update_distribution(Id=created['Distribution']['Id'],IfMatch=created['ETag'],DistributionConfig=c)
    target=url(endpoint,created)+'?response-content-type=application%2Fcustom&response-content-disposition=attachment&response-content-encoding=identity&response-cache-control=no-store'
    response=requests.get(target,timeout=10)
    assert response.content==b'asset' and response.headers['Content-Type']=='text/plain'
    assert 'Content-Disposition' not in response.headers and 'Content-Encoding' not in response.headers
    assert response.headers['Cache-Control']=='no-store'
    custom=api.create_origin_request_policy(OriginRequestPolicyConfig={'Name':'all-custom','HeadersConfig':{'HeaderBehavior':'none'},'CookiesConfig':{'CookieBehavior':'none'},'QueryStringsConfig':{'QueryStringBehavior':'all'}})
    b['OriginRequestPolicyId']=custom['OriginRequestPolicy']['Id']
    api.update_distribution(Id=created['Distribution']['Id'],IfMatch=changed['ETag'],DistributionConfig=c)
    response=requests.get(target,timeout=10)
    assert response.content==b'asset' and response.headers['Content-Type']=='application/custom'
    assert response.headers['Content-Disposition']=='attachment' and response.headers['Content-Encoding']=='identity'
