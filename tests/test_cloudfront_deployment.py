"""Continuous deployment with real local origins and isolated origin configurations."""
import copy
import requests
from test_cloudfront import client, config, failure
from test_cloudfront_failover import backend


def policy(domain, traffic=None):
    return {'StagingDistributionDnsNames':{'Quantity':1,'Items':[domain]},'Enabled':True,'TrafficConfig':traffic or {'Type':'SingleHeader','SingleHeaderConfig':{'Header':'aws-cf-cd-test','Value':'stage'}}}


def update(api, identifier, **fields):
    current=api.get_distribution_config(Id=identifier)
    current['DistributionConfig'].update(fields)
    return api.update_distribution(Id=identifier,IfMatch=current['ETag'],DistributionConfig=current['DistributionConfig'])


def test_continuous_deployment_routing_cache_promotion_restart_and_lifecycle(emulator):
    with backend('primary') as primary,backend('staging') as staging:
        process,url,_=emulator();api=client(url)
        cfg=config(port=primary[0]);cfg['DefaultCacheBehavior'].update(DefaultTTL=300,MaxTTL=300)
        primary[1]['*']={'headers':{'Cache-Control':'max-age=300'}}
        staging[1]['*']={'headers':{'Cache-Control':'max-age=300'}}
        original=api.create_distribution(DistributionConfig=cfg);identifier=original['Distribution']['Id']
        failure('InvalidIfMatchVersion',api.copy_distribution,PrimaryDistributionId=identifier,Staging=True,IfMatch='stale',CallerReference='stage')
        copied=api.copy_distribution(PrimaryDistributionId=identifier,Staging=True,IfMatch=original['ETag'],CallerReference='stage')
        stage=copied['Distribution'];sid=stage['Id']
        assert stage['DistributionConfig']['Staging'] and stage['DistributionConfig']['Aliases']['Quantity']==0
        failure('StagingDistributionInUse',api.copy_distribution,PrimaryDistributionId=identifier,Staging=True,IfMatch=original['ETag'],CallerReference='again')
        origins=copy.deepcopy(stage['DistributionConfig']['Origins']);origins['Items'][0]['CustomOriginConfig']['HTTPPort']=staging[0]
        behavior=copy.deepcopy(stage['DistributionConfig']['DefaultCacheBehavior'])
        behavior['ForwardedValues']={'QueryString':False,'Cookies':{'Forward':'none'}}
        update(api,sid,Origins=origins,DefaultCacheBehavior=behavior)
        created=api.create_continuous_deployment_policy(ContinuousDeploymentPolicyConfig=policy(stage['DomainName']));pid=created['ContinuousDeploymentPolicy']['Id']
        assert api.get_continuous_deployment_policy_config(Id=pid)['ContinuousDeploymentPolicyConfig']['TrafficConfig']['Type']=='SingleHeader'
        update(api,identifier,ContinuousDeploymentPolicyId=pid)
        headers={'Host':original['Distribution']['DomainName']}
        def get(staged=False,path='/asset'):
            return requests.get(url+path,headers={**headers,**({'aws-cf-cd-test':'stage'} if staged else {})},timeout=10)
        for index in range(3):
            response=get();stage_response=get(True)
            assert response.text=='primary/asset'
            assert stage_response.text=='staging/asset'
            expected='Miss from cloudfront' if index==0 else 'Hit from cloudfront'
            assert response.headers['X-Cache']==stage_response.headers['X-Cache']==expected
        assert len(primary[2])==1 and len(staging[2])==1
        assert requests.get(url+'/asset',headers={'Host':stage['DomainName']},timeout=10).status_code==403
        primary[1]['/forward?token=one']={'headers':{'Vary':'Cookie'}}
        staging[1]['/forward']={'headers':{'Vary':'Accept-Encoding'}}
        response=requests.get(url+'/forward?token=one',headers={**headers,'Cookie':'viewer=one'},timeout=10)
        stage_response=requests.get(url+'/forward?token=one',headers={**headers,'Cookie':'viewer=one','aws-cf-cd-test':'stage'},timeout=10)
        assert response.headers['Vary']=='Cookie' and stage_response.headers['Vary']=='Accept-Encoding'
        assert primary[2][-1][1]=='/forward?token=one' and primary[2][-1][2]['cookie']=='viewer=one'
        assert staging[2][-1][1]=='/forward' and 'cookie' not in staging[2][-1][2]
        failure('ContinuousDeploymentPolicyInUse',api.delete_continuous_deployment_policy,Id=pid,IfMatch=created['ETag'])
        failure('NoSuchContinuousDeploymentPolicy',client(url,key='111111111111').get_continuous_deployment_policy,Id=pid)
        process.kill();process.wait(timeout=10);emulator()
        response=get(True)
        assert response.text=='staging/asset' and response.headers['X-Cache']=='Miss from cloudfront'
        response=get()
        assert response.text=='primary/asset' and response.headers['X-Cache']=='Miss from cloudfront'
        assert len(primary[2])==3 and len(staging[2])==3
        primary_version=api.get_distribution(Id=identifier)['ETag'];stage_version=api.get_distribution(Id=sid)['ETag']
        failure('InvalidIfMatchVersion',api.update_distribution_with_staging_config,Id=identifier,StagingDistributionId=sid,IfMatch=primary_version)
        promoted=api.update_distribution_with_staging_config(Id=identifier,StagingDistributionId=sid,IfMatch=primary_version+', '+stage_version)
        assert not promoted['Distribution']['DistributionConfig']['Staging']
        assert promoted['Distribution']['DistributionConfig']['CallerReference']==cfg['CallerReference']
        assert not api.get_continuous_deployment_policy(Id=pid)['ContinuousDeploymentPolicy']['ContinuousDeploymentPolicyConfig']['Enabled']
        response=get()
        assert response.text=='staging/asset' and response.headers['X-Cache']=='Miss from cloudfront'
        assert get().headers['X-Cache']=='Hit from cloudfront'
        assert len(primary[2])==3 and len(staging[2])==4
        assert get(path='/promoted').text=='staging/promoted'
        update(api,identifier,ContinuousDeploymentPolicyId='')
        latest=api.get_continuous_deployment_policy(Id=pid)
        api.delete_continuous_deployment_policy(Id=pid,IfMatch=latest['ETag'])
        disabled=update(api,sid,Enabled=False);api.delete_distribution(Id=sid,IfMatch=disabled['ETag'])
        assert api.list_continuous_deployment_policies()['ContinuousDeploymentPolicyList']['Quantity']==0


def test_policy_weight_validation_pagination_and_atomic_updates(emulator):
    with backend('primary') as primary,backend('staging') as staging:
        _,url,_=emulator();api=client(url)
        doc=api.create_distribution(DistributionConfig=config(port=primary[0]));identifier=doc['Distribution']['Id']
        stage=api.copy_distribution(PrimaryDistributionId=identifier,Staging=True,IfMatch=doc['ETag'],CallerReference='stage')['Distribution']
        origins=copy.deepcopy(stage['DistributionConfig']['Origins']);origins['Items'][0]['CustomOriginConfig']['HTTPPort']=staging[0];update(api,stage['Id'],Origins=origins)
        cfg=policy(stage['DomainName'],{'Type':'SingleWeight','SingleWeightConfig':{'Weight':0.15}})
        created=api.create_continuous_deployment_policy(ContinuousDeploymentPolicyConfig=cfg);pid=created['ContinuousDeploymentPolicy']['Id']
        for weight in [-0.1,0.16]:
            bad=copy.deepcopy(cfg);bad['TrafficConfig']['SingleWeightConfig']['Weight']=weight
            failure('InvalidArgument',api.update_continuous_deployment_policy,Id=pid,IfMatch=created['ETag'],ContinuousDeploymentPolicyConfig=bad)
        bad=copy.deepcopy(cfg);bad['TrafficConfig']['SingleWeightConfig']['SessionStickinessConfig']={'IdleTTL':601,'MaximumTTL':300}
        failure('InvalidArgument',api.update_continuous_deployment_policy,Id=pid,IfMatch=created['ETag'],ContinuousDeploymentPolicyConfig=bad)
        assert api.get_continuous_deployment_policy(Id=pid)['ETag']==created['ETag']
        update(api,identifier,ContinuousDeploymentPolicyId=pid)
        failure('StagingDistributionInUse',api.create_continuous_deployment_policy,ContinuousDeploymentPolicyConfig=cfg)
        for i in range(2):
            other=api.create_distribution(DistributionConfig=config(reference='other'+str(i),port=primary[0]))
            other_stage=api.copy_distribution(PrimaryDistributionId=other['Distribution']['Id'],Staging=True,IfMatch=other['ETag'],CallerReference='other-stage'+str(i))['Distribution']
            failure('InvalidArgument',api.update_continuous_deployment_policy,Id=pid,IfMatch=created['ETag'],ContinuousDeploymentPolicyConfig=policy(other_stage['DomainName']))
            api.create_continuous_deployment_policy(ContinuousDeploymentPolicyConfig=policy(other_stage['DomainName']))
        first=api.list_continuous_deployment_policies(MaxItems='1')['ContinuousDeploymentPolicyList']
        assert first['Quantity']==3 and len(first['Items'])==1
        second=api.list_continuous_deployment_policies(MaxItems='1',Marker=first['NextMarker'])['ContinuousDeploymentPolicyList']
        assert second['Items']!=first['Items']
        update(api,identifier,ContinuousDeploymentPolicyId=pid)
        headers={'Host':doc['Distribution']['DomainName']}
        responses=[requests.get(url+'/weighted?i='+str(i),headers=headers,timeout=5).text for i in range(120)]
        assert any(body.startswith('primary') for body in responses) and any(body.startswith('staging') for body in responses)
        cfg['TrafficConfig']['SingleWeightConfig']['Weight']=0
        api.update_continuous_deployment_policy(Id=pid,IfMatch=created['ETag'],ContinuousDeploymentPolicyConfig=cfg)
        assert all(requests.get(url+'/zero',headers=headers,timeout=5).text.startswith('primary') for _ in range(5))


def test_weighted_sessions_stick_expire_restart_and_preserve_origin_cookies(emulator):
    import sqlite3
    import time
    with backend('primary') as primary,backend('staging') as staging:
        process,url,db=emulator();api=client(url)
        doc=api.create_distribution(DistributionConfig=config(port=primary[0]));identifier=doc['Distribution']['Id']
        stage=api.copy_distribution(PrimaryDistributionId=identifier,Staging=True,IfMatch=doc['ETag'],CallerReference='sticky')['Distribution']
        origins=copy.deepcopy(stage['DistributionConfig']['Origins']);origins['Items'][0]['CustomOriginConfig']['HTTPPort']=staging[0];update(api,stage['Id'],Origins=origins)
        cfg=policy(stage['DomainName'],{'Type':'SingleWeight','SingleWeightConfig':{'Weight':0.15,'SessionStickinessConfig':{'IdleTTL':300,'MaximumTTL':600}}})
        created=api.create_continuous_deployment_policy(ContinuousDeploymentPolicyConfig=cfg);pid=created['ContinuousDeploymentPolicy']['Id'];update(api,identifier,ContinuousDeploymentPolicyId=pid)
        headers={'Host':doc['Distribution']['DomainName']}
        sessions={}
        for _ in range(120):
            session=requests.Session();response=session.get(url+'/session',headers=headers,timeout=5)
            sessions.setdefault(response.text.split('/')[0],session)
            if len(sessions)==2:break
        assert set(sessions)=={'primary','staging'}
        tokens={label:session.cookies.get('aws-cf-cd-id') for label,session in sessions.items()}
        for label,session in sessions.items():
            for _ in range(6):
                response=session.get(url+'/session',headers=headers,timeout=5)
                assert response.text.startswith(label)
                assert session.cookies.get('aws-cf-cd-id')==tokens[label]
                assert response.headers['Cache-Control']=='private, no-store'
        assert all('aws-cf-cd-id' not in row[2].get('cookie','') for origin in [primary,staging] for row in origin[2])
        primary[1]['/cookies']={'headers':{'Set-Cookie':'application=kept; Path=/'}}
        response=sessions['primary'].get(url+'/cookies',headers=headers,timeout=5)
        assert sessions['primary'].cookies.get('application')=='kept'
        assert len(response.raw.headers.getlist('Set-Cookie'))==2
        primary[1]['/forged']={'headers':{'Set-Cookie':'aws-cf-cd-id=origin-forgery; Path=/'}}
        sessions['primary'].get(url+'/forged',headers=headers,timeout=5)
        assert sessions['primary'].cookies.get('aws-cf-cd-id')==tokens['primary']
        process.kill();process.wait(timeout=10);emulator()
        assert sessions['staging'].get(url+'/restart',headers=headers,timeout=5).text.startswith('staging')
        # Simulate time passing in persisted sessions; avoid a five minute test sleep.
        now=int(time.time())
        with sqlite3.connect(db) as connection:
            connection.execute('UPDATE cloudfront_deployment_sessions SET last_seen=? WHERE token=?',(now-301,tokens['primary']))
            connection.execute('UPDATE cloudfront_deployment_sessions SET created=?,last_seen=? WHERE token=?',(now-601,now,tokens['staging']))
        for label,session in sessions.items():
            session.get(url+'/expired',headers=headers,timeout=5)
            assert session.cookies.get('aws-cf-cd-id')!=tokens[label]
        unknown=requests.get(url+'/unknown',headers={**headers,'Cookie':'aws-cf-cd-id=unknown'},timeout=5)
        assert 'aws-cf-cd-id=unknown' not in unknown.headers['Set-Cookie']
        cfg['TrafficConfig']['SingleWeightConfig']['Weight']=0
        api.update_continuous_deployment_policy(Id=pid,IfMatch=created['ETag'],ContinuousDeploymentPolicyConfig=cfg)
        with sqlite3.connect(db) as connection:assert connection.execute('SELECT COUNT(*) FROM cloudfront_deployment_sessions').fetchone()[0]==0
        assert sessions['staging'].get(url+'/reset',headers=headers,timeout=5).text.startswith('primary')
