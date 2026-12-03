"""Distribution admission retains certificate ownership across independent processes."""
import json
import os
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests
from botocore.exceptions import ClientError

from test_acm import certificate, material
from test_cloudfront import client, config, failure
from test_cloudfront_certificate_owners import internal
from test_discovered_logs import services, until
from test_iam_certificates import upload
from test_service_discovery import publish
from test_sns import client as aws


def viewer(service,identity):
    return {('ACMCertificateArn' if service=='acm' else 'IAMCertificateId'):identity,
            'MinimumProtocolVersion':'TLSv1.2_2021','SSLSupportMethod':'sni-only'}


def provision(endpoint,service):
    api=aws(endpoint,service)
    if service=='acm':
        identity=api.import_certificate(**material(certificate()))['CertificateArn']
        delete=lambda:api.delete_certificate(CertificateArn=identity)
    else:
        identity=upload(api)['ServerCertificateMetadata']['ServerCertificateId']
        delete=lambda:api.delete_server_certificate(ServerCertificateName='application')
    return api,identity,delete


def references(database,where="state='bound'"):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT count(*) FROM cloudfront_certificates WHERE '+where).fetchone()[0]


def update(api,identifier,**changes):
    current=api.get_distribution_config(Id=identifier)
    current['DistributionConfig'].update(changes)
    return api.update_distribution(Id=identifier,IfMatch=current['ETag'],DistributionConfig=current['DistributionConfig'])


@pytest.mark.parametrize('service',['acm','iam'])
def test_independent_certificate_lifecycle_restart_and_no_private_keys(services,service):
    owner,endpoint,owner_db=services(service)
    cert,identity,delete=provision(endpoint,service)
    process,front,database=services('cloudfront');api=client(front)
    cfg=config();cfg['ViewerCertificate']=viewer(service,identity)
    created=api.create_distribution_with_tags(DistributionConfigWithTags={'DistributionConfig':cfg,'Tags':{'Items':[{'Key':'env','Value':'test'}]}})
    doc=created['Distribution'];identifier=doc['Id']
    assert doc['DistributionConfig']['ViewerCertificate']==cfg['ViewerCertificate']
    assert references(database)==1
    with pytest.raises(ClientError):delete()
    if service=='acm':
        assert cert.describe_certificate(CertificateArn=identity)['Certificate']['InUseBy']==[doc['ARN']]
    else:
        cert.update_server_certificate(ServerCertificateName='application',NewServerCertificateName='renamed',NewPath='/renamed/')
        upload(cert)
        delete=lambda:cert.delete_server_certificate(ServerCertificateName='renamed')
    process.kill();process.wait(timeout=10);services('cloudfront')
    owner.kill();owner.wait(timeout=10);services(service)
    with pytest.raises(ClientError):delete()
    changed=update(api,identifier,Comment='after restart')
    assert changed['Distribution']['DistributionConfig']['ViewerCertificate']==cfg['ViewerCertificate']
    assert references(database)==1
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('iam_resources','acm_certificates')").fetchall()
        dump='\n'.join(db.iterdump())
        with sqlite3.connect(owner_db) as owner_state:
            query="SELECT json_extract(material,'$.PrivateKey') FROM acm_certificates" if service=='acm' else "SELECT json_extract(document,'$.Material.PrivateKey') FROM iam_resources WHERE kind='ServerCertificate'"
            private_keys=[row[0] for row in owner_state.execute(query)]
        assert private_keys and all(json.dumps(key)[1:-1] not in dump for key in private_keys)
        assert 'PRIVATE KEY' not in str(db.execute('SELECT * FROM cloudfront_certificates').fetchall())
    default={'CloudFrontDefaultCertificate':True,'MinimumProtocolVersion':'TLSv1.3_2025'}
    changed=update(api,identifier,ViewerCertificate=default,Enabled=False)
    assert changed['Distribution']['DistributionConfig']['ViewerCertificate']['MinimumProtocolVersion']=='TLSv1'
    delete() # Successful detach has already released the old owner's reference.
    assert references(database,'1=1')==0
    api.delete_distribution(Id=identifier,IfMatch=changed['ETag'])


@pytest.mark.parametrize('service',['acm','iam'])
def test_rejected_admission_and_source_write_do_not_leave_references(services,service):
    _,endpoint,owner_db=services(service);cert,identity,delete=provision(endpoint,service)
    _,front,database=services('cloudfront');api=client(front)
    cfg=config();cfg['ViewerCertificate']=viewer(service,identity)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_distribution BEFORE INSERT ON cloudfront_distributions BEGIN SELECT RAISE(FAIL,'distribution checkpoint'); END")
    with pytest.raises(ClientError):api.create_distribution(DistributionConfig=cfg)
    assert references(database,'1=1')==0
    delete()
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_distribution')
        assert db.execute('SELECT count(*) FROM cloudfront_distributions').fetchone()==(0,)
    failure('InvalidViewerCertificate',api.create_distribution,DistributionConfig=cfg)
    assert references(database,'1=1')==0


@pytest.mark.parametrize('certificate,code',[
    ({'ACMCertificateArn':'missing','IAMCertificateId':'missing'},'InvalidViewerCertificate'),
    ({'ACMCertificateArn':'missing','CloudFrontDefaultCertificate':True},'InvalidViewerCertificate'),
    ({'IAMCertificateId':'missing'},'InvalidViewerCertificate'),
    ({'CloudFrontDefaultCertificate':True,'MinimumProtocolVersion':'SSLv9'},'InvalidMinimumProtocolVersion'),
    ({'CloudFrontDefaultCertificate':True,'SSLSupportMethod':'unknown'},'InvalidArgument'),
    ({'CloudFrontDefaultCertificate':True,'MinimumProtocolVersion':' TLSv1.3_2025'},'InvalidMinimumProtocolVersion'),
    ({'CloudFrontDefaultCertificate':True,'SSLSupportMethod':' sni-only '},'InvalidArgument'),
    ({'IAMCertificateId':'missing','MinimumProtocolVersion':'SSLv3','SSLSupportMethod':'sni-only'},'InvalidProtocolSettings'),
    (viewer('acm','arn:aws:acm:eu-west-1:000000000000:certificate/missing'),'InvalidViewerCertificate'),
    (viewer('acm','arn:aws:acm:us-east-1:111111111111:certificate/missing'),'InvalidViewerCertificate'),
    (viewer('acm','arn:aws:iam::000000000000:server-certificate/missing'),'InvalidViewerCertificate'),
])
def test_certificate_settings_reject_before_owner_lookup(services,certificate,code):
    _,front,database=services('cloudfront');api=client(front)
    cfg=config();cfg['ViewerCertificate']=certificate
    failure(code,api.create_distribution,DistributionConfig=cfg)
    assert references(database,'1=1')==0
    created=api.create_distribution(DistributionConfig=config())
    failure('InvalidMinimumProtocolVersion' if code=='InvalidProtocolSettings' else code,api.update_distribution,
            Id=created['Distribution']['Id'],IfMatch=created['ETag'],DistributionConfig=cfg)
    assert api.get_distribution(Id=created['Distribution']['Id'])['ETag']==created['ETag']


@pytest.mark.parametrize('service',['acm','iam'])
def test_owner_outage_keeps_previous_config_and_deletion_cleanup_survives_restart(services,service):
    owner,endpoint,_=services(service);cert,identity,delete=provision(endpoint,service)
    process,front,database=services('cloudfront');api=client(front)
    cfg=config();cfg.update(ViewerCertificate=viewer(service,identity),Enabled=False)
    created=api.create_distribution(DistributionConfig=cfg);identifier=created['Distribution']['Id']
    owner.kill();owner.wait(timeout=10)
    with pytest.raises(ClientError):update(api,identifier,Comment='must not commit')
    assert api.get_distribution(Id=identifier)['ETag']==created['ETag']
    api.delete_distribution(Id=identifier,IfMatch=created['ETag'])
    assert references(database)==0 and references(database,"state='release'")>=1
    process.kill();process.wait(timeout=10);services('cloudfront');services(service)
    until(lambda:references(database,'1=1')==0)
    delete()


@contextmanager
def delayed(services,tmp_path,service):
    accepted,release=threading.Event(),threading.Event();calls=[]
    destination=services.endpoints[service]
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            data=self.rfile.read(int(self.headers['content-length']))
            response=requests.post(destination,data=data,headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length']},timeout=8)
            if self.headers.get('x-amz-target','').endswith('AcquireListenerCertificates'):
                calls.append(json.loads(data));accepted.set();release.wait(10)
            try:
                self.send_response(response.status_code);self.send_header('content-length',str(len(response.content)))
                self.end_headers();self.wfile.write(response.content)
            except (BrokenPipeError,ConnectionResetError):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(tmp_path,dict(services.endpoints,**{service:f'http://127.0.0.1:{server.server_port}'}))
    try:yield accepted,release,calls
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5)
        publish(tmp_path,services.endpoints)


@pytest.mark.parametrize('service',['acm','iam'])
def test_concurrent_change_rechecks_etag_and_retains_old_certificate(services,tmp_path,service):
    _,endpoint,_=services(service);cert,identity,delete=provision(endpoint,service)
    _,front,database=services('cloudfront');api=client(front)
    created=api.create_distribution(DistributionConfig=config());identifier=created['Distribution']['Id']
    cfg=created['Distribution']['DistributionConfig'];cfg['ViewerCertificate']=viewer(service,identity)
    with delayed(services,tmp_path,service) as (accepted,release,calls),ThreadPoolExecutor() as pool:
        pending=pool.submit(api.update_distribution,Id=identifier,IfMatch=created['ETag'],DistributionConfig=cfg)
        assert accepted.wait(3)
        with pytest.raises(ClientError):delete()
        # The cleanup worker must not release an acquisition still in progress.
        assert references(database,"state='preparing'")==1
        changed=update(api,identifier,Comment='concurrent change')
        with pytest.raises(ClientError):delete()
        release.set()
        with pytest.raises(ClientError,match='InvalidIfMatchVersion'):pending.result(timeout=8)
    assert api.get_distribution(Id=identifier)['ETag']==changed['ETag']
    until(lambda:references(database,'1=1')==0);delete()


@pytest.mark.parametrize('service',['acm','iam'])
@pytest.mark.parametrize('crash',[False,True])
def test_lost_reply_and_crash_release_pending_acquisition(services,tmp_path,service,crash):
    _,endpoint,_=services(service);_,identity,delete=provision(endpoint,service)
    process,front,database=services('cloudfront');api=client(front)
    cfg=config();cfg['ViewerCertificate']=viewer(service,identity)
    with delayed(services,tmp_path,service) as (accepted,release,calls),ThreadPoolExecutor() as pool:
        pending=pool.submit(api.create_distribution,DistributionConfig=cfg)
        assert accepted.wait(3)
        if crash:
            process.kill();process.wait(timeout=10)
            with sqlite3.connect(database) as db:db.execute('UPDATE cloudfront_certificates SET expires=0')
            services('cloudfront')
        with pytest.raises(Exception):pending.result(timeout=8)
        until(lambda:references(database,'1=1')==0)
        release.set()
        assert internal(endpoint,service,'AcquireListenerCertificates',calls[0]).status_code==400
    assert api.list_distributions()['DistributionList']['Quantity']==0
    delete()


@pytest.mark.parametrize('service',['acm','iam'])
def test_remote_owner_survives_adding_local_modules(services,emulator,tmp_path,service):
    binary=os.environ.get('AWS_MOCK_CLOUDFRONT_FULL_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_CLOUDFRONT_FULL_BINARY to cli,cloudfront,acm,iam')
    _,endpoint,_=services(service);_,identity,delete=provision(endpoint,service)
    process,front,database=services('cloudfront');api=client(front)
    cfg=config();cfg['ViewerCertificate']=viewer(service,identity)
    created=api.create_distribution(DistributionConfig=cfg);identifier=created['Distribution']['Id']
    process.kill();process.wait(timeout=10)
    # Reuse the standalone store and persistent listener through the ordinary CLI.
    import subprocess
    with (tmp_path/'combined.log').open('w') as output:
        combined=subprocess.Popen([binary,'--data',str(database),'--bind',front.removeprefix('http://'),
                                   '--service-endpoints',str(tmp_path/'endpoints.json')],stdout=output,stderr=output)
    try:
        def ready():
            try:return api.get_distribution(Id=identifier)
            except Exception:return None
        until(ready)
        update(api,identifier,Comment='remote owner preserved')
        with sqlite3.connect(database) as db:
            assert db.execute("SELECT owner FROM cloudfront_certificates WHERE state='bound'").fetchall()==[('remote',)]
            assert db.execute("SELECT count(*) FROM "+('acm_certificates' if service=='acm' else 'iam_resources')).fetchone()==(0,)
        with pytest.raises(ClientError):delete()
        changed=update(api,identifier,Enabled=False)
        api.delete_distribution(Id=identifier,IfMatch=changed['ETag']);delete()
    finally:
        combined.terminate();combined.wait(timeout=10)


@pytest.mark.parametrize('service',['acm','iam'])
def test_local_owner_remains_local_after_module_removal(emulator,services,tmp_path,service):
    full=os.environ.get('AWS_MOCK_CLOUDFRONT_FULL_BINARY');single=os.environ.get('AWS_MOCK_CLOUDFRONT_BINARY')
    if not full or not single:pytest.skip('Standalone and combined CloudFront executables are required')
    process,front,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    _,identity,delete=provision(front,service);api=client(front)
    cfg=config();cfg['ViewerCertificate']=viewer(service,identity)
    created=api.create_distribution(DistributionConfig=cfg);identifier=created['Distribution']['Id']
    with pytest.raises(ClientError):delete()
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=single)
    _,remote,_=services(service);remote_api,_,remote_delete=provision(remote,service)
    with pytest.raises(ClientError,match='ServiceDisabled'):update(api,identifier,Comment='must retain local owner')
    assert api.get_distribution(Id=identifier)['ETag']==created['ETag']
    changed=update(api,identifier,ViewerCertificate={'CloudFrontDefaultCertificate':True})
    assert references(database,"state='release'")==2 # bound reference and rejected replacement admission
    process.kill();process.wait(timeout=10);emulator(executable=full)
    until(lambda:references(database,'1=1')==0);delete();remote_delete()
    assert api.get_distribution(Id=identifier)['ETag']==changed['ETag']


@pytest.mark.parametrize('service',['acm','iam'])
def test_expired_admission_cannot_bind_after_cleanup(services,tmp_path,service):
    _,endpoint,_=services(service);_,identity,delete=provision(endpoint,service)
    _,front,database=services('cloudfront');api=client(front)
    cfg=config();cfg['ViewerCertificate']=viewer(service,identity)
    with delayed(services,tmp_path,service) as (accepted,release,calls),ThreadPoolExecutor() as pool:
        pending=pool.submit(api.create_distribution,DistributionConfig=cfg)
        assert accepted.wait(3)
        with sqlite3.connect(database) as db:db.execute("UPDATE cloudfront_certificates SET expires=0 WHERE state='preparing'")
        until(lambda:references(database,'1=1')==0)
        release.set()
        with pytest.raises(ClientError,match='OperationAborted'):pending.result(timeout=8)
    assert api.list_distributions()['DistributionList']['Quantity']==0
    delete()


@pytest.mark.parametrize('service',['acm','iam'])
def test_lost_release_checkpoint_retries_after_restart(services,service):
    _,endpoint,_=services(service);_,identity,delete=provision(endpoint,service)
    process,front,database=services('cloudfront');api=client(front)
    cfg=config();cfg['ViewerCertificate']=viewer(service,identity)
    created=api.create_distribution(DistributionConfig=cfg);identifier=created['Distribution']['Id']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_cleanup BEFORE DELETE ON cloudfront_certificates BEGIN SELECT RAISE(FAIL,'cleanup checkpoint'); END")
    update(api,identifier,ViewerCertificate={'CloudFrontDefaultCertificate':True})
    delete() # The owner accepted release even though CloudFront could not checkpoint it.
    assert references(database,"state='release'")==1
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_cleanup')
    services('cloudfront');until(lambda:references(database,'1=1')==0)


@pytest.mark.parametrize('service',['acm','iam'])
def test_legacy_distribution_acquires_owner_without_changing_etag(services,service):
    owner,endpoint,owner_db=services(service);cert,identity,delete=provision(endpoint,service)
    process,front,database=services('cloudfront');api=client(front)
    cfg=config();cfg['ViewerCertificate']=viewer(service,identity)
    created=api.create_distribution(DistributionConfig=cfg);identifier=created['Distribution']['Id']
    process.kill();process.wait(timeout=10)
    owner.kill();owner.wait(timeout=10)
    # Model a database written before durable CloudFront certificate ownership.
    with sqlite3.connect(database) as db:db.execute('DROP TABLE cloudfront_certificates')
    with sqlite3.connect(owner_db) as db:db.execute('DELETE FROM '+('acm_elbv2_references' if service=='acm' else 'iam_listener_certificates'))
    process,_,_=services('cloudfront')
    assert references(database,"state='legacy'")==1
    services(service);until(lambda:references(database)==1)
    assert api.get_distribution(Id=identifier)['ETag']==created['ETag']
    with pytest.raises(ClientError):delete()
    changed=update(api,identifier,Enabled=False)
    api.delete_distribution(Id=identifier,IfMatch=changed['ETag']);delete()


@pytest.mark.parametrize('claimed',['true','TRUE','True','1','false','FALSE','0','','yes','2'])
def test_xml_default_certificate_boolean_forms(services,claimed):
    _,front,_=services('cloudfront')
    body=f'''<DistributionConfig><CallerReference>boolean</CallerReference><Comment></Comment><Enabled>false</Enabled>
<Origins><Quantity>1</Quantity><Items><Origin><Id>app</Id><DomainName>127.0.0.1</DomainName><CustomOriginConfig><HTTPPort>8080</HTTPPort><HTTPSPort>443</HTTPSPort><OriginProtocolPolicy>http-only</OriginProtocolPolicy></CustomOriginConfig></Origin></Items></Origins>
<DefaultCacheBehavior><TargetOriginId>app</TargetOriginId><ViewerProtocolPolicy>allow-all</ViewerProtocolPolicy></DefaultCacheBehavior>
<ViewerCertificate><CloudFrontDefaultCertificate>{claimed}</CloudFrontDefaultCertificate><MinimumProtocolVersion>TLSv1.3_2025</MinimumProtocolVersion></ViewerCertificate></DistributionConfig>'''
    response=requests.post(front+'/2020-05-31/distribution',data=body,timeout=10)
    if claimed in ['yes','2']:
        assert response.status_code==400 and '<Code>InvalidArgument</Code>' in response.text
    else:
        assert response.status_code==201,response.text
        minimum='TLSv1' if claimed.lower() in ['true','1'] else 'TLSv1.3_2025'
        assert f'<MinimumProtocolVersion>{minimum}</MinimumProtocolVersion>' in response.text


@pytest.mark.parametrize('service',['acm','iam'])
def test_named_certificate_must_cover_every_alias(services,service):
    _,endpoint,_=services(service);cert=aws(endpoint,service)
    pair=certificate('*.example.test')
    if service=='acm':
        identity=cert.import_certificate(**material(pair))['CertificateArn']
        delete=lambda:cert.delete_certificate(CertificateArn=identity)
    else:
        identity=upload(cert,pair=pair)['ServerCertificateMetadata']['ServerCertificateId']
        delete=lambda:cert.delete_server_certificate(ServerCertificateName='application')
    _,front,database=services('cloudfront');api=client(front)
    cfg=config();cfg['ViewerCertificate']=viewer(service,identity)
    for aliases in [['example.test'],['deep.app.example.test'],['app.example.test','wrong.local']]:
        cfg['Aliases']={'Quantity':len(aliases),'Items':aliases}
        failure('InvalidViewerCertificate',api.create_distribution,DistributionConfig=cfg)
        assert references(database,'1=1')==0
    cfg['Aliases']={'Quantity':2,'Items':['APP.Example.Test','localhost']}
    created=api.create_distribution(DistributionConfig=cfg);identifier=created['Distribution']['Id']
    failure('InvalidViewerCertificate',update,api=api,identifier=identifier,Aliases={'Quantity':1,'Items':['wrong.example.net']})
    assert api.get_distribution(Id=identifier)['ETag']==created['ETag']
    assert references(database)==1
    with pytest.raises(ClientError):delete()
    changed=update(api,identifier,Enabled=False,Aliases={'Quantity':1,'Items':['*.example.test']})
    api.delete_distribution(Id=identifier,IfMatch=changed['ETag']);delete()
