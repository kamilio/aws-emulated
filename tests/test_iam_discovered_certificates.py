"""Independent IAM owns listener identities through renames, outages and crashes."""
import json
import os
import ssl
from types import SimpleNamespace
from concurrent.futures import ThreadPoolExecutor

import pytest
import requests
from botocore.exceptions import BotoCoreError, ClientError

from test_acm import certificate, material
from test_discovered_logs import services, until
from test_elbv2 import backend, free_port
from test_elbv2_discovered_certificates import listener, delayed_acquisition, create
from test_elbv2_tls import request
from test_iam_certificates import upload
from test_launch_templates import error
from test_scheduler import records, execute
from test_service_discovery import publish
from test_sns import client


def internal(endpoint,action,payload,account='000000000000',region='us-east-1'):
    return requests.post(endpoint,json=payload,headers={'x-amz-target':'AwsEmulatedIam.'+action,'authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/iam/aws4_request, SignedHeaders=host, Signature=local'},timeout=10)


def claim(arn,region='us-east-1',token='a'*32):
    prefix=f'arn:aws:elasticloadbalancing:{region}:000000000000:'
    return {'owner':prefix+'listener/app/test/1234/5678','token':token,'loadBalancerArn':prefix+'loadbalancer/app/test/1234','certificates':[arn]}


def test_reference_identity_rename_scope_tombstones_and_atomic_writes(services):
    process,endpoint,database=services('iam');iam=client(endpoint,'iam')
    pair=certificate();meta=upload(iam,pair=pair,Path='/old/')['ServerCertificateMetadata'];arn=meta['Arn'];payload=claim(arn)
    execute(database,"CREATE TRIGGER fail BEFORE INSERT ON iam_listener_certificates BEGIN SELECT RAISE(FAIL,'reference checkpoint'); END")
    assert internal(endpoint,'AcquireListenerCertificates',payload).status_code==500
    assert records(database,'SELECT count(*) FROM iam_listener_certificates')==[(0,)]
    execute(database,'DROP TRIGGER fail')
    acquired=internal(endpoint,'AcquireListenerCertificates',payload);assert acquired.status_code==200
    assert internal(endpoint,'AcquireListenerCertificates',dict(payload,certificates=[arn,arn])).status_code==400
    assert internal(endpoint,'AcquireListenerCertificates',claim(arn.replace('/old/','/missing/'),token='b'*32)).status_code==400
    for account,region in [('111111111111','us-east-1'),('000000000000','eu-west-1'),('000000000000','cn-north-1')]:
        assert internal(endpoint,'GetListenerCertificates',payload,account,region).status_code==400
    second=claim(arn,region='eu-west-1',token='b'*32)
    assert internal(endpoint,'AcquireListenerCertificates',second,region='eu-west-1').status_code==200
    error('DeleteConflict',iam.delete_server_certificate,ServerCertificateName='application')
    iam.update_server_certificate(ServerCertificateName='application',NewServerCertificateName='renamed',NewPath='/new/')
    current=iam.get_server_certificate(ServerCertificateName='renamed')['ServerCertificate']['ServerCertificateMetadata']
    assert current['ServerCertificateId']==meta['ServerCertificateId']
    upload(iam,pair=certificate(),Path='/old/')
    result=internal(endpoint,'GetListenerCertificates',payload).json()
    assert result['names']=={arn:current['Arn']}
    assert result['materials'][current['Arn']]['Certificate'].encode()==material(pair)['Certificate']
    names=internal(endpoint,'GetListenerCertificateNames',payload)
    assert names.json()['names']==result['names'] and 'PRIVATE KEY' not in names.text
    assert internal(endpoint,'AcquireListenerCertificates',payload).status_code==200
    process.kill();process.wait(timeout=15);services('iam')
    error('DeleteConflict',iam.delete_server_certificate,ServerCertificateName='renamed')
    assert internal(endpoint,'ReleaseListenerCertificates',payload).status_code==200
    error('DeleteConflict',iam.delete_server_certificate,ServerCertificateName='renamed')
    assert internal(endpoint,'ReleaseListenerCertificates',second,region='eu-west-1').status_code==200
    iam.delete_server_certificate(ServerCertificateName='renamed')
    assert internal(endpoint,'AcquireListenerCertificates',payload).status_code==400
    late=claim(arn,token='c'*32)
    assert internal(endpoint,'ReleaseListenerCertificates',late).status_code==200
    assert internal(endpoint,'AcquireListenerCertificates',late).status_code==400
    iam.delete_server_certificate(ServerCertificateName='application')
    expired=upload(iam,name='expired',pair=certificate(expired=True))['ServerCertificateMetadata']['Arn']
    assert internal(endpoint,'AcquireListenerCertificates',claim(expired,token='d'*32)).json()['__type'].endswith('UnsupportedCertificate')
    iam.delete_server_certificate(ServerCertificateName='expired')


@pytest.fixture
def independent(services,emulator,tmp_path):
    ip,ie,idb=services('iam');_,ee,_=services('ec2')
    binary=os.environ['AWS_MOCK_ELBV2_CERTIFICATE_BINARY'];args=('--service-endpoints',str(tmp_path/'endpoints.json'))
    process,endpoint,database=emulator(*args,executable=binary)
    services.endpoints['elasticloadbalancing']=endpoint;publish(tmp_path,services.endpoints)
    iam=client(ie,'iam');elb=client(endpoint,'elbv2');ec2=client(ee,'ec2')
    vpc=ec2.create_vpc(CidrBlock='10.83.0.0/16')['Vpc']['VpcId']
    subnets=[ec2.create_subnet(VpcId=vpc,CidrBlock=f'10.83.{i}.0/24',AvailabilityZone='us-east-1'+zone)['Subnet']['SubnetId'] for i,zone in enumerate(['a','b'])]
    root=certificate('Independent IAM root',ca=True)
    return SimpleNamespace(process=process,endpoint=endpoint,database=database,ip=ip,ie=ie,idb=idb,ee=ee,binary=binary,args=args,root=tmp_path,iam=iam,elb=elb,ec2=ec2,vpc=vpc,subnets=subnets,ca=root)


def settled(s,expected):
    until(lambda:records(s.database,"SELECT count(*) FROM elbv2_certificates WHERE service='iam'")==[(expected,)])
    assert records(s.idb,'SELECT count(*) FROM iam_listener_certificates WHERE released=0')==[(expected,)]


def test_tls_sni_overlapping_renames_and_no_private_key_copies(independent,services,emulator):
    s=independent
    lb=s.elb.create_load_balancer(Name='identity',Subnets=s.subnets)['LoadBalancers'][0]
    first=certificate(issuer=s.ca);second=certificate('secure.local',issuer=s.ca)
    a=upload(s.iam,name='a',pair=first,chain=[s.ca])['ServerCertificateMetadata']['Arn']
    b=upload(s.iam,name='b',pair=second,chain=[s.ca])['ServerCertificateMetadata']['Arn']
    li,args=listener(s.elb,lb,a);lid=li['ListenerArn'];port=li['Port']
    assert s.elb.create_listener(**args)['Listeners'][0]['ListenerArn']==lid
    s.elb.add_listener_certificates(ListenerArn=lid,Certificates=[{'CertificateArn':b}]);settled(s,1)
    assert request(lb['DNSName'],port,s.ca)[2].serial_number==first[0].serial_number
    assert request(lb['DNSName'],port,s.ca,name='secure.local')[2].serial_number==second[0].serial_number
    # Stop the source so both aliases change before it can observe either rename.
    s.process.kill();s.process.wait(timeout=15)
    s.iam.update_server_certificate(ServerCertificateName='b',NewServerCertificateName='c')
    s.iam.update_server_certificate(ServerCertificateName='a',NewServerCertificateName='b')
    shadow=upload(s.iam,name='a',pair=certificate(),chain=[])['ServerCertificateMetadata']['Arn']
    assert shadow==a
    s.process,_,_=emulator(*s.args,executable=s.binary)
    c=b.rsplit('/',1)[0]+'/c'
    until(lambda:[v['CertificateArn'] for v in s.elb.describe_listener_certificates(ListenerArn=lid)['Certificates']]==[b,c])
    assert request(lb['DNSName'],port,s.ca)[2].serial_number==first[0].serial_number
    assert request(lb['DNSName'],port,s.ca,name='secure.local')[2].serial_number==second[0].serial_number
    s.iam.delete_server_certificate(ServerCertificateName='a')
    error('DeleteConflict',s.iam.delete_server_certificate,ServerCertificateName='b')
    s.iam.update_server_certificate(ServerCertificateName='b',NewPath='/another/')
    moved=b.replace('server-certificate/','server-certificate/another/')
    until(lambda:s.elb.describe_listeners(ListenerArns=[lid])['Listeners'][0]['Certificates'][0]['CertificateArn']==moved)
    assert request(lb['DNSName'],port,s.ca)[2].serial_number==first[0].serial_number
    error('CertificateNotFound',s.elb.modify_listener,ListenerArn=lid,Certificates=[{'CertificateArn':b}])
    assert request(lb['DNSName'],port,s.ca)[2].serial_number==first[0].serial_number
    for path in [s.database,*s.database.parent.glob(s.database.name+'-*')]:assert b'PRIVATE KEY' not in path.read_bytes()
    assert 'PRIVATE KEY' not in (s.root/'server.log').read_text()
    s.elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn']);settled(s,0)
    s.iam.delete_server_certificate(ServerCertificateName='b');s.iam.delete_server_certificate(ServerCertificateName='c')


def test_failed_writes_outage_cleanup_and_remote_owner_after_adding_modules(independent,services,emulator):
    s=independent
    lb=s.elb.create_load_balancer(Name='failures',Subnets=s.subnets)['LoadBalancers'][0]
    pair=certificate(issuer=s.ca);arn=upload(s.iam,pair=pair,chain=[s.ca])['ServerCertificateMetadata']['Arn']
    for db,table in [(s.idb,'iam_listener_certificates'),(s.database,'elbv2_resources')]:
        execute(db,f"CREATE TRIGGER fail BEFORE INSERT ON {table} BEGIN SELECT RAISE(FAIL,'certificate admission'); END")
        with pytest.raises(ClientError):listener(s.elb,lb,arn)
        execute(db,'DROP TRIGGER fail');settled(s,0)
    li,_=listener(s.elb,lb,arn);lid=li['ListenerArn'];settled(s,1)
    execute(s.database,"CREATE TRIGGER fail_ack BEFORE DELETE ON elbv2_certificates WHEN OLD.service='iam' BEGIN SELECT RAISE(FAIL,'certificate release acknowledgement'); END")
    full=os.environ['AWS_MOCK_ELBV2_CERTIFICATE_FULL_BINARY']
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=full)
    local=client(s.endpoint,'iam');shadow=upload(local,pair=certificate())['ServerCertificateMetadata']['Arn'];assert shadow==arn
    local.update_server_certificate(ServerCertificateName='application',NewServerCertificateName='local-shadow')
    local.delete_server_certificate(ServerCertificateName='local-shadow')
    assert s.elb.describe_listeners(ListenerArns=[lid])['Listeners'][0]['Certificates'][0]['CertificateArn']==arn
    assert request(lb['DNSName'],li['Port'],s.ca)[2].serial_number==pair[0].serial_number
    publish(s.root,{'ec2':s.ee})
    with pytest.raises((OSError,ssl.SSLError)):request(lb['DNSName'],li['Port'],s.ca)
    with pytest.raises(ClientError):s.elb.modify_listener(ListenerArn=lid,Port=li['Port'])
    publish(s.root,services.endpoints)
    assert request(lb['DNSName'],li['Port'],s.ca)[2].serial_number==pair[0].serial_number
    s.ip.kill();s.ip.wait(timeout=15)
    with pytest.raises((OSError,ssl.SSLError)):request(lb['DNSName'],li['Port'],s.ca)
    assert s.elb.describe_listeners(ListenerArns=[lid])['Listeners']
    s.elb.modify_listener(ListenerArn=lid,Protocol='HTTP')
    assert requests.get(f'http://{lb["DNSName"]}:{li["Port"]}',timeout=5).text=='independent TLS'
    services('iam');until(lambda:records(s.idb,'SELECT count(*) FROM iam_listener_certificates WHERE released=0')==[(0,)])
    assert records(s.database,"SELECT count(*) FROM elbv2_certificates WHERE service='iam'")==[(1,)]
    s.iam.delete_server_certificate(ServerCertificateName='application')
    execute(s.database,'DROP TRIGGER fail_ack');settled(s,0)
    s.elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])


def test_mixed_acm_iam_and_network_tls_without_docker(independent,services):
    s=independent
    _,ae,_=services('acm');acm=client(ae,'acm')
    iam_pair=certificate(issuer=s.ca);iam_arn=upload(s.iam,pair=iam_pair,chain=[s.ca])['ServerCertificateMetadata']['Arn']
    acm_pair=certificate('secure.local',issuer=s.ca);acm_arn=acm.import_certificate(**material(acm_pair,[s.ca]))['CertificateArn']
    lb=s.elb.create_load_balancer(Name='mixed',Subnets=s.subnets)['LoadBalancers'][0]
    li,_=listener(s.elb,lb,acm_arn);lid=li['ListenerArn']
    s.elb.add_listener_certificates(ListenerArn=lid,Certificates=[{'CertificateArn':iam_arn}]);settled(s,1)
    assert request(lb['DNSName'],li['Port'],s.ca)[2].serial_number==iam_pair[0].serial_number
    assert request(lb['DNSName'],li['Port'],s.ca,name='secure.local')[2].serial_number==acm_pair[0].serial_number
    s.elb.remove_listener_certificates(ListenerArn=lid,Certificates=[{'CertificateArn':iam_arn}]);settled(s,0)
    s.elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
    lb=s.elb.create_load_balancer(Name='network',Type='network',Subnets=s.subnets)['LoadBalancers'][0]
    with backend('native IAM TLS') as (port,_):
        tg=s.elb.create_target_group(Name='native',TargetType='ip',VpcId=s.vpc,Protocol='TCP',Port=port)['TargetGroups'][0]['TargetGroupArn']
        s.elb.register_targets(TargetGroupArn=tg,Targets=[{'Id':'127.0.0.1'}])
        li,_=listener(s.elb,lb,iam_arn,Protocol='TLS',AlpnPolicy=['HTTP1Only'],DefaultActions=[{'Type':'forward','TargetGroupArn':tg}])
        assert json.loads(request(lb['DNSName'],li['Port'],s.ca)[1])['backend']=='native IAM TLS'
        s.elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn']);settled(s,0)
    s.iam.delete_server_certificate(ServerCertificateName='application')
    until(lambda:acm.describe_certificate(CertificateArn=acm_arn)['Certificate']['InUseBy']==[])
    acm.delete_certificate(CertificateArn=acm_arn)


@pytest.mark.parametrize('replace_default',[False,True])
def test_remove_last_iam_dependency_during_owner_outage(independent,services,replace_default):
    s=independent
    _,ae,_=services('acm');acm=client(ae,'acm')
    pair=certificate(issuer=s.ca)
    iam_arn=upload(s.iam,pair=pair,chain=[s.ca])['ServerCertificateMetadata']['Arn']
    acm_pair=certificate('secure.local',issuer=s.ca)
    acm_arn=acm.import_certificate(**material(acm_pair,[s.ca]))['CertificateArn']
    lb=s.elb.create_load_balancer(Name='outage',Subnets=s.subnets)['LoadBalancers'][0]
    li,_=listener(s.elb,lb,iam_arn if replace_default else acm_arn);lid=li['ListenerArn']
    if not replace_default:s.elb.add_listener_certificates(ListenerArn=lid,Certificates=[{'CertificateArn':iam_arn}])
    settled(s,1)
    s.ip.kill();s.ip.wait(timeout=15)
    if replace_default:s.elb.modify_listener(ListenerArn=lid,Certificates=[{'CertificateArn':acm_arn}])
    else:s.elb.remove_listener_certificates(ListenerArn=lid,Certificates=[{'CertificateArn':iam_arn}])
    assert [v['CertificateArn'] for v in s.elb.describe_listener_certificates(ListenerArn=lid)['Certificates']]==[acm_arn]
    assert request(lb['DNSName'],li['Port'],s.ca,name='secure.local')[2].serial_number==acm_pair[0].serial_number
    assert records(s.database,"SELECT count(*) FROM elbv2_certificates WHERE service='iam'")==[(1,)]
    services('iam');settled(s,0)
    s.iam.delete_server_certificate(ServerCertificateName='application')
    s.elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
    until(lambda:acm.describe_certificate(CertificateArn=acm_arn)['Certificate']['InUseBy']==[])
    acm.delete_certificate(CertificateArn=acm_arn)


@pytest.mark.parametrize('crash',[False,True])
def test_lost_acquisition_reply_and_crash_release_iam_identity(independent,services,emulator,crash):
    s=independent
    lb=s.elb.create_load_balancer(Name='lost-reply',Subnets=s.subnets)['LoadBalancers'][0]
    arn=upload(s.iam,pair=certificate(issuer=s.ca),chain=[s.ca])['ServerCertificateMetadata']['Arn']
    with delayed_acquisition(services,s.root,'iam') as (accepted,release,calls),ThreadPoolExecutor() as pool:
        pending=pool.submit(listener,s.elb,lb,arn)
        assert accepted.wait(4)
        assert s.elb.describe_listeners(LoadBalancerArn=lb['LoadBalancerArn'])['Listeners']==[]
        error('DeleteConflict',s.iam.delete_server_certificate,ServerCertificateName='application')
        if crash:
            s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
            until(lambda:records(s.idb,'SELECT count(*) FROM iam_listener_certificates WHERE released=0')==[(0,)])
        release.set()
        with pytest.raises((ClientError,BotoCoreError)):pending.result(timeout=10)
        settled(s,0)
        assert len(calls)==1 and internal(s.ie,'AcquireListenerCertificates',calls[0]).status_code==400
    s.iam.delete_server_certificate(ServerCertificateName='application')
    s.elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])


@pytest.mark.parametrize('local_service',['iam','acm'])
def test_mixed_local_remote_certificate_catalogs(independent,services,emulator,local_service):
    s=independent
    binary=os.environ.get('AWS_MOCK_ELBV2_LOCAL_'+local_service.upper()+'_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_ELBV2_LOCAL_'+local_service.upper()+'_BINARY')
    _,ae,_=services('acm')
    lb=s.elb.create_load_balancer(Name='mixed-owners',Subnets=s.subnets)['LoadBalancers'][0]
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=binary)
    iam=client(s.endpoint if local_service=='iam' else s.ie,'iam')
    acm=client(s.endpoint if local_service=='acm' else ae,'acm')
    first=certificate(issuer=s.ca);second=certificate('secure.local',issuer=s.ca)
    iam_arn=upload(iam,pair=first,chain=[s.ca])['ServerCertificateMetadata']['Arn']
    acm_arn=acm.import_certificate(**material(second,[s.ca]))['CertificateArn']
    li,_=listener(s.elb,lb,iam_arn);lid=li['ListenerArn']
    s.elb.add_listener_certificates(ListenerArn=lid,Certificates=[{'CertificateArn':acm_arn}])
    for restart in [False,True]:
        if restart:
            s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=binary)
        assert request(lb['DNSName'],li['Port'],s.ca)[2].serial_number==first[0].serial_number
        assert request(lb['DNSName'],li['Port'],s.ca,name='secure.local')[2].serial_number==second[0].serial_number
        error('DeleteConflict',iam.delete_server_certificate,ServerCertificateName='application')
    s.elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
    until(lambda:records(s.database,'SELECT count(*) FROM elbv2_certificates')==[(0,)])
    iam.delete_server_certificate(ServerCertificateName='application');acm.delete_certificate(CertificateArn=acm_arn)


def test_upgrade_preserves_existing_acm_ownership_and_pending_release(services,emulator,tmp_path):
    legacy=os.environ.get('AWS_MOCK_ELBV2_CERTIFICATE_LEGACY_BINARY')
    if not legacy:pytest.skip('Set AWS_MOCK_ELBV2_CERTIFICATE_LEGACY_BINARY to the previous ACM-only implementation')
    _,ee,_=services('ec2');ap,ae,ad=services('acm');_,ie,_=services('iam')
    args=('--service-endpoints',str(tmp_path/'endpoints.json'))
    process,endpoint,database=emulator(*args,executable=legacy)
    s=SimpleNamespace(endpoint=endpoint,ee=ee,ae=ae)
    elb,acm,_,lb,root,pair,arn=create(s)
    first,_=listener(elb,lb,arn);second,_=listener(elb,lb,arn)
    assert 'service' not in [row[1] for row in records(database,'PRAGMA table_info(elbv2_certificates)')]
    ap.kill();ap.wait(timeout=15)
    elb.delete_listener(ListenerArn=first['ListenerArn'])
    assert records(database,'SELECT count(*) FROM elbv2_certificates')==[(2,)]
    process.kill();process.wait(timeout=15)
    emulator(*args,executable=os.environ['AWS_MOCK_ELBV2_CERTIFICATE_BINARY'])
    assert records(database,'SELECT DISTINCT service FROM elbv2_certificates')==[('acm',)]
    services('acm')
    until(lambda:records(database,'SELECT count(*) FROM elbv2_certificates')==[(1,)])
    assert records(ad,'SELECT count(*) FROM acm_elbv2_references WHERE released=0')==[(1,)]
    assert request(lb['DNSName'],second['Port'],root)[2].serial_number==pair[0].serial_number
    iam=client(ie,'iam');other=certificate('secure.local',issuer=root)
    iid=upload(iam,pair=other,chain=[root])['ServerCertificateMetadata']['Arn']
    elb.add_listener_certificates(ListenerArn=second['ListenerArn'],Certificates=[{'CertificateArn':iid}])
    assert request(lb['DNSName'],second['Port'],root,name='secure.local')[2].serial_number==other[0].serial_number
    elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
    until(lambda:records(database,'SELECT count(*) FROM elbv2_certificates')==[(0,)])
    iam.delete_server_certificate(ServerCertificateName='application');acm.delete_certificate(CertificateArn=arn)


@pytest.mark.parametrize('delete_balancer',[False,True])
def test_successful_detach_releases_iam_before_reply(independent,delete_balancer):
    s=independent
    lb=s.elb.create_load_balancer(Name='immediate',Subnets=s.subnets)['LoadBalancers'][0]
    default=upload(s.iam,name='default',pair=certificate(issuer=s.ca),chain=[s.ca])['ServerCertificateMetadata']['Arn']
    extra=upload(s.iam,name='extra',pair=certificate('secure.local',issuer=s.ca),chain=[s.ca])['ServerCertificateMetadata']['Arn']
    li,_=listener(s.elb,lb,default);lid=li['ListenerArn']
    s.elb.add_listener_certificates(ListenerArn=lid,Certificates=[{'CertificateArn':extra}])
    s.elb.remove_listener_certificates(ListenerArn=lid,Certificates=[{'CertificateArn':extra}])
    s.iam.delete_server_certificate(ServerCertificateName='extra')
    error('DeleteConflict',s.iam.delete_server_certificate,ServerCertificateName='default')
    if delete_balancer:s.elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
    else:s.elb.delete_listener(ListenerArn=lid)
    s.iam.delete_server_certificate(ServerCertificateName='default')
    assert records(s.database,"SELECT count(*) FROM elbv2_certificates WHERE service='iam'")==[(0,)]
    if not delete_balancer:s.elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
