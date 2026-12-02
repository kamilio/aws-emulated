"""Cloud Map and Route 53 own separate databases and communicate through discovery."""
import json
import os
import sqlite3
import subprocess
import threading
import time
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests
from test_discovered_logs import services, until
from test_eks import client as aws_client
from test_launch_templates import error
from test_route53 import client as route53, change, record
from test_route53_dns import query, values
from test_service_discovery import publish
from test_servicediscovery import client


@pytest.fixture
def independent(services):
    rp,re,rd=services('route53','--dns-bind','127.0.0.1:0')
    cp,ce,cd=services('servicediscovery')
    host,port=requests.get(re+'/health',timeout=5).json()['dns_address'].rsplit(':',1)
    return client(ce),route53(re),cp,rp,cd,rd,host,int(port)


def operation(api,result,status='SUCCESS'):
    deadline=time.monotonic()+20
    while time.monotonic()<deadline:
        value=api.get_operation(OperationId=result['OperationId'])['Operation']
        if value['Status'] in ['SUCCESS','FAIL']:
            assert value['Status']==status,value
            return value
        time.sleep(.05)
    raise AssertionError(value)


def namespace(api,name,kind='public',**args):
    result=getattr(api,'create_'+kind+'_dns_namespace')(Name=name,**args)
    target=operation(api,result)['Targets']['NAMESPACE']
    return api.get_namespace(Id=target)['Namespace']


def register(api,service,id='one',address='192.0.2.1',**attrs):
    return operation(api,api.register_instance(ServiceId=service['Id'],InstanceId=id,Attributes={'AWS_INSTANCE_IPV4':address,**attrs}))


def test_independent_private_dns_health_ttl_and_restarts(independent,services):
    api,r53,cp,rp,cd,rd,host,port=independent
    ep,endpoint,_=services('ec2')
    ec2=aws_client(endpoint,'ec2');vpc=ec2.create_vpc(CidrBlock='10.96.0.0/16')['Vpc']['VpcId']
    ns=namespace(api,'independent.internal','private',Vpc=vpc,Properties={'DnsProperties':{'SOA':{'TTL':77}}})
    zone=ns['Properties']['DnsProperties']['HostedZoneId']
    assert r53.get_hosted_zone(Id=zone)['VPCs']==[{'VPCId':vpc,'VPCRegion':'us-east-1'}]
    service=api.create_service(Name='api',NamespaceId=ns['Id'],DnsConfig={'DnsRecords':[{'Type':'A','TTL':30}]},HealthCheckCustomConfig={'FailureThreshold':1})['Service']
    register(api,service);register(api,service,'two','192.0.2.2')
    assert values(query(host,port,'api.independent.internal'))=={'192.0.2.1','192.0.2.2'}
    api.update_instance_custom_health_status(ServiceId=service['Id'],InstanceId='two',Status='UNHEALTHY')
    until(lambda:values(query(host,port,'api.independent.internal',tcp=True))=={'192.0.2.1'})
    operation(api,api.update_service(Id=service['Id'],Service={'DnsConfig':{'DnsRecords':[{'Type':'A','TTL':95}]}}))
    assert query(host,port,'api.independent.internal').answer[0].ttl==95
    operation(api,api.update_private_dns_namespace(Id=ns['Id'],Namespace={'Properties':{'DnsProperties':{'SOA':{'TTL':88}}}}))
    assert next(r for r in r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] if r['Type']=='SOA')['TTL']==88
    with sqlite3.connect(cd) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'route53_%' OR name='ec2_resources'").fetchall()
        assert not db.execute('PRAGMA foreign_key_check').fetchall()
    with sqlite3.connect(rd) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'discovery_%'").fetchall()
    for name,process in [('servicediscovery',cp),('route53',rp),('ec2',ep)]:
        process.kill();process.wait(timeout=15)
        services(name,*(['--dns-bind',f'{host}:{port}'] if name=='route53' else []))
    assert values(query(host,port,'api.independent.internal'))=={'192.0.2.1'}
    error('InvalidInput',r53.delete_hosted_zone,Id=zone)
    error('InvalidChangeBatch',lambda:change(r53,zone,('UPSERT',record('api.independent.internal'))))
    for id in ['one','two']:operation(api,api.deregister_instance(ServiceId=service['Id'],InstanceId=id))
    api.delete_service(Id=service['Id']);operation(api,api.delete_namespace(Id=ns['Id']))
    assert r53.list_hosted_zones()['HostedZones']==[]


def test_independent_conflicts_rollback_and_failed_create(independent,services):
    api,r53,_,_,cd,rd,host,port=independent
    services('ec2')
    failed=operation(api,api.create_private_dns_namespace(Name='missing.internal',Vpc='vpc-00000000000000000',CreatorRequestId='missing'),status='FAIL')
    assert failed['ErrorCode']=='InvalidVPCId' and api.list_namespaces()['Namespaces']==[]
    assert api.create_private_dns_namespace(Name='missing.internal',Vpc='vpc-00000000000000000',CreatorRequestId='missing')['OperationId']==failed['Id']
    ns=namespace(api,'conflict.test');zone=ns['Properties']['DnsProperties']['HostedZoneId']
    service=api.create_service(Name='db',NamespaceId=ns['Id'],DnsConfig={'DnsRecords':[{'Type':'SRV','TTL':40}]})['Service']
    register(api,service,'one',AWS_INSTANCE_PORT='5432')
    manual=record('two.db.conflict.test',values=('192.0.2.99',));change(r53,zone,('CREATE',manual))
    before=api.discover_instances_revision(NamespaceName=ns['Name'],ServiceName='db')['InstancesRevision']
    failed=operation(api,api.register_instance(ServiceId=service['Id'],InstanceId='two',Attributes={'AWS_INSTANCE_IPV4':'192.0.2.2','AWS_INSTANCE_PORT':'5432'}),status='FAIL')
    assert failed['ErrorCode']=='ResourceInUse'
    assert [v['Id'] for v in api.list_instances(ServiceId=service['Id'])['Instances']]==['one']
    assert api.discover_instances_revision(NamespaceName=ns['Name'],ServiceName='db')['InstancesRevision']==before
    assert values(query(host,port,'two.db.conflict.test'))=={'192.0.2.99'}
    assert values(query(host,port,'db.conflict.test','SRV'))=={'1 1 5432 one.db.conflict.test.'}
    change(r53,zone,('DELETE',manual));register(api,service,'two','192.0.2.2',AWS_INSTANCE_PORT='5432')
    for id in ['one','two']:operation(api,api.deregister_instance(ServiceId=service['Id'],InstanceId=id))
    api.delete_service(Id=service['Id'])
    change(r53,zone,('CREATE',manual))
    failed=operation(api,api.delete_namespace(Id=ns['Id']),status='FAIL')
    assert failed['ErrorCode']=='HostedZoneNotEmpty'
    assert api.get_namespace(Id=ns['Id'])['Namespace']['Id']==ns['Id']
    error('InvalidInput',r53.delete_hosted_zone,Id=zone)
    change(r53,zone,('DELETE',manual));operation(api,api.delete_namespace(Id=ns['Id']))
    for database in [cd,rd]:
        with sqlite3.connect(database) as db:assert not db.execute('PRAGMA foreign_key_check').fetchall()


def test_independent_outages_pending_serialization_and_restart(independent,services,tmp_path):
    api,r53,cp,rp,cd,_,host,port=independent
    rp.kill();rp.wait(timeout=15)
    result=api.create_public_dns_namespace(Name='outage.test',CreatorRequestId='retry-create')
    pending=api.get_operation(OperationId=result['OperationId'])['Operation']
    assert pending['Status']=='PENDING'
    nid=pending['Targets']['NAMESPACE']
    assert api.create_public_dns_namespace(Name='outage.test',CreatorRequestId='retry-create')['OperationId']==result['OperationId']
    # Unrelated HTTP discovery stays available while DNS is unavailable.
    http=api.create_http_namespace(Name='http');operation(api,http)
    cp.kill();cp.wait(timeout=15);cp,_,_=services('servicediscovery')
    rp,_,_=services('route53','--dns-bind',f'{host}:{port}')
    operation(api,result)
    ns=api.get_namespace(Id=nid)['Namespace']
    service=api.create_service(Name='api',NamespaceId=nid,DnsConfig={'DnsRecords':[{'Type':'A','TTL':30}]})['Service']
    register(api,service)
    publish(tmp_path,{'servicediscovery':services.endpoints['servicediscovery']})
    pending=api.register_instance(ServiceId=service['Id'],InstanceId='two',Attributes={'AWS_INSTANCE_IPV4':'192.0.2.2'})
    time.sleep(.25)
    assert api.get_operation(OperationId=pending['OperationId'])['Operation']['Status']=='PENDING'
    assert values(query(host,port,'api.outage.test'))=={'192.0.2.1'}
    cp.kill();cp.wait(timeout=15);services('servicediscovery')
    operation(api,pending)
    assert values(query(host,port,'api.outage.test'))=={'192.0.2.1','192.0.2.2'}
    assert len(r53.list_hosted_zones()['HostedZones'])==1


@contextmanager
def proxy(services,tmp_path,lose=False,delay=False):
    accepted,release=threading.Event(),threading.Event()
    calls=[]
    target=services.endpoints['route53']
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            body=self.rfile.read(int(self.headers['content-length']))
            request=json.loads(body);calls.append(request)
            with requests.Session() as http:
                http.trust_env=False
                response=http.post(target,data=body,headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length']},timeout=10)
            first=not accepted.is_set()
            if first:
                accepted.set()
                if delay:release.wait(8)
                if lose:
                    self.close_connection=True
                    return
            try:
                self.send_response(response.status_code);self.send_header('content-length',str(len(response.content)))
                self.end_headers();self.wfile.write(response.content)
            except (BrokenPipeError,ConnectionResetError):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(tmp_path,dict(services.endpoints,route53=f'http://127.0.0.1:{server.server_port}'))
    try:yield accepted,release,calls
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5)
        publish(tmp_path,services.endpoints)


def internal(endpoint,input,key='000000000000',region='us-east-1'):
    return requests.post(endpoint,headers={'content-type':'application/x-amz-json-1.0','x-amz-target':'AwsEmulatedRoute53.ApplyCloudMap','authorization':f'AWS4-HMAC-SHA256 Credential={key}/19700101/{region}/route53/aws4_request, SignedHeaders=host, Signature=local'},json=input,timeout=10)


def test_lost_response_receipts_and_stale_replays(independent,services,tmp_path):
    api,r53,_,_,_,rd,host,port=independent
    with proxy(services,tmp_path,lose=True) as (accepted,_,calls):
        result=api.create_public_dns_namespace(Name='receipt.test')
        operation(api,result)
        assert accepted.is_set() and len(calls)>=2
        original=calls[0]
        assert all(call==original for call in calls)
    assert len(r53.list_hosted_zones()['HostedZones'])==1
    ns=api.get_namespace(Id=operation(api,result)['Targets']['NAMESPACE'])['Namespace']
    service=api.create_service(Name='api',NamespaceId=ns['Id'],DnsConfig={'DnsRecords':[{'Type':'A','TTL':30}]})['Service']
    register(api,service)
    response=internal(services.endpoints['route53'],original)
    assert response.status_code==200 and response.json()['Error']['Code']=='StaleOperation'
    assert values(query(host,port,'api.receipt.test'))=={'192.0.2.1'}
    for key,region in [('111111111111','us-east-1'),('000000000000','eu-west-1')]:
        assert internal(services.endpoints['route53'],original,key,region).status_code==400
    operation(api,api.deregister_instance(ServiceId=service['Id'],InstanceId='one'))
    api.delete_service(Id=service['Id']);operation(api,api.delete_namespace(Id=ns['Id']))
    response=internal(services.endpoints['route53'],original)
    assert response.status_code==200 and response.json()['Error']['Code']=='StaleOperation'
    assert r53.list_hosted_zones()['HostedZones']==[]
    with sqlite3.connect(rd) as db:
        saved=json.loads(db.execute('SELECT request FROM route53_cloudmap_requests').fetchone()[0])
    assert internal(services.endpoints['route53'],saved).json()['HostedZoneId'] is None
    assert internal(services.endpoints['route53'],dict(saved,Name='changed.test')).status_code==400


def test_failed_source_ack_and_target_write_recover_after_restart(independent,services):
    api,r53,cp,_,cd,rd,host,port=independent
    with sqlite3.connect(cd) as db:
        db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON discovery_dns_jobs BEGIN SELECT RAISE(ABORT,'injected acknowledgement failure'); END")
    result=api.create_public_dns_namespace(Name='commit.test')
    until(lambda:len(r53.list_hosted_zones()['HostedZones'])==1)
    assert api.get_operation(OperationId=result['OperationId'])['Operation']['Status']=='PENDING'
    cp.kill();cp.wait(timeout=15)
    with sqlite3.connect(cd) as db:
        assert db.execute('SELECT count(*) FROM discovery_dns_jobs').fetchone()[0]==1
        db.execute('DROP TRIGGER fail_ack')
    services('servicediscovery');operation(api,result)
    ns=api.get_namespace(Id=operation(api,result)['Targets']['NAMESPACE'])['Namespace']
    assert len(r53.list_hosted_zones()['HostedZones'])==1
    service=api.create_service(Name='api',NamespaceId=ns['Id'],DnsConfig={'DnsRecords':[{'Type':'A','TTL':30}]})['Service']
    register(api,service)
    with sqlite3.connect(rd) as db:
        revision=db.execute('SELECT revision FROM route53_cloudmap_requests').fetchone()[0]
        db.execute("CREATE TRIGGER fail_dns BEFORE INSERT ON route53_service_records BEGIN SELECT RAISE(ABORT,'injected DNS write failure'); END")
    pending=api.register_instance(ServiceId=service['Id'],InstanceId='two',Attributes={'AWS_INSTANCE_IPV4':'192.0.2.2'})
    time.sleep(.3)
    assert api.get_operation(OperationId=pending['OperationId'])['Operation']['Status']=='PENDING'
    assert values(query(host,port,'api.commit.test'))=={'192.0.2.1'}
    with sqlite3.connect(rd) as db:
        assert db.execute('SELECT revision FROM route53_cloudmap_requests').fetchone()[0]==revision
        db.execute('DROP TRIGGER fail_dns')
    operation(api,pending)
    assert values(query(host,port,'api.commit.test'))=={'192.0.2.1','192.0.2.2'}


def test_delayed_delivery_releases_lock_and_serializes_namespace_mutations(independent,services,tmp_path):
    api,r53,_,_,_,_,host,port=independent
    ns=namespace(api,'concurrent.test')
    service=api.create_service(Name='api',NamespaceId=ns['Id'],DnsConfig={'DnsRecords':[{'Type':'A','TTL':30}]})['Service']
    with proxy(services,tmp_path,delay=True) as (accepted,release,_):
        result=api.register_instance(ServiceId=service['Id'],InstanceId='one',CreatorRequestId='pending',Attributes={'AWS_INSTANCE_IPV4':'192.0.2.1'})
        assert accepted.wait(5)
        assert api.get_operation(OperationId=result['OperationId'])['Operation']['Status']=='PENDING'
        assert values(query(host,port,'api.concurrent.test'))=={'192.0.2.1'}
        with ThreadPoolExecutor(max_workers=1) as executor:
            waiting=executor.submit(api.tag_resource,ResourceARN=ns['Arn'],Tags=[{'Key':'waiting','Value':'admitted'}])
            try:
                other=api.create_http_namespace(Name='unrelated');operation(api,other)
                time.sleep(.2);assert not waiting.done()
            finally:release.set()
            operation(api,result);waiting.result(timeout=5)
        assert api.list_tags_for_resource(ResourceARN=ns['Arn'])['Tags']==[{'Key':'waiting','Value':'admitted'}]
        error('ResourceInUse',api.delete_service,Id=service['Id'])
    api.tag_resource(ResourceARN=ns['Arn'],Tags=[{'Key':'waiting','Value':'committed'}])
    assert api.list_tags_for_resource(ResourceARN=ns['Arn'])['Tags']==[{'Key':'waiting','Value':'committed'}]


def test_failed_replacement_restores_attributes_and_revision(independent):
    api,r53,_,_,_,_,host,port=independent
    ns=namespace(api,'replacement.test');zone=ns['Properties']['DnsProperties']['HostedZoneId']
    service=api.create_service(Name='db',NamespaceId=ns['Id'],DnsConfig={'DnsRecords':[{'Type':'SRV','TTL':30}]})['Service']
    register(api,service,AWS_INSTANCE_PORT='5432')
    old=api.get_instance(ServiceId=service['Id'],InstanceId='one')['Instance']
    revision=api.discover_instances_revision(NamespaceName=ns['Name'],ServiceName='db')['InstancesRevision']
    manual=record('one.db.replacement.test','AAAA',('2001:db8::99',));change(r53,zone,('CREATE',manual))
    result=api.register_instance(ServiceId=service['Id'],InstanceId='one',Attributes={'AWS_INSTANCE_IPV4':'192.0.2.20','AWS_INSTANCE_IPV6':'2001:db8::20','AWS_INSTANCE_PORT':'9999'})
    assert operation(api,result,status='FAIL')['ErrorCode']=='ResourceInUse'
    assert api.get_instance(ServiceId=service['Id'],InstanceId='one')['Instance']==old
    assert api.discover_instances_revision(NamespaceName=ns['Name'],ServiceName='db')['InstancesRevision']==revision
    assert values(query(host,port,'one.db.replacement.test'))=={'192.0.2.1'}
    assert values(query(host,port,'one.db.replacement.test','AAAA'))=={'2001:db8::99'}


def test_weighted_ipv6_cname_and_all_unhealthy_fallback(independent):
    api,r53,_,_,_,_,host,port=independent
    ns=namespace(api,'weighted.test')
    service=api.create_service(Name='api',NamespaceId=ns['Id'],DnsConfig={'RoutingPolicy':'WEIGHTED','DnsRecords':[{'Type':'AAAA','TTL':41}]},HealthCheckCustomConfig={'FailureThreshold':1})['Service']
    for id,address in [('one','2001:db8::1'),('two','2001:db8::2')]:
        operation(api,api.register_instance(ServiceId=service['Id'],InstanceId=id,Attributes={'AWS_INSTANCE_IPV6':address,'AWS_INIT_HEALTH_STATUS':'UNHEALTHY'}))
    # Weighted DNS returns one instance, including fallback when all are unhealthy.
    seen=set()
    for _ in range(40):
        answer=values(query(host,port,'api.weighted.test','AAAA'))
        assert len(answer)==1 and answer<={'2001:db8::1','2001:db8::2'}
        seen.update(answer)
    assert seen=={'2001:db8::1','2001:db8::2'}
    api.update_instance_custom_health_status(ServiceId=service['Id'],InstanceId='two',Status='HEALTHY')
    until(lambda: all(values(query(host,port,'api.weighted.test','AAAA',tcp=True))=={'2001:db8::2'} for _ in range(12)))
    alias=api.create_service(Name='alias',NamespaceId=ns['Id'],DnsConfig={'RoutingPolicy':'WEIGHTED','DnsRecords':[{'Type':'CNAME','TTL':12}]})['Service']
    operation(api,api.register_instance(ServiceId=alias['Id'],InstanceId='one',Attributes={'AWS_INSTANCE_CNAME':'api.weighted.test'}))
    assert values(query(host,port,'alias.weighted.test','CNAME'))=={'api.weighted.test.'}
    assert values(query(host,port,'alias.weighted.test','AAAA'))=={'api.weighted.test.','2001:db8::2'}
    for svc,ids in [(service,['one','two']),(alias,['one'])]:
        for id in ids:operation(api,api.deregister_instance(ServiceId=svc['Id'],InstanceId=id))
        api.delete_service(Id=svc['Id'])
    operation(api,api.delete_namespace(Id=ns['Id']))
    assert r53.list_hosted_zones()['HostedZones']==[]


def test_legacy_local_namespace_survives_standalone_and_restoration(emulator):
    from test_cloudmap_route53_ownership import binary,populated
    from test_servicediscovery import start
    process,endpoint,database,ns,service,_=populated(emulator)
    api=client(endpoint)
    original=api.get_instance(ServiceId=service['Id'],InstanceId='one')['Instance']
    process.kill();process.wait(timeout=15)
    process,_,_=emulator('--service-endpoints',str(database.parent/'endpoints.json'),executable=binary('AWS_MOCK_SERVICEDISCOVERY_BINARY'))
    assert requests.get(endpoint+'/health',timeout=5).json()['services']=={'servicediscovery':'running'}
    assert api.get_namespace(Id=ns['Id'])['Namespace']==ns|{'ServiceCount':1}
    error('ServiceDisabled',api.register_instance,ServiceId=service['Id'],InstanceId='one',Attributes={'AWS_INSTANCE_IPV4':'192.0.2.9','AWS_INSTANCE_IPV6':'2001:db8::9'})
    error('ServiceDisabled',api.update_public_dns_namespace,Id=ns['Id'],Namespace={'Properties':{'DnsProperties':{'SOA':{'TTL':99}}}})
    assert api.get_instance(ServiceId=service['Id'],InstanceId='one')['Instance']==original
    with sqlite3.connect(database) as db:
        assert not db.execute('SELECT * FROM discovery_remote_namespaces').fetchall()
        assert not db.execute('PRAGMA foreign_key_check').fetchall()
        assert db.execute('SELECT count(*) FROM discovery_dns_records').fetchone()[0]>0
    operation(api,api.create_http_namespace(Name='http-still-available'))
    process.kill();process.wait(timeout=15)
    _,_,_,host,port=start(emulator,binary('AWS_MOCK_CLOUDMAP_BINARY'))
    api.update_instance_custom_health_status(ServiceId=service['Id'],InstanceId='two',Status='HEALTHY')
    assert values(query(host,port,'api.upgrade.test'))=={'192.0.2.1','192.0.2.2'}
    with sqlite3.connect(database) as db:
        assert not db.execute('PRAGMA foreign_key_check').fetchall()
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='discovery_dns_records'").fetchall()


def test_remote_namespace_stays_remote_when_route53_module_is_added(services,emulator,tmp_path):
    from test_cloudmap_route53_ownership import binary
    _,endpoint,rd=services('route53','--dns-bind','127.0.0.1:0')
    host,port=requests.get(endpoint+'/health',timeout=5).json()['dns_address'].rsplit(':',1)
    process,source,cd=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary('AWS_MOCK_SERVICEDISCOVERY_BINARY'))
    api=client(source);ns=namespace(api,'binding.test');zone=ns['Properties']['DnsProperties']['HostedZoneId']
    svc=api.create_service(Name='api',NamespaceId=ns['Id'],DnsConfig={'DnsRecords':[{'Type':'A','TTL':19}]})['Service']
    register(api,svc)
    process.kill();process.wait(timeout=15)
    process,_,_=emulator(executable=binary('AWS_MOCK_CLOUDMAP_BINARY'))
    register(api,svc,'two','192.0.2.2')
    assert values(query(host,int(port),'api.binding.test'))=={'192.0.2.1','192.0.2.2'}
    assert api.get_namespace(Id=ns['Id'])['Namespace']['Properties']['DnsProperties']['HostedZoneId']==zone
    assert route53(source).list_hosted_zones()['HostedZones']==[]
    with sqlite3.connect(cd) as db:
        assert db.execute('SELECT zone FROM discovery_namespaces WHERE id=?',[ns['Id']]).fetchone()==(None,)
        assert db.execute('SELECT namespace FROM discovery_remote_namespaces').fetchall()==[(ns['Id'],)]
        assert not db.execute('PRAGMA foreign_key_check').fetchall()
    for id in ['one','two']:operation(api,api.deregister_instance(ServiceId=svc['Id'],InstanceId=id))
    api.delete_service(Id=svc['Id']);operation(api,api.delete_namespace(Id=ns['Id']))
    assert route53(endpoint).list_hosted_zones()['HostedZones']==[]


def test_launcher_wires_independent_cloudmap_route53_and_ec2_without_docker(tmp_path,monkeypatch):
    from test_cloudmap_route53_ownership import binary
    source=binary('AWS_MOCK_SERVICEDISCOVERY_BINARY')
    command=[source,'stack','--data-dir',str(tmp_path)]
    for name in ['servicediscovery','route53','ec2']:
        command+=['--service',name+'='+binary('AWS_MOCK_'+name.upper()+'_BINARY')]
    monkeypatch.setenv('AWS_MOCK_DOCKER','/nonexistent/cloudmap-test-docker')
    monkeypatch.setenv('DOCKER_HOST','unix:///nonexistent/cloudmap-test-docker.sock')
    def start():
        with (tmp_path/'stack.log').open('a') as output:
            process=subprocess.Popen(command,stdout=output,stderr=output)
        def ready():
            assert process.poll() is None,(tmp_path/'stack.log').read_text()
            announcement=tmp_path/'endpoints.json'
            if announcement.exists():
                doc=json.loads(announcement.read_text())
                if doc['pid']==process.pid:return doc['services']
        try:return process,until(ready)
        except BaseException:
            process.terminate();process.wait(timeout=30);raise
    process,endpoints=start()
    try:
        assert set(endpoints)=={'servicediscovery','route53','ec2'}
        api=client(endpoints['servicediscovery']);ec2=aws_client(endpoints['ec2'],'ec2');r53=route53(endpoints['route53'])
        vpc=ec2.create_vpc(CidrBlock='10.91.0.0/16')['Vpc']['VpcId']
        ns=namespace(api,'launcher.internal','private',Vpc=vpc)
        service=api.create_service(Name='api',NamespaceId=ns['Id'],DnsConfig={'DnsRecords':[{'Type':'A','TTL':30}]})['Service']
        register(api,service)
        zone=ns['Properties']['DnsProperties']['HostedZoneId']
        expected=r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
        process.terminate();assert process.wait(timeout=30)==0
        process,restored=start();assert restored==endpoints
        assert r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']==expected
        operation(api,api.deregister_instance(ServiceId=service['Id'],InstanceId='one'))
        api.delete_service(Id=service['Id']);operation(api,api.delete_namespace(Id=ns['Id']))
        ec2.delete_vpc(VpcId=vpc)
    finally:
        process.terminate();process.wait(timeout=30)


def test_admission_wait_is_bounded_during_dependency_outage(independent,services,tmp_path):
    api,_,_,_,database,_,_,_=independent
    ns=namespace(api,'bounded.test')
    service=api.create_service(Name='api',NamespaceId=ns['Id'],DnsConfig={'DnsRecords':[{'Type':'A','TTL':30}]})['Service']
    publish(tmp_path,{'servicediscovery':services.endpoints['servicediscovery']})
    accepted=api.register_instance(ServiceId=service['Id'],InstanceId='one',Attributes={'AWS_INSTANCE_IPV4':'192.0.2.1'})
    start=time.monotonic()
    error('ResourceInUse',api.register_instance,ServiceId=service['Id'],InstanceId='two',Attributes={'AWS_INSTANCE_IPV4':'192.0.2.2'})
    assert 19<=time.monotonic()-start<30
    assert api.get_operation(OperationId=accepted['OperationId'])['Operation']['Status']=='PENDING'
    assert [i['Id'] for i in api.list_instances(ServiceId=service['Id'])['Instances']]==['one']
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM discovery_dns_jobs').fetchone()[0]==1
