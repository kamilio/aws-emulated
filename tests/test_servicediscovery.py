import json
import os
import sqlite3

import boto3
import dns.rcode
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError
from test_msk_lifecycle import client as aws_client
from test_route53 import client as route53, change, record
from test_route53_dns import query, values


def client(endpoint, region='us-east-1', key='test'):
    return boto3.client('servicediscovery',endpoint_url=endpoint,region_name=region,aws_access_key_id=key,aws_secret_access_key='test',config=Config(retries={'max_attempts':0},inject_host_prefix=False))


def start(emulator, binary=None):
    process, endpoint, database = emulator('--dns-bind','127.0.0.1:0',executable=binary)
    address=requests.get(endpoint+'/health',timeout=5).json()['dns_address']
    host, port=address.rsplit(':',1)
    return process, endpoint, database, host, int(port)


def operation(api, result):
    value=api.get_operation(OperationId=result['OperationId'])['Operation']
    assert value['Status']=='SUCCESS'
    return value['Targets']


def namespace(api, name, kind='HTTP', **kwargs):
    method={'HTTP':api.create_http_namespace,'DNS_PUBLIC':api.create_public_dns_namespace,'DNS_PRIVATE':api.create_private_dns_namespace}[kind]
    id=operation(api,method(Name=name,**kwargs))['NAMESPACE']
    return api.get_namespace(Id=id)['Namespace']


def test_http_cbor_and_json_lifecycle_idempotency_tags_discovery_and_restart(emulator,name):
    process,endpoint,database=emulator();api=client(endpoint)
    args=dict(Name=name,CreatorRequestId='namespace-request',Description='local',Tags=[{'Key':'team','Value':'dev'}])
    result=api.create_http_namespace(**args)
    assert api.create_http_namespace(**args)['OperationId']==result['OperationId']
    with pytest.raises(ClientError,match='DuplicateRequest'):api.create_http_namespace(**(args|{'Description':'changed'}))
    ns=api.get_namespace(Id=operation(api,result)['NAMESPACE'])['Namespace']
    assert ns['Type']=='HTTP' and ns['ServiceCount']==0 and ns['Properties']['HttpProperties']['HttpName']==name
    assert ns['CreateDate'].year>2020
    operation(api,api.update_http_namespace(Id=ns['Id'],Namespace={'Description':'updated'}))
    assert api.get_namespace(Id=ns['Id'])['Namespace']['Description']=='updated'
    svc=api.create_service(Name='worker',NamespaceId=ns['Arn'],HealthCheckCustomConfig={'FailureThreshold':5},Tags=[{'Key':'team','Value':'dev'}])['Service']
    assert svc['Type']=='HTTP' and svc['HealthCheckCustomConfig']['FailureThreshold']==1
    assert api.get_namespace(Id=ns['Id'])['Namespace']['ServiceCount']==1
    api.tag_resource(ResourceARN=svc['Arn'],Tags=[{'Key':'stage','Value':'local'}]);api.untag_resource(ResourceARN=svc['Arn'],TagKeys=['team'])
    assert api.list_tags_for_resource(ResourceARN=svc['Arn'])['Tags']==[{'Key':'stage','Value':'local'}]
    created=api.register_instance(ServiceId=svc['Arn'],InstanceId='task-1',CreatorRequestId='instance-request',Attributes={'stage':'local','AZ':'one'})
    assert api.register_instance(ServiceId=svc['Arn'],InstanceId='task-1',CreatorRequestId='instance-request',Attributes={'stage':'local','AZ':'one'})['OperationId']==created['OperationId']
    operation(api,created)
    api.register_instance(ServiceId=svc['Id'],InstanceId='task-2',Attributes={'stage':'local','AZ':'two','AWS_INIT_HEALTH_STATUS':'UNHEALTHY'})
    first=api.discover_instances(NamespaceName=name,ServiceName='worker',QueryParameters={'stage':'local'})
    assert [v['InstanceId'] for v in first['Instances']]==['task-1']
    assert api.discover_instances_revision(NamespaceName=name,ServiceName='worker')['InstancesRevision']==first['InstancesRevision']
    assert [v['InstanceId'] for v in api.discover_instances(NamespaceName=name,ServiceName='worker',OptionalParameters={'AZ':'two'},HealthStatus='ALL')['Instances']]==['task-2']
    assert len(api.discover_instances(NamespaceName=name,ServiceName='worker',OptionalParameters={'AZ':'missing'},HealthStatus='ALL')['Instances'])==2
    api.update_instance_custom_health_status(ServiceId=svc['Id'],InstanceId='task-1',Status='UNHEALTHY')
    assert api.discover_instances(NamespaceName=name,ServiceName='worker')['Instances']==[]
    assert len(api.discover_instances(NamespaceName=name,ServiceName='worker',HealthStatus='HEALTHY_OR_ELSE_ALL')['Instances'])==2
    assert api.get_instances_health_status(ServiceId=svc['Id'])['Status']=={'task-1':'UNHEALTHY','task-2':'UNHEALTHY'}
    assert api.discover_instances_revision(NamespaceName=name,ServiceName='worker')['InstancesRevision']==first['InstancesRevision']
    api.update_service_attributes(ServiceId=svc['Arn'],Attributes={'team':'local','version':'one'})
    api.update_service_attributes(ServiceId=svc['Id'],Attributes={'version':'two'})
    api.delete_service_attributes(ServiceId=svc['Id'],Attributes=['team'])
    assert api.get_service_attributes(ServiceId=svc['Id'])['ServiceAttributes']['Attributes']=={'version':'two'}
    for region,key in [('us-west-2','test'),('us-east-1','111111111111')]:
        isolated=client(endpoint,region,key)
        assert isolated.list_namespaces()['Namespaces']==[]
        with pytest.raises(ClientError,match='ServiceNotFound'):isolated.get_service(Id=svc['Arn'])
        with pytest.raises(ClientError,match='OperationNotFound'):isolated.get_operation(OperationId=result['OperationId'])
    raw=requests.post(endpoint,headers={'X-Amz-Target':'Route53AutoNaming_v20170314.GetService','Content-Type':'application/x-amz-json-1.1'},json={'Id':svc['Id']},timeout=5)
    assert raw.status_code==200 and raw.json()['Service']['InstanceCount']==2
    process.kill();process.wait(timeout=15);emulator()
    assert api.get_instance(ServiceId=svc['Id'],InstanceId='task-1')['Instance']['Attributes']=={'AZ':'one','stage':'local'}
    assert api.create_http_namespace(**args)['OperationId']==result['OperationId']
    with pytest.raises(ClientError,match='ResourceInUse'):api.delete_service(Id=svc['Id'])
    with pytest.raises(ClientError,match='ResourceInUse'):api.delete_namespace(Id=ns['Id'])
    for id in ['task-1','task-2']:operation(api,api.deregister_instance(ServiceId=svc['Id'],InstanceId=id))
    api.delete_service(Id=svc['Id']);operation(api,api.delete_namespace(Id=ns['Id']))
    assert api.list_namespaces()['Namespaces']==[]
    with sqlite3.connect(database) as db:assert db.execute('PRAGMA foreign_key_check').fetchall()==[]


def test_real_multivalue_dns_custom_health_route53_visibility_and_owned_deletion(emulator,name):
    process,endpoint,database,host,port=start(emulator);api=client(endpoint);r53=route53(endpoint)
    vpc=aws_client('ec2',endpoint).create_vpc(CidrBlock='10.84.0.0/16')['Vpc']['VpcId']
    ns=namespace(api,name+'.internal','DNS_PRIVATE',Vpc=vpc,Properties={'DnsProperties':{'SOA':{'TTL':75}}})
    zone=ns['Properties']['DnsProperties']['HostedZoneId'];fqdn='api.'+ns['Name']
    assert r53.get_hosted_zone(Id=zone)['VPCs']==[{'VPCRegion':'us-east-1','VPCId':vpc}]
    svc=api.create_service(Name='api',NamespaceId=ns['Id'],DnsConfig={'RoutingPolicy':'MULTIVALUE','DnsRecords':[{'Type':'A','TTL':42},{'Type':'AAAA','TTL':43}]},HealthCheckCustomConfig={'FailureThreshold':1})['Service']
    for i in range(10):operation(api,api.register_instance(ServiceId=svc['Id'],InstanceId=f'task-{i}',Attributes={'AWS_INSTANCE_IPV4':f'192.0.2.{i+1}','AWS_INSTANCE_IPV6':f'2001:db8::{i+1}'}))
    answer=query(host,port,fqdn,tcp=True)
    assert len(values(answer))==8 and answer.answer[0].ttl==42
    assert len(values(query(host,port,fqdn,'AAAA',tcp=True)))==8
    rows=[r for page in r53.get_paginator('list_resource_record_sets').paginate(HostedZoneId=zone,PaginationConfig={'PageSize':'1'}) for r in page['ResourceRecordSets']]
    assert len(rows)==22
    assert {v['SetIdentifier'] for v in rows if v['Type']=='A'}=={f'task-{i}' for i in range(10)}
    assert all(v['MultiValueAnswer'] for v in rows if v['Type'] in ('A','AAAA'))
    for i in range(8):api.update_instance_custom_health_status(ServiceId=svc['Id'],InstanceId=f'task-{i}',Status='UNHEALTHY')
    assert values(query(host,port,fqdn))=={'192.0.2.9','192.0.2.10'}
    assert r53.get_hosted_zone(Id=zone)['HostedZone']['ResourceRecordSetCount']==22
    for i in range(8,10):api.update_instance_custom_health_status(ServiceId=svc['Id'],InstanceId=f'task-{i}',Status='UNHEALTHY')
    assert len(values(query(host,port,fqdn,tcp=True)))==8
    with pytest.raises(ClientError):change(r53,zone,('UPSERT',record(fqdn,values=('192.0.2.222',))))
    with pytest.raises(ClientError):r53.delete_hosted_zone(Id=zone)
    operation(api,api.update_service(Id=svc['Id'],Service={'DnsConfig':{'DnsRecords':[{'Type':'A','TTL':61},{'Type':'AAAA','TTL':62}]}}))
    assert query(host,port,fqdn,tcp=True).answer[0].ttl==61
    process.kill();process.wait(timeout=15);_,_,_,host,port=start(emulator)
    assert len(values(query(host,port,fqdn,tcp=True)))==8
    for i in range(10):api.deregister_instance(ServiceId=svc['Id'],InstanceId=f'task-{i}')
    assert query(host,port,fqdn).rcode()==dns.rcode.NXDOMAIN
    api.delete_service(Id=svc['Id'])
    extra=record('manual.'+ns['Name'],values=('192.0.2.99',));change(r53,zone,('CREATE',extra))
    with pytest.raises(ClientError,match='HostedZoneNotEmpty'):api.delete_namespace(Id=ns['Id'])
    assert api.get_namespace(Id=ns['Id'])['Namespace']['Id']==ns['Id']
    assert values(query(host,port,'manual.'+ns['Name']))=={'192.0.2.99'}
    change(r53,zone,('DELETE',extra));api.delete_namespace(Id=ns['Id'])
    with pytest.raises(ClientError,match='NoSuchHostedZone'):r53.get_hosted_zone(Id=zone)


def test_weighted_cname_srv_glue_and_registration_rollback(emulator,name):
    _,endpoint,database,host,port=start(emulator);api=client(endpoint);r53=route53(endpoint)
    ns=namespace(api,name+'.test','DNS_PUBLIC');zone=ns['Properties']['DnsProperties']['HostedZoneId']
    svc=api.create_service(Name='alias',NamespaceId=ns['Id'],DnsConfig={'RoutingPolicy':'WEIGHTED','DnsRecords':[{'Type':'CNAME','TTL':35}]})['Service']
    for i in range(2):api.register_instance(ServiceId=svc['Id'],InstanceId=str(i),Attributes={'AWS_INSTANCE_CNAME':f'target-{i}.example.test'})
    seen=set()
    for _ in range(24):
        answer=values(query(host,port,'alias.'+ns['Name'],'CNAME'));assert len(answer)==1;seen|=answer
    assert seen=={'target-0.example.test.','target-1.example.test.'}
    srv=api.create_service(Name='_db._tcp',NamespaceId=ns['Id'],DnsConfig={'DnsRecords':[{'Type':'SRV','TTL':55}]})['Service']
    args=dict(ServiceId=srv['Id'],InstanceId='database',Attributes={'AWS_INSTANCE_IPV4':'192.0.2.10','AWS_INSTANCE_IPV6':'2001:db8::10','AWS_INSTANCE_PORT':'5432'})
    api.register_instance(**args)
    answer=query(host,port,'_db._tcp.'+ns['Name'],'SRV')
    assert values(answer)=={'1 1 5432 database._db._tcp.'+ns['Name']+'.'}
    assert {v.to_text() for row in answer.additional for v in row}=={'192.0.2.10','2001:db8::10'}
    before=api.get_instance(ServiceId=srv['Id'],InstanceId='database')['Instance']
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_registration BEFORE INSERT ON route53_service_records BEGIN SELECT RAISE(ABORT,'injected registration failure'); END")
    with pytest.raises(ClientError):api.register_instance(**(args|{'Attributes':args['Attributes']|{'AWS_INSTANCE_PORT':'6432'}}))
    assert api.get_instance(ServiceId=srv['Id'],InstanceId='database')['Instance']==before
    assert values(query(host,port,'_db._tcp.'+ns['Name'],'SRV'))==values(answer)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_registration')
    for options in [{'InstanceId':'x'*64},{'Attributes':{'AWS_INSTANCE_PORT':'5432'}},{'Attributes':args['Attributes']|{'AWS_INSTANCE_PORT':'70000'}}]:
        with pytest.raises(ClientError,match='InvalidInput'):api.register_instance(**(args|options))
    assert len(api.list_instances(ServiceId=srv['Id'])['Instances'])==1
    # A manually managed SRV target must survive a conflicting registration.
    manual=record('occupied._db._tcp.'+ns['Name'],values=('192.0.2.77',));change(r53,zone,('CREATE',manual))
    with pytest.raises(ClientError,match='ResourceInUse'):api.register_instance(**(args|{'InstanceId':'occupied'}))
    assert values(query(host,port,'occupied._db._tcp.'+ns['Name']))=={'192.0.2.77'}
    with pytest.raises(ClientError,match='InstanceNotFound'):api.get_instance(ServiceId=srv['Id'],InstanceId='occupied')
    assert len(api.list_instances(ServiceId=srv['Id'])['Instances'])==1
    change(r53,zone,('DELETE',manual))
    for id in ['0','1']:api.deregister_instance(ServiceId=svc['Id'],InstanceId=id)
    api.deregister_instance(ServiceId=srv['Id'],InstanceId='database')
    api.delete_service(Id=svc['Id']);api.delete_service(Id=srv['Id']);api.delete_namespace(Id=ns['Id'])


def test_pagination_filter_scope_validation_and_failed_mutations(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint)
    namespaces=[namespace(api,name+str(i)) for i in range(3)]
    first=api.list_namespaces(MaxResults=1);seen=[first['Namespaces'][0]['Id']];page=first
    while 'NextToken' in page:
        page=api.list_namespaces(MaxResults=1,NextToken=page['NextToken']);seen.extend(v['Id'] for v in page['Namespaces'])
    assert len(seen)==len(set(seen))==3
    for method,kwargs in [(api.list_namespaces,{'Filters':[{'Name':'NAME','Values':[name+'0']}]}),(api.list_services,{}),(client(endpoint,'us-west-2').list_namespaces,{})]:
        with pytest.raises(ClientError,match='InvalidInput'):method(NextToken=first['NextToken'],**kwargs)
    assert len(api.list_namespaces(Filters=[{'Name':'RESOURCE_OWNER','Values':['SELF']}])['Namespaces'])==3
    assert api.list_namespaces(Filters=[{'Name':'RESOURCE_OWNER','Values':['OTHER_ACCOUNTS']}])['Namespaces']==[]
    assert len(api.list_namespaces(Filters=[{'Name':'NAME','Values':[name],'Condition':'BEGINS_WITH'}])['Namespaces'])==3
    for f in [{'Name':'RESOURCE_OWNER','Values':['123456789012']},{'Name':'NAME','Values':[name],'Condition':'IN'},{'Name':'RESOURCE_OWNER','Values':['SELF'],'Condition':'BEGINS_WITH'}]:
        with pytest.raises(ClientError,match='InvalidInput'):api.list_namespaces(Filters=[f])
    svc=[api.create_service(Name='worker'+str(i),NamespaceId=namespaces[0]['Id'])['Service'] for i in range(3)]
    assert len(api.list_services(Filters=[{'Name':'NAMESPACE_ID','Values':[namespaces[0]['Arn']]},{'Name':'RESOURCE_OWNER','Values':['SELF']}])['Services'])==3
    assert api.list_services(Filters=[{'Name':'RESOURCE_OWNER','Values':['OTHER_ACCOUNTS']}])['Services']==[]
    pages=list(api.get_paginator('list_services').paginate(PaginationConfig={'PageSize':1}))
    assert {v['Id'] for page in pages for v in page['Services']}=={v['Id'] for v in svc}
    for i in range(4):api.register_instance(ServiceId=svc[0]['Id'],InstanceId='task-'+str(i),Attributes={'stage':'local'})
    assert len(api.discover_instances(NamespaceName=namespaces[0]['Name'],ServiceName='worker0',HealthStatus='UNHEALTHY')['Instances'])==4
    pages=list(api.get_paginator('list_instances').paginate(ServiceId=svc[0]['Id'],PaginationConfig={'PageSize':1}))
    assert [v['Id'] for page in pages for v in page['Instances']]==['task-'+str(i) for i in range(4)]
    token=pages[0]['NextToken']
    with pytest.raises(ClientError,match='InvalidInput'):api.list_instances(ServiceId=svc[1]['Id'],NextToken=token)
    health=api.get_instances_health_status(ServiceId=svc[0]['Id'],MaxResults=2)
    assert health['Status']=={'task-0':'UNKNOWN','task-1':'UNKNOWN'}
    assert api.get_instances_health_status(ServiceId=svc[0]['Id'],NextToken=health['NextToken'])['Status']=={'task-2':'UNKNOWN','task-3':'UNKNOWN'}
    assert len(api.list_operations(Filters=[{'Name':'TYPE','Values':['CREATE_NAMESPACE','REGISTER_INSTANCE'],'Condition':'IN'}])['Operations'])==7
    assert len(api.list_operations(Filters=[{'Name':'UPDATE_DATE','Values':['0','9999999999'],'Condition':'BETWEEN'}])['Operations'])==7
    for dates in [['nan','9999999999'],['garbage','9999999999'],['200','100']]:
        with pytest.raises(ClientError,match='InvalidInput'):api.list_operations(Filters=[{'Name':'UPDATE_DATE','Values':dates,'Condition':'BETWEEN'}])
    ns=namespace(api,name+'.test','DNS_PUBLIC');zone=ns['Properties']['DnsProperties']['HostedZoneId'];r53=route53(endpoint)
    args=dict(Name='bad',NamespaceId=ns['Id'],CreatorRequestId='retry-after-invalid',DnsConfig={'DnsRecords':[{'Type':'CNAME','TTL':30}]})
    with pytest.raises(ClientError,match='InvalidInput'):api.create_service(**args)
    created=api.create_service(**(args|{'DnsConfig':{'RoutingPolicy':'WEIGHTED','DnsRecords':[{'Type':'CNAME','TTL':30}]}}))['Service']
    assert api.create_service(**(args|{'DnsConfig':{'RoutingPolicy':'WEIGHTED','DnsRecords':[{'Type':'CNAME','TTL':30}]}}))['Service']['Id']==created['Id']
    with pytest.raises(ClientError,match='InvalidInput'):api.update_service(Id=created['Id'],Service={'Description':'should rollback','DnsConfig':{'DnsRecords':[{'Type':'A','TTL':20}]}})
    assert 'Description' not in api.get_service(Id=created['Id'])['Service']
    operation(api,api.update_public_dns_namespace(Id=ns['Id'],Namespace={'Description':'changed','Properties':{'DnsProperties':{'SOA':{'TTL':87}}}}))
    assert next(r for r in r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] if r['Type']=='SOA')['TTL']==87
    with pytest.raises(ClientError,match='InvalidInput'):api.update_public_dns_namespace(Id=ns['Id'],Namespace={'Description':'rollback','Properties':{'DnsProperties':{'SOA':{'TTL':2147483648}}}})
    assert api.get_namespace(Id=ns['Id'])['Namespace']['Description']=='changed'
    with sqlite3.connect(database) as db:assert db.execute('PRAGMA foreign_key_check').fetchall()==[]


def test_module_switch_preserves_dns_ownership_and_restores_registration(emulator,name):
    route53_binary=os.environ.get('AWS_MOCK_ROUTE53_ONLY_BINARY')
    discovery_binary=os.environ.get('AWS_MOCK_DISCOVERY_ROUTE53_BINARY')
    if not route53_binary or not discovery_binary:pytest.skip('Route 53-only and combined Cloud Map/Route 53 binaries are required')
    process,endpoint,database,host,port=start(emulator);api=client(endpoint);r53=route53(endpoint)
    ns=namespace(api,name+'.test','DNS_PUBLIC');zone=ns['Properties']['DnsProperties']['HostedZoneId']
    svc=api.create_service(Name='api',NamespaceId=ns['Id'],DnsConfig={'DnsRecords':[{'Type':'A','TTL':40}]},HealthCheckCustomConfig={'FailureThreshold':1})['Service']
    for id,ip in [('one','192.0.2.1'),('two','192.0.2.2')]:api.register_instance(ServiceId=svc['Id'],InstanceId=id,Attributes={'AWS_INSTANCE_IPV4':ip})
    api.update_instance_custom_health_status(ServiceId=svc['Id'],InstanceId='two',Status='UNHEALTHY')
    fqdn='api.'+ns['Name']
    assert values(query(host,port,fqdn))=={'192.0.2.1'}
    process.kill();process.wait(timeout=15);process,_,_,host,port=start(emulator,route53_binary)
    assert requests.get(endpoint+'/health',timeout=5).json()['services']=={'route53':'running'}
    assert values(query(host,port,fqdn))=={'192.0.2.1'}
    assert len(r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'])==4
    with pytest.raises(ClientError):change(r53,zone,('UPSERT',record(fqdn,values=('192.0.2.99',))))
    with pytest.raises(ClientError):r53.delete_hosted_zone(Id=zone)
    process.kill();process.wait(timeout=15);_,_,_,host,port=start(emulator,discovery_binary)
    assert set(requests.get(endpoint+'/health',timeout=5).json()['services'])=={'route53','servicediscovery'}
    assert api.get_instances_health_status(ServiceId=svc['Id'])['Status']=={'one':'HEALTHY','two':'UNHEALTHY'}
    api.update_instance_custom_health_status(ServiceId=svc['Id'],InstanceId='two',Status='HEALTHY')
    assert values(query(host,port,fqdn))=={'192.0.2.1','192.0.2.2'}
    for id in ['one','two']:api.deregister_instance(ServiceId=svc['Id'],InstanceId=id)
    api.delete_service(Id=svc['Id']);api.delete_namespace(Id=ns['Id'])
    with sqlite3.connect(database) as db:assert db.execute('PRAGMA foreign_key_check').fetchall()==[]


def test_cloud_map_and_direct_changes_share_zone_capacity(emulator):
    _, endpoint, _ = emulator()
    api, dns = client(endpoint), route53(endpoint)
    ns = namespace(api, 'capacity.test', 'DNS_PUBLIC')
    zone = ns['Properties']['DnsProperties']['HostedZoneId']
    service = api.create_service(Name='worker', NamespaceId=ns['Id'], DnsConfig={
        'RoutingPolicy': 'MULTIVALUE', 'DnsRecords': [{'Type': 'A', 'TTL': 30}]})['Service']
    for start_index in range(0, 9997, 1000):
        change(dns, zone, *(('CREATE', record(f'r{i}.capacity.test'))
                           for i in range(start_index, min(start_index + 1000, 9997))))
    args = dict(ServiceId=service['Id'], Attributes={'AWS_INSTANCE_IPV4': '192.0.2.1'})
    operation(api, api.register_instance(InstanceId='first', **args))
    assert dns.get_hosted_zone(Id=zone)['HostedZone']['ResourceRecordSetCount'] == 10000
    with pytest.raises(ClientError, match='InvalidChangeBatch'):
        change(dns, zone, ('CREATE', record('overflow.capacity.test')))
    args['Attributes'] = {'AWS_INSTANCE_IPV4': '192.0.2.2'}
    with pytest.raises(ClientError, match='ResourceLimitExceeded'):
        api.register_instance(InstanceId='second', **args)
    assert [i['Id'] for i in api.list_instances(ServiceId=service['Id'])['Instances']] == ['first']
    assert dns.get_hosted_zone_limit(HostedZoneId=zone, Type='MAX_RRSETS_BY_ZONE')['Count'] == 10000
    change(dns, zone, ('DELETE', record('r0.capacity.test')))
    operation(api, api.register_instance(InstanceId='second', **args))
    assert dns.get_hosted_zone_limit(HostedZoneId=zone, Type='MAX_RRSETS_BY_ZONE')['Count'] == 10000


def test_service_instance_capacity_replay_replacement_and_released_slot(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    ns = namespace(api, name)
    service = api.create_service(Name='worker', NamespaceId=ns['Id'])['Service']
    first = dict(ServiceId=service['Id'], InstanceId='task-0',
                 CreatorRequestId='first-instance', Attributes={'version': 'one'})
    created = api.register_instance(**first)
    operation(api, created)
    for i in range(1, 1000):
        api.register_instance(ServiceId=service['Id'], InstanceId=f'task-{i}', Attributes={'version': 'one'})
    assert api.get_service(Id=service['Id'])['Service']['InstanceCount'] == 1000
    lookup = dict(NamespaceName=name, ServiceName='worker')
    revision = api.discover_instances_revision(**lookup)['InstancesRevision']
    for options, expected in [({}, 100), ({'MaxResults': 1}, 1), ({'MaxResults': 1000}, 1000)]:
        response = api.discover_instances(**lookup, **options)
        assert response['InstancesRevision'] == revision
        assert len({item['InstanceId'] for item in response['Instances']}) == expected
    rejected = dict(ServiceId=service['Id'], InstanceId='overflow',
                    CreatorRequestId='retry-after-service-capacity', Attributes={'version': 'one'})
    with pytest.raises(ClientError, match='ResourceLimitExceeded'):
        api.register_instance(**rejected)
    with pytest.raises(ClientError, match='InstanceNotFound'):
        api.get_instance(ServiceId=service['Id'], InstanceId='overflow')
    assert api.get_service(Id=service['Id'])['Service']['InstanceCount'] == 1000
    assert api.discover_instances_revision(NamespaceName=name, ServiceName='worker')['InstancesRevision'] == revision
    assert api.register_instance(**first)['OperationId'] == created['OperationId']
    assert api.discover_instances_revision(NamespaceName=name, ServiceName='worker')['InstancesRevision'] == revision
    operation(api, api.register_instance(**(first | {
        'CreatorRequestId': 'replace-at-service-capacity', 'Attributes': {'version': 'two'}})))
    assert api.get_instance(ServiceId=service['Id'], InstanceId='task-0')['Instance']['Attributes'] == {'version': 'two'}
    assert api.get_service(Id=service['Id'])['Service']['InstanceCount'] == 1000
    other = api.create_service(Name='other', NamespaceId=ns['Id'])['Service']
    operation(api, api.register_instance(ServiceId=other['Id'], InstanceId='task-0', Attributes={'version': 'one'}))
    operation(api, api.deregister_instance(ServiceId=service['Id'], InstanceId='task-1'))
    assert api.get_service(Id=service['Id'])['Service']['InstanceCount'] == 999
    operation(api, api.register_instance(**rejected))
    assert api.get_instance(ServiceId=service['Id'], InstanceId='overflow')['Instance']['Attributes'] == rejected['Attributes']
    assert api.get_service(Id=service['Id'])['Service']['InstanceCount'] == 1000


def test_namespace_instance_capacity_shared_across_services_and_released_slot(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    ns = namespace(api, name)
    services = [api.create_service(Name=f'worker-{i}', NamespaceId=ns['Id'])['Service'] for i in range(3)]
    first = dict(ServiceId=services[0]['Id'], InstanceId='task-0',
                 CreatorRequestId='first-instance', Attributes={'version': 'one'})
    created = api.register_instance(**first)
    operation(api, created)
    for index, count in enumerate([800, 800, 400]):
        for i in range(1 if index == 0 else 0, count):
            api.register_instance(ServiceId=services[index]['Id'], InstanceId=f'task-{i}', Attributes={'version': 'one'})
    assert [api.get_service(Id=s['Id'])['Service']['InstanceCount'] for s in services] == [800, 800, 400]
    revisions = [api.discover_instances_revision(NamespaceName=name, ServiceName=s['Name'])['InstancesRevision'] for s in services]
    rejected = dict(ServiceId=services[2]['Id'], InstanceId='overflow',
                    CreatorRequestId='retry-after-namespace-capacity', Attributes={'version': 'one'})
    for service in services:
        with pytest.raises(ClientError, match='ResourceLimitExceeded'):
            api.register_instance(**(rejected | {'ServiceId': service['Id']}))
        with pytest.raises(ClientError, match='InstanceNotFound'):
            api.get_instance(ServiceId=service['Id'], InstanceId='overflow')
    assert [api.get_service(Id=s['Id'])['Service']['InstanceCount'] for s in services] == [800, 800, 400]
    assert [api.discover_instances_revision(NamespaceName=name, ServiceName=s['Name'])['InstancesRevision'] for s in services] == revisions
    assert api.register_instance(**first)['OperationId'] == created['OperationId']
    assert [api.discover_instances_revision(NamespaceName=name, ServiceName=s['Name'])['InstancesRevision'] for s in services] == revisions
    operation(api, api.register_instance(**(first | {
        'CreatorRequestId': 'replace-at-namespace-capacity', 'Attributes': {'version': 'two'}})))
    assert api.get_instance(ServiceId=services[0]['Id'], InstanceId='task-0')['Instance']['Attributes'] == {'version': 'two'}
    assert [api.get_service(Id=s['Id'])['Service']['InstanceCount'] for s in services] == [800, 800, 400]
    other_ns = namespace(api, name + '-other')
    other = api.create_service(Name='worker-0', NamespaceId=other_ns['Id'])['Service']
    operation(api, api.register_instance(ServiceId=other['Id'], InstanceId='task-0', Attributes={'version': 'one'}))
    assert api.get_service(Id=other['Id'])['Service']['InstanceCount'] == 1
    operation(api, api.deregister_instance(ServiceId=services[0]['Id'], InstanceId='task-1'))
    operation(api, api.register_instance(**rejected))
    assert api.get_instance(ServiceId=services[2]['Id'], InstanceId='overflow')['Instance']['Attributes'] == rejected['Attributes']
    assert [api.get_service(Id=s['Id'])['Service']['InstanceCount'] for s in services] == [799, 800, 401]


def test_namespace_capacity_spans_types_and_survives_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    first = api.create_http_namespace(Name='first', CreatorRequestId='first')
    identifier = operation(api, first)['NAMESPACE']
    for i in range(48):
        api.create_http_namespace(Name=f'ns-{i}')
    namespace(api, 'last.test', 'DNS_PUBLIC')
    process.terminate()
    assert process.wait(timeout=10) == 0
    emulator()
    assert api.create_http_namespace(Name='first', CreatorRequestId='first')['OperationId'] == first['OperationId']
    with pytest.raises(ClientError, match='NamespaceAlreadyExists'):
        api.create_http_namespace(Name='first')
    with pytest.raises(ClientError, match='ResourceLimitExceeded'):
        api.create_http_namespace(Name='overflow')
    retry = dict(Name='overflow.test', CreatorRequestId='retry')
    with pytest.raises(ClientError, match='ResourceLimitExceeded'):
        api.create_public_dns_namespace(**retry)
    assert route53(endpoint).get_hosted_zone_count()['HostedZoneCount'] == 1
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, key='222222222222')]:
        namespace(other, 'first')
    operation(api, api.delete_namespace(Id=identifier))
    operation(api, api.create_public_dns_namespace(**retry))
    assert route53(endpoint).get_hosted_zone_count()['HostedZoneCount'] == 2


def test_instance_attribute_quotas_preserve_previous_registration(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    ns = namespace(api, 'attributes')
    svc = api.create_service(Name='worker', NamespaceId=ns['Id'])['Service']
    key = dict(ServiceId=svc['Id'], InstanceId='task')
    custom = {f'key{i}': 'x' for i in range(30)}
    valid = dict(custom, AWS_INSTANCE_IPV4='192.0.2.1', AWS_INSTANCE_PORT='80')
    operation(api, api.register_instance(**key, Attributes=valid))
    assert api.get_instance(**key)['Instance']['Attributes'] == valid
    full = {str(i): 'x' * 999 for i in range(5)}
    operation(api, api.register_instance(**key, Attributes=full))
    for attrs in [dict(custom, extra='x'), {**full, '0': 'x' * 1000},
                  {'invalid key': 'x'}, {'key': ' leading'}, {'key': 'line\nbreak'}]:
        with pytest.raises(ClientError, match='InvalidInput'):
            api.register_instance(**key, Attributes=attrs)
        assert api.get_instance(**key)['Instance']['Attributes'] == full


@pytest.mark.parametrize('action', ['discover_instances', 'discover_instances_revision'])
def test_discovery_distinguishes_missing_namespace_and_service(emulator, action):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    args = dict(NamespaceName='workers', ServiceName='api')
    with pytest.raises(ClientError, match='NamespaceNotFound'):
        getattr(api, action)(**args)
    namespace(api, 'workers')
    with pytest.raises(ClientError, match='ServiceNotFound'):
        getattr(api, action)(**args)
    with pytest.raises(ClientError, match='InvalidInput'):
        getattr(api, action)(**(args | {'ServiceName': 'bad name'}))


def test_discovery_health_precedes_optional_filters_and_truncation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    ns = namespace(api, 'workers')
    svc = api.create_service(Name='api', NamespaceId=ns['Id'],
                             HealthCheckCustomConfig={'FailureThreshold': 1})['Service']
    for instance, version, location, status in [
            ('preferred', 'v1', 'east', 'UNHEALTHY'), ('other', 'v2', 'east', 'HEALTHY'),
            ('live-a', 'v1', 'west', 'HEALTHY'), ('live-b', 'v1', 'west', 'HEALTHY')]:
        api.register_instance(ServiceId=svc['Id'], InstanceId=instance,
                              Attributes={'version': version, 'location': location,
                                          'AWS_INIT_HEALTH_STATUS': status})
    args = dict(NamespaceName='workers', ServiceName='api', QueryParameters={'version': 'v1'},
                OptionalParameters={'location': 'east'})

    def discover(status, maximum=100):
        result = api.discover_instances(**args, HealthStatus=status, MaxResults=maximum)
        return {item['InstanceId'] for item in result['Instances']}

    for status in ['HEALTHY', 'HEALTHY_OR_ELSE_ALL']:
        assert discover(status) == {'live-a', 'live-b'}
    assert set.union(*(discover('HEALTHY', 1) for _ in range(40))) == {'live-a', 'live-b'}
    for status in ['UNHEALTHY', 'ALL']:
        assert discover(status) == {'preferred'}
    for instance in ['live-a', 'live-b']:
        api.update_instance_custom_health_status(ServiceId=svc['Id'], InstanceId=instance, Status='UNHEALTHY')
    assert discover('HEALTHY') == set()
    assert discover('HEALTHY_OR_ELSE_ALL') == {'preferred'}
    args['OptionalParameters'] = {'location': 'absent'}
    assert discover('HEALTHY_OR_ELSE_ALL') == {'preferred', 'live-a', 'live-b'}
