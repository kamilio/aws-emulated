"""Resolver SDK lifecycles and durable EC2 ownership across process failures."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests

from test_discovered_logs import services, until
from test_rds import client, error
from test_service_discovery import publish


def network(endpoint):
    ec2 = client(endpoint, 'ec2')
    vpc = ec2.create_vpc(CidrBlock='10.86.0.0/16')['Vpc']['VpcId']
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.86.{i}.0/24',
        AvailabilityZone=f'us-east-1{zone}')['Subnet']['SubnetId'] for i, zone in enumerate('ab')]
    group = ec2.create_security_group(VpcId=vpc, GroupName='resolver', Description='DNS')['GroupId']
    return ec2, vpc, subnets, group


def create(api, subnets, group, **values):
    request = dict(CreatorRequestId='endpoint-token', Name='forwarder', Direction='OUTBOUND',
        SecurityGroupIds=[group], IpAddresses=[{'SubnetId':subnet} for subnet in subnets],
        Tags=[{'Key':'Environment','Value':'dev'}])
    request.update(values)
    return api.create_resolver_endpoint(**request)['ResolverEndpoint']


def owned(ec2):
    return [row for row in ec2.describe_network_interfaces()['NetworkInterfaces']
        if row.get('RequesterId') == 'amazon-route53-resolver']


def raw(endpoint, action, values, account='test', service='Route53Resolver'):
    with requests.Session() as http:
        http.trust_env = False
        return http.post(endpoint, json=values, timeout=10, headers={
            'x-amz-target':service+'.'+action,
            'Authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/us-east-1/route53resolver/aws4_request, SignedHeaders=host, Signature=local'})


def test_endpoint_ownership_replay_restart_scope_and_delete(services):
    target, ec2_endpoint, ec2_database = services('ec2')
    source, endpoint, database = services('route53resolver')
    ec2, vpc, subnets, group = network(ec2_endpoint)
    api = client(endpoint, 'route53resolver')
    before = ec2.describe_subnets(SubnetIds=subnets)['Subnets']
    doc = create(api, subnets, group)
    assert doc['Status'] == 'OPERATIONAL' and doc['HostVPCId'] == vpc and doc['IpAddressCount'] == 2
    assert 'Tags' not in doc and 'IpAddresses' not in doc
    assert create(api, list(reversed(subnets)), group)['Id'] == doc['Id']
    error('ResourceExistsException', create, api=api, subnets=subnets, group=group, Name='conflicting')
    interfaces = owned(ec2)
    assert len(interfaces) == 2
    addresses = api.list_resolver_endpoint_ip_addresses(ResolverEndpointId=doc['Id'])['IpAddresses']
    assert {v['Ip'] for v in addresses} == {v['PrivateIpAddress'] for v in interfaces}
    assert all(v['Status'] == 'ATTACHED' for v in addresses)
    for interface in interfaces:
        assert interface['RequesterManaged'] and interface['Status'] == 'in-use'
        error('OperationNotPermitted', ec2.delete_network_interface, NetworkInterfaceId=interface['NetworkInterfaceId'])
        error('OperationNotPermitted', ec2.modify_network_interface_attribute,
            NetworkInterfaceId=interface['NetworkInterfaceId'], Description={'Value':'steal'})
        error('OperationNotPermitted', ec2.assign_private_ip_addresses,
            NetworkInterfaceId=interface['NetworkInterfaceId'], SecondaryPrivateIpAddressCount=1)
        error('DependencyViolation', ec2.delete_subnet, SubnetId=interface['SubnetId'])
    error('DependencyViolation', ec2.delete_security_group, GroupId=group)
    for other in [client(endpoint, 'route53resolver', account='111122223333'),
                  client(endpoint, 'route53resolver', region='eu-west-1')]:
        assert other.list_resolver_endpoints()['ResolverEndpoints'] == []
        error('ResourceNotFoundException', other.get_resolver_endpoint, ResolverEndpointId=doc['Id'])
    api.update_resolver_endpoint(ResolverEndpointId=doc['Id'], Name='renamed')
    addresses = api.list_resolver_endpoint_ip_addresses(ResolverEndpointId=doc['Id'])['IpAddresses']
    api.tag_resource(ResourceArn=doc['Arn'], Tags=[{'Key':'Owner','Value':'local'}])
    api.untag_resource(ResourceArn=doc['Arn'], TagKeys=['Environment'])
    assert api.list_tags_for_resource(ResourceArn=doc['Arn'])['Tags'] == [{'Key':'Owner','Value':'local'}]
    source.kill(); source.wait(timeout=10); services('route53resolver')
    target.kill(); target.wait(timeout=10); services('ec2')
    assert create(api, subnets, group)['Name'] == 'renamed'
    assert owned(ec2) == interfaces
    assert api.list_resolver_endpoint_ip_addresses(ResolverEndpointId=doc['Id'])['IpAddresses'] == addresses
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='ec2_resources'").fetchone()
    with sqlite3.connect(ec2_database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='resolver_resources'").fetchone()
    api.delete_resolver_endpoint(ResolverEndpointId=doc['Id'])
    assert owned(ec2) == [] and ec2.describe_subnets(SubnetIds=subnets)['Subnets'] == before
    for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_security_group(GroupId=group); ec2.delete_vpc(VpcId=vpc)


def test_rules_dnssec_managed_lists_pagination_and_tags(services):
    _, ec2_endpoint, _ = services('ec2')
    source, endpoint, _ = services('route53resolver')
    ec2, vpc, subnets, group = network(ec2_endpoint)
    api = client(endpoint, 'route53resolver')
    managed = api.list_firewall_domain_lists()['FirewallDomainLists']
    assert len(managed) == 4
    for item in managed:
        assert item['Id'] == 'rslvr-fdl-'+hashlib.sha256(('us-east-1|'+item['Name']).encode()).hexdigest()[:17]
        assert api.get_firewall_domain_list(FirewallDomainListId=item['Id'])['FirewallDomainList']['Arn'] == item['Arn']
        error('ResourceNotFoundException', api.delete_firewall_domain_list, FirewallDomainListId=item['Id'])
    custom = api.create_firewall_domain_list(CreatorRequestId='list',Name='custom')['FirewallDomainList']
    assert api.create_firewall_domain_list(CreatorRequestId='list',Name='changed')['FirewallDomainList'] == custom
    endpoint_doc = create(api, subnets, group)
    rule = api.create_resolver_rule(CreatorRequestId='forward', RuleType='FORWARD', Name='forward',
        DomainName='corp.internal', ResolverEndpointId=endpoint_doc['Id'], TargetIps=[{'Ip':'127.0.0.1','Port':1053}])['ResolverRule']
    system = api.create_resolver_rule(CreatorRequestId='system', RuleType='SYSTEM', DomainName='local.corp.internal')['ResolverRule']
    association = api.associate_resolver_rule(ResolverRuleId=rule['Id'],VPCId=vpc,Name='association')['ResolverRuleAssociation']
    assert api.associate_resolver_rule(ResolverRuleId=rule['Id'],VPCId=vpc)['ResolverRuleAssociation'] == association
    error('ResourceInUseException', api.delete_resolver_rule, ResolverRuleId=rule['Id'])
    error('ResourceInUseException', api.delete_resolver_endpoint, ResolverEndpointId=endpoint_doc['Id'])
    assert api.list_resolver_rules(Filters=[{'Name':'Type','Values':['SYSTEM']}])['ResolverRules'] == [system]
    first = api.list_resolver_rules(MaxResults=1)
    source.kill(); source.wait(timeout=10); services('route53resolver')
    second = api.list_resolver_rules(MaxResults=1, NextToken=first['NextToken'])
    assert {v['Id'] for v in first['ResolverRules']+second['ResolverRules']} == {rule['Id'],system['Id']}
    error('InvalidNextTokenException', api.list_resolver_rules, NextToken=first['NextToken'], Filters=[{'Name':'Type','Values':['FORWARD']}])
    config = api.get_resolver_dnssec_config(ResourceId=vpc)['ResolverDNSSECConfig']
    assert config['ValidationStatus'] == 'DISABLED'
    assert api.list_resolver_dnssec_configs()['ResolverDnssecConfigs'] == []
    enabled = api.update_resolver_dnssec_config(ResourceId=vpc,Validation='ENABLE')['ResolverDNSSECConfig']
    assert enabled['Id'] == config['Id'] and enabled['ValidationStatus'] == 'ENABLED'
    assert api.list_resolver_dnssec_configs()['ResolverDnssecConfigs'] == [enabled]
    api.update_resolver_dnssec_config(ResourceId=vpc,Validation='DISABLE')
    assert api.list_resolver_dnssec_configs()['ResolverDnssecConfigs'] == []
    api.update_resolver_rule(ResolverRuleId=rule['Id'], Config={'Name':'updated','TargetIps':[{'Ip':'127.0.0.2'}]})
    assert api.get_resolver_rule(ResolverRuleId=rule['Id'])['ResolverRule']['Name'] == 'updated'
    api.disassociate_resolver_rule(ResolverRuleId=rule['Id'],VPCId=vpc)
    api.delete_resolver_rule(ResolverRuleId=rule['Id']); api.delete_resolver_rule(ResolverRuleId=system['Id'])
    api.delete_resolver_endpoint(ResolverEndpointId=endpoint_doc['Id'])
    api.delete_firewall_domain_list(FirewallDomainListId=custom['Id'])


def test_explicit_addresses_reserved_first_and_failed_allocations_roll_back(services):
    _, ec2_endpoint, _ = services('ec2')
    _, endpoint, database = services('route53resolver')
    ec2, _, subnets, group = network(ec2_endpoint)
    api = client(endpoint, 'route53resolver')
    doc = create(api, subnets, group, IpAddresses=[{'SubnetId':subnets[0]}, {'SubnetId':subnets[0],'Ip':'10.86.0.4'}])
    ips = api.list_resolver_endpoint_ip_addresses(ResolverEndpointId=doc['Id'])['IpAddresses']
    assert {v['Ip'] for v in ips} == {'10.86.0.4','10.86.0.5'}
    error('InvalidRequestException', create, api=api, subnets=subnets, group=group,
        CreatorRequestId='conflict', IpAddresses=[{'SubnetId':subnets[1]}, {'SubnetId':subnets[0],'Ip':'10.86.0.4'}])
    assert len(owned(ec2)) == 2
    error('InvalidParameterException', create, api=api, subnets=subnets, group='sg-absent', CreatorRequestId='bad-group')
    assert len(api.list_resolver_endpoints()['ResolverEndpoints']) == 1
    def cleaned():
        with sqlite3.connect(database) as db: return db.execute('SELECT count(*) FROM resolver_network_intents').fetchone()[0] == 0
    until(cleaned)
    api.delete_resolver_endpoint(ResolverEndpointId=doc['Id'])
    assert owned(ec2) == []


def test_failed_resolver_commit_and_failed_ec2_release_recover(services):
    target, ec2_endpoint, ec2_database = services('ec2')
    source, endpoint, database = services('route53resolver')
    ec2, _, subnets, group = network(ec2_endpoint)
    api = client(endpoint, 'route53resolver')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_finish BEFORE UPDATE OF network ON resolver_resources BEGIN SELECT RAISE(FAIL,'checkpoint'); END")
    error('InternalError', create, api=api, subnets=subnets, group=group)
    assert len(owned(ec2)) == 2
    assert api.list_resolver_endpoints()['ResolverEndpoints'][0]['Status'] == 'CREATING'
    source.kill(); source.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_finish')
    services('route53resolver')
    doc = until(lambda: next((v for v in api.list_resolver_endpoints()['ResolverEndpoints'] if v['Status']=='OPERATIONAL'), None))
    assert create(api, subnets, group)['Id'] == doc['Id'] and len(owned(ec2)) == 2
    with sqlite3.connect(ec2_database) as db:
        db.execute("CREATE TRIGGER fail_release BEFORE UPDATE OF released ON ec2_resolver_networks BEGIN SELECT RAISE(FAIL,'release'); END")
    api.delete_resolver_endpoint(ResolverEndpointId=doc['Id'])
    assert api.get_resolver_endpoint(ResolverEndpointId=doc['Id'])['ResolverEndpoint']['Status'] == 'DELETING'
    assert len(owned(ec2)) == 2
    target.kill(); target.wait(timeout=10)
    with sqlite3.connect(ec2_database) as db: db.execute('DROP TRIGGER fail_release')
    services('ec2')
    until(lambda: api.list_resolver_endpoints()['ResolverEndpoints'] == [])
    assert owned(ec2) == []
    with sqlite3.connect(ec2_database) as db:
        owner, request = db.execute('SELECT owner,request FROM ec2_resolver_networks').fetchone()
    response = raw(ec2_endpoint, 'AcquireResolverNetwork', {'Owner':owner,'Network':json.loads(request)}, service='AwsEmulatedEc2')
    assert response.status_code == 400 and response.json()['__type'] == 'ResourceNotFoundException'
    assert owned(ec2) == []


def test_validation_failure_after_outage_does_not_retry_forever(services):
    target, ec2_endpoint, _ = services('ec2')
    _, endpoint, database = services('route53resolver')
    ec2, _, subnets, group = network(ec2_endpoint)
    target.kill(); target.wait(timeout=10)
    api = client(endpoint, 'route53resolver')
    error('InternalError', create, api=api, subnets=subnets, group='sg-absent')
    assert api.list_resolver_endpoints()['ResolverEndpoints'][0]['Status'] == 'CREATING'
    services('ec2')
    until(lambda: api.list_resolver_endpoints()['ResolverEndpoints'] == [])
    def cleaned():
        with sqlite3.connect(database) as db: return db.execute('SELECT count(*) FROM resolver_network_intents').fetchone()[0] == 0
    until(cleaned)
    assert owned(ec2) == []


def test_crash_after_remote_acquisition_preserves_exact_interfaces(services):
    _, ec2_endpoint, _ = services('ec2')
    source, endpoint, database = services('route53resolver')
    ec2, _, subnets, group = network(ec2_endpoint)
    api = client(endpoint, 'route53resolver')
    accepted, release = threading.Event(), threading.Event()
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_POST(self):
            body = self.rfile.read(int(self.headers['content-length']))
            with requests.Session() as http:
                http.trust_env = False
                response = http.post(ec2_endpoint, data=body,
                    headers={k:v for k,v in self.headers.items() if k.lower() != 'host'}, timeout=5)
            if self.headers.get('x-amz-target','').endswith('.AcquireResolverNetwork'):
                accepted.set(); release.wait(15)
            try:
                self.send_response(response.status_code); self.send_header('content-length',str(len(response.content)))
                self.end_headers(); self.wfile.write(response.content)
            except (BrokenPipeError, ConnectionResetError): pass
    proxy = ThreadingHTTPServer(('127.0.0.1',0),Handler)
    worker = threading.Thread(target=proxy.serve_forever,daemon=True); worker.start()
    publish(database.parent.parent, {'ec2':f'http://127.0.0.1:{proxy.server_port}','route53resolver':endpoint})
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(create, api, subnets, group)
            assert accepted.wait(10)
            interfaces = owned(ec2); assert len(interfaces) == 2
            assert api.list_resolver_endpoints()['ResolverEndpoints'][0]['Status'] == 'CREATING'
            source.kill(); source.wait(timeout=10); release.set()
            with pytest.raises(Exception): pending.result(timeout=10)
        services('route53resolver')
        doc = until(lambda: next((v for v in api.list_resolver_endpoints()['ResolverEndpoints'] if v['Status']=='OPERATIONAL'),None))
        assert owned(ec2) == interfaces and create(api, subnets, group)['Id'] == doc['Id']
        api.delete_resolver_endpoint(ResolverEndpointId=doc['Id'])
        assert owned(ec2) == []
    finally:
        release.set(); proxy.shutdown(); proxy.server_close(); worker.join(timeout=5)


def test_firewall_domain_updates_are_atomic_paginated_and_persistent(services):
    source, endpoint, _ = services('route53resolver')
    api = client(endpoint, 'route53resolver')
    doc = api.create_firewall_domain_list(CreatorRequestId='list',Name='deny')['FirewallDomainList']
    identifier = doc['Id']
    api.update_firewall_domains(FirewallDomainListId=identifier, Operation='REPLACE', Domains=['*.example.com','blocked.test','z.test'])
    first = api.list_firewall_domains(FirewallDomainListId=identifier,MaxResults=1)
    assert first['Domains'] == ['*.example.com']
    error('ValidationException',api.update_firewall_domains,FirewallDomainListId=identifier,Operation='REPLACE',Domains=['valid.test','bad..test'])
    assert api.get_firewall_domain_list(FirewallDomainListId=identifier)['FirewallDomainList']['DomainCount'] == 3
    api.update_firewall_domains(FirewallDomainListId=identifier,Operation='REMOVE',Domains=['*.example.com'])
    source.kill(); source.wait(timeout=10); services('route53resolver')
    assert api.list_firewall_domains(FirewallDomainListId=identifier,NextToken=first['NextToken'])['Domains'] == ['blocked.test','z.test']
    api.update_firewall_domains(FirewallDomainListId=identifier,Operation='ADD',Domains=['z.test','other.test'])
    assert api.get_firewall_domain_list(FirewallDomainListId=identifier)['FirewallDomainList']['DomainCount'] == 3
    api.delete_firewall_domain_list(FirewallDomainListId=identifier)
    error('ResourceNotFoundException',api.list_firewall_domains,FirewallDomainListId=identifier)


def test_cbor_codec_and_aws_cli_share_persistent_resources(services):
    from botocore.serialize import create_serializer
    from botocore.parsers import create_parser
    from test_logs_cli import cli
    _, endpoint, _ = services('route53resolver')
    api = client(endpoint, 'route53resolver')
    # Resolver currently advertises JSON in botocore. Exercise its RPC extension
    # explicitly with the SDK's Smithy codec instead of altering the service model.
    def rpc(action, values, corrupt=False):
        model = api.meta.service_model.operation_model(action)
        request = create_serializer('smithy-rpc-v2-cbor').serialize_to_request(values, model)
        with requests.Session() as http:
            http.trust_env = False
            response = http.post(endpoint+request['url_path'],headers=request['headers'],
                data=b'\xff' if corrupt else request['body'],timeout=5)
        assert response.headers['content-type'] == 'application/cbor'
        return create_parser('smithy-rpc-v2-cbor').parse({'headers':dict(response.headers),
            'body':response.content,'status_code':response.status_code},model.output_shape)
    doc = rpc('CreateResolverRule',dict(CreatorRequestId='cbor',RuleType='SYSTEM',DomainName='native.example.com',Tags=[{'Key':'Owner','Value':'cli'}]))['ResolverRule']
    assert rpc('ListTagsForResource',{'ResourceArn':doc['Arn']})['Tags'] == [{'Key':'Owner','Value':'cli'}]
    assert json.loads(cli(endpoint,'route53resolver','get-resolver-rule','--resolver-rule-id',doc['Id']))['ResolverRule'] == doc
    assert rpc('GetResolverRule',{'ResolverRuleId':'rslvr-rr-absent'})['Error']['Code'] == 'ResourceNotFoundException'
    assert rpc('ListResolverRules',{},corrupt=True)['Error']['Code'] == 'SerializationException'
    api.delete_resolver_rule(ResolverRuleId=doc['Id'])


def test_resolver_rpc_path_does_not_steal_s3_objects(emulator):
    _, endpoint, _ = emulator()
    s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket='service')
    key = 'Route53Resolver/operation/ListResolverRules'
    s3.put_object(Bucket='service', Key=key, Body=b'ordinary object')
    assert s3.get_object(Bucket='service', Key=key)['Body'].read() == b'ordinary object'
    s3.delete_object(Bucket='service', Key=key)
    s3.delete_bucket(Bucket='service')


def test_endpoint_ip_association_lifecycle_and_recovery(services):
    _, ec2_endpoint, _ = services('ec2')
    source, endpoint, database = services('route53resolver')
    ec2, _, subnets, group = network(ec2_endpoint)
    api = client(endpoint, 'route53resolver')
    doc = create(api, subnets, group)
    identifier = doc['Id']
    original = owned(ec2)
    original_ips = api.list_resolver_endpoint_ip_addresses(ResolverEndpointId=identifier)['IpAddresses']
    error('InvalidRequestException', api.disassociate_resolver_endpoint_ip_address,
        ResolverEndpointId=identifier, IpAddress={'IpId': original_ips[0]['IpId']})
    error('InvalidParameterException', api.associate_resolver_endpoint_ip_address,
        ResolverEndpointId=identifier, IpAddress={'SubnetId': 'subnet-missing'})
    assert owned(ec2) == original
    assert api.get_resolver_endpoint(ResolverEndpointId=identifier)['ResolverEndpoint']['Status'] == 'OPERATIONAL'
    for other in [client(endpoint, 'route53resolver', account='111122223333'),
                  client(endpoint, 'route53resolver', region='eu-west-1')]:
        error('ResourceNotFoundException', other.associate_resolver_endpoint_ip_address,
            ResolverEndpointId=identifier, IpAddress={'SubnetId': subnets[0]})
    added = api.associate_resolver_endpoint_ip_address(ResolverEndpointId=identifier,
        IpAddress={'SubnetId': subnets[0], 'Ip': '10.86.0.20'})['ResolverEndpoint']
    assert added['IpAddressCount'] == 3 and added['Status'] == 'OPERATIONAL'
    assert all(interface in owned(ec2) for interface in original)
    error('ResourceExistsException', api.associate_resolver_endpoint_ip_address,
        ResolverEndpointId=identifier, IpAddress={'SubnetId': subnets[0], 'Ip': '10.86.0.20'})
    error('ResourceNotFoundException', api.disassociate_resolver_endpoint_ip_address,
        ResolverEndpointId=identifier, IpAddress={'Ip': '10.86.0.99'})
    # An EC2 success followed by a resolver checkpoint failure must replay the
    # existing allocation when the resolver restarts.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_ip_finish BEFORE UPDATE OF network ON resolver_resources BEGIN SELECT RAISE(FAIL,'checkpoint'); END")
    error('InternalError', api.associate_resolver_endpoint_ip_address,
        ResolverEndpointId=identifier, IpAddress={'SubnetId': subnets[1]})
    interfaces = owned(ec2)
    assert len(interfaces) == 4
    source.kill(); source.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_ip_finish')
    services('route53resolver')
    until(lambda: api.get_resolver_endpoint(ResolverEndpointId=identifier)['ResolverEndpoint']['Status'] == 'OPERATIONAL')
    assert owned(ec2) == interfaces
    ips = api.list_resolver_endpoint_ip_addresses(ResolverEndpointId=identifier)['IpAddresses']
    assert len(ips) == 4
    automatic = next(v for v in ips if v['IpId'] not in {a['IpId'] for a in original_ips} and v['Ip'] != '10.86.0.20')
    removed = api.disassociate_resolver_endpoint_ip_address(ResolverEndpointId=identifier,
        IpAddress={'IpId': automatic['IpId']})['ResolverEndpoint']
    assert removed['IpAddressCount'] == 3
    removed = api.disassociate_resolver_endpoint_ip_address(ResolverEndpointId=identifier,
        IpAddress={'SubnetId': subnets[0], 'Ip': '10.86.0.20'})['ResolverEndpoint']
    assert removed['IpAddressCount'] == 2 and owned(ec2) == original
    assert {v['IpId'] for v in api.list_resolver_endpoint_ip_addresses(ResolverEndpointId=identifier)['IpAddresses']} == {v['IpId'] for v in original_ips}
    api.delete_resolver_endpoint(ResolverEndpointId=identifier)
    assert owned(ec2) == []
