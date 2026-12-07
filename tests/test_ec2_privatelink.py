import socket
import threading
import time

from test_sns import client
from test_ec2_acls import failure
from test_elbv2 import network
from test_elbv2_network import echo, exact, target, listener


def wait(predicate, timeout=15):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        result=predicate()
        if result:return result
        time.sleep(.05)
    raise AssertionError('condition timed out')


def connect(address):
    try:
        stream=socket.create_connection(address,timeout=1)
        if stream.recv(1)==b'A':return stream
        stream.close()
    except OSError:pass


def blocked(address):
    try:
        with socket.create_connection(address,timeout=.5) as stream:return stream.recv(1)==b''
    except OSError:return True


def setup(endpoint,port,accept=True):
    ec2=client(endpoint,'ec2');elb=client(endpoint,'elbv2')
    vpc,subnets=network(ec2)
    lb=elb.create_load_balancer(Name='private-network',Type='network',Subnets=subnets[:1])['LoadBalancers'][0]
    group=target(elb,vpc,port)
    elb.register_targets(TargetGroupArn=group['TargetGroupArn'],Targets=[{'Id':'127.0.0.1','Port':port}])
    entry=listener(elb,lb,group)
    svc=ec2.create_vpc_endpoint_service_configuration(NetworkLoadBalancerArns=[lb['LoadBalancerArn']],AcceptanceRequired=accept,ClientToken='service')['ServiceConfiguration']
    return ec2,elb,vpc,subnets,lb,entry,svc


def test_private_link_permissions_forwarding_flow_logs_restart_and_cleanup(emulator):
    process,endpoint,_=emulator()
    with echo() as (port,_):
        owner,elb,_,_,lb,entry,svc=setup(endpoint,port)
        consumer=client(endpoint,'ec2',account='222222222222');logs=client(endpoint,'logs',account='222222222222')
        vpc,subnets=network(consumer)
        sg=consumer.create_security_group(GroupName='endpoint',Description='Local endpoint',VpcId=vpc)['GroupId']
        consumer.authorize_security_group_ingress(GroupId=sg,IpPermissions=[{'IpProtocol':'tcp','FromPort':entry['Port'],'ToPort':entry['Port'],'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
        request=dict(VpcId=vpc,VpcEndpointType='Interface',ServiceName=svc['ServiceName'],SubnetIds=subnets[:1],SecurityGroupIds=[sg],ClientToken='endpoint')
        failure('InvalidServiceName',consumer.create_vpc_endpoint,**request)
        assert consumer.describe_vpc_endpoint_services(ServiceNames=[svc['ServiceName']])['ServiceDetails']==[]
        added=owner.modify_vpc_endpoint_service_permissions(ServiceId=svc['ServiceId'],AddAllowedPrincipals=['arn:aws:iam::222222222222:root'])
        assert added['ReturnValue']
        assert owner.describe_vpc_endpoint_service_permissions(ServiceId=svc['ServiceId'])['AllowedPrincipals'][0]['Principal']=='arn:aws:iam::222222222222:root'
        assert consumer.describe_vpc_endpoint_services(Filters=[{'Name':'service-type','Values':['Interface']}])['ServiceDetails'][0]['Owner']=='000000000000'
        e=consumer.create_vpc_endpoint(**request)['VpcEndpoint'];eid=e['VpcEndpointId'];eni=e['NetworkInterfaceIds'][0]
        assert e['State']=='pendingAcceptance'
        assert consumer.create_vpc_endpoint(**request)['VpcEndpoint']['VpcEndpointId']==eid
        failure('IdempotentParameterMismatch',consumer.create_vpc_endpoint,**dict(request,SubnetIds=subnets[1:]))
        address=(e['DnsEntries'][0]['DnsName'],entry['Port'])
        assert blocked(address)
        failure('OperationNotPermitted',consumer.delete_network_interface,NetworkInterfaceId=eni)
        failure('ResourceInUse',elb.delete_load_balancer,LoadBalancerArn=lb['LoadBalancerArn'])
        assert owner.delete_vpc_endpoint_service_configurations(ServiceIds=[svc['ServiceId']])['Unsuccessful'][0]['Error']['Code']=='DependencyViolation'
        result=owner.accept_vpc_endpoint_connections(ServiceId=svc['ServiceId'],VpcEndpointIds=[eid]);assert not result['Unsuccessful']
        assert owner.describe_vpc_endpoint_connections(Filters=[{'Name':'vpc-endpoint-id','Values':[eid]}])['VpcEndpointConnections'][0]['VpcEndpointState']=='available'
        logs.create_log_group(logGroupName='network-flows')
        log_request=dict(ResourceIds=[vpc],ResourceType='VPC',TrafficType='ALL',LogGroupName='network-flows',DeliverLogsPermissionArn='arn:aws:iam::222222222222:role/flow-logs',MaxAggregationInterval=60,ClientToken='flow')
        fl=consumer.create_flow_logs(**log_request)['FlowLogIds'][0]
        assert consumer.create_flow_logs(**log_request)['FlowLogIds']==[fl]
        assert consumer.describe_flow_logs(Filters=[{'Name':'resource-id','Values':[vpc]}])['FlowLogs'][0]['MaxAggregationInterval']==60
        with wait(lambda:connect(address)) as stream:
            payload=bytes(range(256))*4096
            writer=threading.Thread(target=lambda:(stream.sendall(payload),stream.shutdown(socket.SHUT_WR)))
            writer.start();assert exact(stream,len(payload))==payload;writer.join(timeout=5);assert not writer.is_alive()
        consumer.revoke_security_group_ingress(GroupId=sg,IpPermissions=[{'IpProtocol':'tcp','FromPort':entry['Port'],'ToPort':entry['Port'],'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
        assert blocked(address)
        # Real sixty-second aggregation, including ACCEPT and REJECT traffic.
        def events():
            rows=logs.filter_log_events(logGroupName='network-flows')['events']
            return rows if any(' REJECT ' in r['message'] for r in rows) and any(' ACCEPT ' in r['message'] for r in rows) else None
        rows=wait(events,70)
        accepted=[r['message'].split() for r in rows if ' ACCEPT ' in r['message']]
        assert sum(int(r[9]) for r in accepted)>=2*len(payload)
        assert all(r[2]==eni and r[13]=='OK' for r in accepted)
        consumer.authorize_security_group_ingress(GroupId=sg,IpPermissions=[{'IpProtocol':'tcp','FromPort':entry['Port'],'ToPort':entry['Port'],'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
        process.kill();process.wait(timeout=15);emulator()
        with wait(lambda:connect(address)) as stream:
            stream.sendall(b'restarted');assert exact(stream,9)==b'restarted'
            owner.reject_vpc_endpoint_connections(ServiceId=svc['ServiceId'],VpcEndpointIds=[eid])
            wait(lambda:blocked(address))
            assert stream.recv(1)==b''
        owner.modify_vpc_endpoint_service_permissions(ServiceId=svc['ServiceId'],RemoveAllowedPrincipals=['arn:aws:iam::222222222222:root'])
        assert consumer.describe_vpc_endpoint_services(ServiceNames=[svc['ServiceName']])['ServiceDetails']==[]
        assert not consumer.delete_vpc_endpoints(VpcEndpointIds=[eid])['Unsuccessful']
        assert consumer.describe_network_interfaces(Filters=[{'Name':'network-interface-id','Values':[eni]}])['NetworkInterfaces']==[]
        assert not consumer.delete_flow_logs(FlowLogIds=[fl])['Unsuccessful']
        assert not owner.delete_vpc_endpoint_service_configurations(ServiceIds=[svc['ServiceId']])['Unsuccessful']
        elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])


def test_modify_endpoint_enis_and_service_validation(emulator):
    _,endpoint,_=emulator()
    with echo() as (port,_):
        ec2,elb,vpc,subnets,lb,entry,svc=setup(endpoint,port,False)
        failure('NotImplemented',ec2.create_vpc_endpoint_service_configuration,NetworkLoadBalancerArns=[lb['LoadBalancerArn']],PrivateDnsName='private.example')
        e=ec2.create_vpc_endpoint(VpcId=vpc,VpcEndpointType='Interface',ServiceName=svc['ServiceName'],SubnetIds=subnets[:1])['VpcEndpoint']
        eid=e['VpcEndpointId'];first=e['NetworkInterfaceIds'][0]
        ec2.modify_vpc_endpoint(VpcEndpointId=eid,AddSubnetIds=subnets[1:])
        e=ec2.describe_vpc_endpoints(VpcEndpointIds=[eid])['VpcEndpoints'][0]
        assert len(e['NetworkInterfaceIds'])==2
        failure('NotImplemented',ec2.modify_vpc_endpoint,VpcEndpointId=eid,PrivateDnsEnabled=True)
        ec2.modify_vpc_endpoint(VpcEndpointId=eid,RemoveSubnetIds=subnets[:1])
        e=ec2.describe_vpc_endpoints(VpcEndpointIds=[eid])['VpcEndpoints'][0]
        assert len(e['NetworkInterfaceIds'])==1 and first not in e['NetworkInterfaceIds']
        failure('InvalidParameterValue',ec2.modify_vpc_endpoint,VpcEndpointId=eid,RemoveSubnetIds=subnets[1:])
        failure('NotImplemented',ec2.create_flow_logs,ResourceIds=[vpc],ResourceType='VPC',TrafficType='ALL',LogDestinationType='s3',LogDestination='arn:aws:s3:::flows')
        failure('NotImplemented',ec2.create_flow_logs,ResourceIds=[vpc],ResourceType='VPC',TrafficType='ALL',LogGroupName='flows',DeliverLogsPermissionArn='arn:aws:iam::000000000000:role/flows',LogFormat='${not-a-field}')


def test_permission_ids_survive_duplicate_adds_removal_and_restart(emulator):
    process, endpoint, database = emulator()
    with echo() as (port, _):
        owner, _, _, _, _, _, service = setup(endpoint, port)
        service_id = service['ServiceId']
        account = 'arn:aws:iam::222222222222:root'
        added = owner.modify_vpc_endpoint_service_permissions(ServiceId=service_id, AddAllowedPrincipals=[account, '*'])['AddedPrincipals']
        assert len({row['ServicePermissionId'] for row in added}) == 2
        assert all(row['ServicePermissionId'].startswith('vpce-svc-perm-') for row in added)
        def rows():
            return owner.describe_vpc_endpoint_service_permissions(ServiceId=service_id)['AllowedPrincipals']
        assert rows() == added
        assert owner.modify_vpc_endpoint_service_permissions(ServiceId=service_id, AddAllowedPrincipals=[account, '*'])['AddedPrincipals'] == added
        process.terminate(); process.wait(timeout=15); emulator()
        assert rows() == added
        owner.modify_vpc_endpoint_service_permissions(ServiceId=service_id, RemoveAllowedPrincipals=[account])
        assert [row['Principal'] for row in rows()] == ['*']
        replaced = owner.modify_vpc_endpoint_service_permissions(ServiceId=service_id, AddAllowedPrincipals=[account])['AddedPrincipals'][0]
        assert replaced['ServicePermissionId'] not in {row['ServicePermissionId'] for row in added}
        # Existing on-disk services gain stable IDs without losing grants.
        import sqlite3
        with sqlite3.connect(database) as db:
            db.execute("UPDATE ec2_resources SET attributes=json_remove(attributes,'$.permissionIds') WHERE kind='vpc-endpoint-service' AND id=?", (service_id,))
        migrated = rows()
        assert {row['Principal'] for row in migrated} == {account, '*'}
        assert rows() == migrated


def test_nlb_private_link_enforcement_setting_roundtrips(emulator):
    _, endpoint, _ = emulator()
    ec2 = client(endpoint, 'ec2'); elb = client(endpoint, 'elbv2')
    vpc, subnets = network(ec2)
    sg = ec2.create_security_group(GroupName='load-balancer', Description='Load balancer', VpcId=vpc)['GroupId']
    lb = elb.create_load_balancer(Name='permission-setting', Type='network', Subnets=subnets[:1], SecurityGroups=[sg])['LoadBalancers'][0]
    field = 'EnforceSecurityGroupInboundRulesOnPrivateLinkTraffic'
    assert lb[field] == 'on'
    result = elb.set_security_groups(LoadBalancerArn=lb['LoadBalancerArn'], SecurityGroups=[sg], **{field: 'off'})
    assert result[field] == 'off'
    assert elb.describe_load_balancers(LoadBalancerArns=[lb['LoadBalancerArn']])['LoadBalancers'][0][field] == 'off'
    failure('ValidationError', elb.set_security_groups, LoadBalancerArn=lb['LoadBalancerArn'], SecurityGroups=[sg], **{field: 'invalid'})
    assert elb.describe_load_balancers(LoadBalancerArns=[lb['LoadBalancerArn']])['LoadBalancers'][0][field] == 'off'


def test_external_service_mock_registration_update_and_ownership(emulator):
    import requests
    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials
    from test_elbv2 import free_port
    import json

    _, endpoint, _ = emulator()
    ec2 = client(endpoint, 'ec2')
    service = 'com.amazonaws.vpce.us-east-1.vpce-svc-0123456789abcdef0'
    logical = free_port()
    def register(target, account='000000000000'):
        request = AWSRequest(method='POST', url=endpoint, data=json.dumps({'ServiceName':service,'Target':target,'Port':logical}),
            headers={'X-Amz-Target':'AwsEmulatedEc2.RegisterMockVpcEndpointService','Content-Type':'application/x-amz-json-1.1'})
        SigV4Auth(Credentials(account, 'test'), 'ec2', 'us-east-1').add_auth(request)
        return requests.post(endpoint, headers=dict(request.headers), data=request.body, timeout=5)
    assert register('203.0.113.1:80').status_code == 400
    with echo() as (first, _), echo(b'B') as (second, _):
        registered = register(f'127.0.0.1:{first}')
        assert registered.status_code == 200, registered.text
        assert register(f'127.0.0.1:{first}', '222222222222').status_code == 400
        vpc, subnets = network(ec2)
        sg = ec2.create_security_group(VpcId=vpc,GroupName='mock',Description='mock endpoint')['GroupId']
        ec2.authorize_security_group_ingress(GroupId=sg,IpPermissions=[{'IpProtocol':'tcp','FromPort':logical,'ToPort':logical,'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
        e = ec2.create_vpc_endpoint(VpcId=vpc,VpcEndpointType='Interface',ServiceName=service,SubnetIds=subnets[:1],SecurityGroupIds=[sg])['VpcEndpoint']
        assert e['State'] == 'pendingAcceptance'
        ec2.accept_vpc_endpoint_connections(ServiceId=registered.json()['ServiceId'],VpcEndpointIds=[e['VpcEndpointId']])
        address = (e['DnsEntries'][0]['DnsName'],logical)
        with wait(lambda:connect(address)) as stream:
            stream.sendall(b'mocked'); assert exact(stream,6) == b'mocked'
        assert register(f'127.0.0.1:{second}').status_code == 200
        def updated():
            try:
                with socket.create_connection(address,timeout=1) as stream:
                    return stream.recv(1) == b'B'
            except OSError: return False
        wait(updated)
        assert ec2.describe_vpc_endpoints(VpcEndpointIds=[e['VpcEndpointId']])['VpcEndpoints'][0]['State'] == 'available'
