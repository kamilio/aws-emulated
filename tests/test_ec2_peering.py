import json
import os
import sqlite3

import pytest
from test_ec2_acls import client, failure


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))


def read(ec2, identifier):
    return ec2.describe_vpc_peering_connections(VpcPeeringConnectionIds=[identifier])['VpcPeeringConnections'][0]


def create(ec2, vpc, peer, **kwargs):
    return ec2.create_vpc_peering_connection(VpcId=vpc, PeerVpcId=peer, **kwargs)['VpcPeeringConnection']


@pytest.mark.parametrize('account,region', [('123456789012','us-east-1'),('234567890123','us-east-1'),('123456789012','us-west-2'),('234567890123','us-west-2')])
def test_peering_views_routes_tags_options_and_restart(emulator, account, region):
    process, endpoint, _ = start(emulator)
    a, b = client(endpoint), client(endpoint, account=account, region=region)
    same = account == '123456789012' and region == 'us-east-1'
    va = a.create_vpc(CidrBlock='10.61.0.0/16')['Vpc']['VpcId']
    vb = b.create_vpc(CidrBlock='10.62.0.0/16')['Vpc']['VpcId']
    pcx = create(a, va, vb, PeerOwnerId=account, PeerRegion=region, TagSpecifications=[{'ResourceType':'vpc-peering-connection','Tags':[{'Key':'Name','Value':'requester'}]}])
    identifier = pcx['VpcPeeringConnectionId']
    args = dict(VpcPeeringConnectionId=identifier)
    assert pcx['Status']['Code'] == 'pending-acceptance'
    assert pcx['ExpirationTime']
    assert pcx['RequesterVpcInfo']['OwnerId'] == '123456789012'
    assert pcx['AccepterVpcInfo']['Region'] == region
    assert read(b, identifier)['Tags'] == (pcx['Tags'] if same else [])
    b.create_tags(Resources=[identifier],Tags=[{'Key':'Name','Value':'accepter'}])
    assert read(a,identifier)['Tags'] == [{'Key':'Name','Value':'accepter' if same else 'requester'}]
    assert b.describe_tags(Filters=[{'Name':'resource-id','Values':[identifier]}])['Tags'][0]['ResourceType'] == 'vpc-peering-connection'
    for name, value in [('vpc-peering-connection-id',identifier),('status-code','pending-*'),('accepter-vpc-info.vpc-id',vb),('requester-vpc-info.owner-id','123456789012'),('accepter-vpc-info.region',region),('tag:Name','accepter')]:
        assert b.describe_vpc_peering_connections(Filters=[{'Name':name,'Values':[value]}])['VpcPeeringConnections'][0]['VpcPeeringConnectionId'] == identifier
    for outsider in [client(endpoint,account='345678901234'),client(endpoint,region='eu-west-1')]:
        failure('InvalidVpcPeeringConnectionID.NotFound',read,ec2=outsider,identifier=identifier)
        failure('InvalidVpcPeeringConnectionID.NotFound',outsider.accept_vpc_peering_connection,**args)
    failure('VpcPeeringConnectionAlreadyExists',create,ec2=b,vpc=vb,peer=va,PeerOwnerId='123456789012',PeerRegion='us-east-1')
    table = a.describe_route_tables(Filters=[{'Name':'vpc-id','Values':[va]}])['RouteTables'][0]['RouteTableId']
    route_args = dict(RouteTableId=table, DestinationCidrBlock='10.62.0.0/16')
    a.create_route(**route_args,**args)
    def route():
        return next(r for r in a.describe_route_tables(RouteTableIds=[table])['RouteTables'][0]['Routes'] if r['DestinationCidrBlock'] == '10.62.0.0/16')
    assert route()['State'] == 'blackhole'
    if not same:
        failure('OperationNotPermitted',a.accept_vpc_peering_connection,**args)
        failure('OperationNotPermitted',b.delete_vpc_peering_connection,**args)
    b.accept_vpc_peering_connection(**args)
    assert route()['State'] == 'active'
    assert read(a,identifier)['Status']['Code'] == read(b,identifier)['Status']['Code'] == 'active'
    assert 'ExpirationTime' not in read(a,identifier)
    failure('InvalidStateTransition',b.accept_vpc_peering_connection,**args)
    a.modify_vpc_peering_connection_options(**args,RequesterPeeringConnectionOptions={'AllowDnsResolutionFromRemoteVpc':True})
    b.modify_vpc_peering_connection_options(**args,AccepterPeeringConnectionOptions={'AllowDnsResolutionFromRemoteVpc':True})
    if not same:
        failure('OperationNotPermitted',a.modify_vpc_peering_connection_options,**args,RequesterPeeringConnectionOptions={'AllowDnsResolutionFromRemoteVpc':False},AccepterPeeringConnectionOptions={'AllowDnsResolutionFromRemoteVpc':False})
    failure('NotImplemented',a.modify_vpc_peering_connection_options,**args,RequesterPeeringConnectionOptions={'AllowDnsResolutionFromRemoteVpc':False,'AllowEgressFromLocalVpcToRemoteClassicLink':True})
    process.kill();process.wait(timeout=15);start(emulator)
    for ec2 in [a,b]:
        state = read(ec2,identifier)
        assert state['RequesterVpcInfo']['PeeringOptions']['AllowDnsResolutionFromRemoteVpc']
        assert state['AccepterVpcInfo']['PeeringOptions']['AllowDnsResolutionFromRemoteVpc']
    b.delete_vpc(VpcId=vb)
    assert read(a,identifier)['Status']['Code'] == 'deleted'
    assert route()['State'] == 'blackhole'
    a.delete_vpc_peering_connection(**args)
    a.delete_route(**route_args)
    a.delete_vpc(VpcId=va)


def test_peering_rejection_overlap_expiration_and_validation(emulator):
    _,endpoint,database = start(emulator);ec2=client(endpoint)
    vpcs = [ec2.create_vpc(CidrBlock=cidr)['Vpc']['VpcId'] for cidr in ['10.61.0.0/16','10.62.0.0/16','10.61.0.0/24']]
    a,b,overlap=vpcs
    failure('InvalidParameterValue',create,ec2=ec2,vpc=a,peer=a)
    for kwargs in [{'PeerOwnerId':'bad'},{'PeerRegion':'us-gov-east-1'},{'PeerRegion':'invalid'}]:
        failure('InvalidParameterValue',create,ec2=ec2,vpc=a,peer=b,**kwargs)
    failure('InvalidVpcID.NotFound',create,ec2=ec2,vpc=a,peer='vpc-0123456789abcdef0')
    assert not ec2.describe_vpc_peering_connections()['VpcPeeringConnections']
    failed = create(ec2,a,overlap)
    assert failed['Status']['Code'] == 'failed'
    failure('InvalidStateTransition',ec2.accept_vpc_peering_connection,VpcPeeringConnectionId=failed['VpcPeeringConnectionId'])
    rejected = create(ec2,a,b)['VpcPeeringConnectionId']
    ec2.reject_vpc_peering_connection(VpcPeeringConnectionId=rejected)
    assert read(ec2,rejected)['Status']['Code'] == 'rejected'
    expired = create(ec2,a,b)['VpcPeeringConnectionId']
    with sqlite3.connect(database) as db:
        document=json.loads(db.execute('SELECT document FROM ec2_resources WHERE id=?',(expired,)).fetchone()[0]);document['expirationTime']='2000-01-01T00:00:00Z'
        db.execute('UPDATE ec2_resources SET document=? WHERE id=?',(json.dumps(document),expired))
    assert read(ec2,expired)['Status']['Code'] == 'expired'
    deleted = create(ec2,a,b)['VpcPeeringConnectionId'];ec2.delete_vpc_peering_connection(VpcPeeringConnectionId=deleted)
    assert read(ec2,deleted)['Status']['Code'] == 'deleted'
    active = create(ec2,a,b)['VpcPeeringConnectionId'];ec2.accept_vpc_peering_connection(VpcPeeringConnectionId=active)
    unrelated=ec2.create_vpc(CidrBlock='10.63.0.0/16')['Vpc']['VpcId'];vpcs.append(unrelated)
    table=ec2.describe_route_tables(Filters=[{'Name':'vpc-id','Values':[unrelated]}])['RouteTables'][0]['RouteTableId']
    failure('InvalidParameterValue',ec2.create_route,RouteTableId=table,DestinationCidrBlock='10.61.0.0/16',VpcPeeringConnectionId=active)
    for i in range(3):
        identifier=create(ec2,a,unrelated)['VpcPeeringConnectionId'];ec2.delete_vpc_peering_connection(VpcPeeringConnectionId=identifier)
    first=ec2.describe_vpc_peering_connections(MaxResults=5)
    second=ec2.describe_vpc_peering_connections(MaxResults=5,NextToken=first['NextToken'])
    assert len(first['VpcPeeringConnections']) == 5 and len(second['VpcPeeringConnections']) == 3
    assert len({v['VpcPeeringConnectionId'] for v in first['VpcPeeringConnections']+second['VpcPeeringConnections']}) == 8
    for vpc in vpcs:ec2.delete_vpc(VpcId=vpc)


def test_peering_cross_scope_writes_are_atomic(emulator):
    _,endpoint,database=start(emulator);a=client(endpoint);b=client(endpoint,account='234567890123')
    va=a.create_vpc(CidrBlock='10.61.0.0/16')['Vpc']['VpcId'];vb=b.create_vpc(CidrBlock='10.62.0.0/16')['Vpc']['VpcId']
    def trigger():
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fail_peering BEFORE INSERT ON ec2_resources WHEN NEW.kind='vpc-peering-connection' AND NEW.account='234567890123' BEGIN SELECT RAISE(ABORT,'injected'); END")
    def drop():
        with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_peering')
    trigger()
    failure('InternalError',create,ec2=a,vpc=va,peer=vb,PeerOwnerId='234567890123')
    for ec2 in [a,b]:assert not ec2.describe_vpc_peering_connections()['VpcPeeringConnections']
    drop();identifier=create(a,va,vb,PeerOwnerId='234567890123')['VpcPeeringConnectionId'];trigger()
    failure('InternalError',b.accept_vpc_peering_connection,VpcPeeringConnectionId=identifier)
    for ec2 in [a,b]:assert read(ec2,identifier)['Status']['Code'] == 'pending-acceptance'
    drop();b.accept_vpc_peering_connection(VpcPeeringConnectionId=identifier);trigger()
    failure('InternalError',a.delete_vpc,VpcId=va)
    assert a.describe_vpcs(VpcIds=[va])['Vpcs']
    for ec2 in [a,b]:assert read(ec2,identifier)['Status']['Code'] == 'active'
    drop();a.delete_vpc(VpcId=va);b.delete_vpc(VpcId=vb)
