import os
import sqlite3

import pytest
from test_ec2_acls import client, failure
from test_ec2_peering import create


def permission(group, owner, port=8080):
    return {'IpProtocol':'tcp','FromPort':port,'ToPort':port,'UserIdGroupPairs':[{'GroupId':group,'UserId':owner}]}


@pytest.mark.parametrize('account',['123456789012','234567890123'])
def test_peer_group_rules_ownership_updates_staleness_recreation_and_restart(emulator,account):
    binary=os.environ.get('AWS_MOCK_EC2_BINARY');process,endpoint,database=emulator(executable=binary)
    a=client(endpoint);b=client(endpoint,account=account)
    va=a.create_vpc(CidrBlock='10.61.0.0/16')['Vpc']['VpcId'];vb=b.create_vpc(CidrBlock='10.62.0.0/16')['Vpc']['VpcId']
    ga=a.create_security_group(VpcId=va,GroupName='requester',Description='Requester')['GroupId']
    local=a.create_security_group(VpcId=va,GroupName='local',Description='Local reference')['GroupId']
    gb=b.create_security_group(VpcId=vb,GroupName='accepter',Description='Accepter')['GroupId']
    other=b.create_security_group(VpcId=vb,GroupName='other',Description='Other peer group')['GroupId']
    perm=permission(gb,account)
    def authorize():return a.authorize_security_group_ingress(GroupId=ga,IpPermissions=[perm])['SecurityGroupRules'][0]
    failure('InvalidGroup.NotFound',authorize)
    identifier=create(a,va,vb,PeerOwnerId=account)['VpcPeeringConnectionId']
    failure('InvalidGroup.NotFound',authorize)
    b.accept_vpc_peering_connection(VpcPeeringConnectionId=identifier)
    rule=authorize();rid=rule['SecurityGroupRuleId']
    expected={'GroupId':gb,'UserId':account,'VpcId':vb,'VpcPeeringConnectionId':identifier,'PeeringStatus':'active'}
    assert rule['ReferencedGroupInfo']==expected
    failure('InvalidPermission.Duplicate',authorize)
    if account!='123456789012':
        failure('InvalidGroup.NotFound',a.authorize_security_group_ingress,GroupId=ga,IpPermissions=[permission(gb,'123456789012',8081)])
        no_owner=permission(gb,account,8081);del no_owner['UserIdGroupPairs'][0]['UserId']
        failure('InvalidGroup.NotFound',a.authorize_security_group_ingress,GroupId=ga,IpPermissions=[no_owner])
    a.authorize_security_group_egress(GroupId=ga,IpPermissions=[perm])
    def read():return a.describe_security_group_rules(SecurityGroupRuleIds=[rid])['SecurityGroupRules'][0]
    assert read()['ReferencedGroupInfo']==expected
    group=a.describe_security_groups(GroupIds=[ga])['SecurityGroups'][0]
    assert group['IpPermissions'][0]['UserIdGroupPairs']==[expected]
    assert b.describe_security_group_references(GroupId=[gb,gb])['SecurityGroupReferenceSet']==[{'GroupId':gb,'ReferencingVpcId':va,'VpcPeeringConnectionId':identifier}]
    assert not a.describe_stale_security_groups(VpcId=va)['StaleSecurityGroupSet']
    update={'SecurityGroupRuleId':rid,'SecurityGroupRule':{'IpProtocol':'tcp','FromPort':8081,'ToPort':8081,'ReferencedGroupId':other}}
    a.modify_security_group_rules(GroupId=ga,SecurityGroupRules=[update])
    assert read()['ReferencedGroupInfo']==dict(expected,GroupId=other)
    # Terraform sends an account/group pair when updating a foreign reference.
    update['SecurityGroupRule'].update(ReferencedGroupId=account+'/'+gb,FromPort=8080,ToPort=8080)
    a.modify_security_group_rules(GroupId=ga,SecurityGroupRules=[update])
    before=read()
    bad={'SecurityGroupRuleId':rid,'SecurityGroupRule':dict(update['SecurityGroupRule'],ReferencedGroupId='sg-0123456789abcdef0')}
    failure('InvalidGroup.NotFound',a.modify_security_group_rules,GroupId=ga,SecurityGroupRules=[dict(update,SecurityGroupRule=dict(update['SecurityGroupRule'],FromPort=8082,ToPort=8082)),bad])
    assert read()==before
    process.kill();process.wait(timeout=15);emulator(executable=binary)
    assert read()==before
    b.delete_vpc_peering_connection(VpcPeeringConnectionId=identifier)
    stale=a.describe_stale_security_groups(VpcId=va)['StaleSecurityGroupSet']
    assert len(stale)==1 and stale[0]['GroupId']==ga and stale[0]['Description']=='Requester'
    assert stale[0]['StaleIpPermissions'][0]['UserIdGroupPairs'][0]['PeeringStatus']=='deleted'
    assert stale[0]['StaleIpPermissionsEgress'][0]['UserIdGroupPairs'][0]['GroupId']==gb
    assert read()['ReferencedGroupInfo']['PeeringStatus']=='deleted'
    assert not b.describe_security_group_references(GroupId=[gb])['SecurityGroupReferenceSet']
    identifier=create(a,va,vb,PeerOwnerId=account)['VpcPeeringConnectionId']
    assert a.describe_stale_security_groups(VpcId=va)['StaleSecurityGroupSet']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_rebind BEFORE INSERT ON ec2_resources WHEN NEW.kind='security-group-rule' BEGIN SELECT RAISE(ABORT,'injected'); END")
    failure('InternalError',b.accept_vpc_peering_connection,VpcPeeringConnectionId=identifier)
    assert b.describe_vpc_peering_connections(VpcPeeringConnectionIds=[identifier])['VpcPeeringConnections'][0]['Status']['Code']=='pending-acceptance'
    assert read()['ReferencedGroupInfo']['PeeringStatus']=='deleted'
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_rebind')
    b.accept_vpc_peering_connection(VpcPeeringConnectionId=identifier)
    assert not a.describe_stale_security_groups(VpcId=va)['StaleSecurityGroupSet']
    assert read()['ReferencedGroupInfo']==dict(expected,VpcPeeringConnectionId=identifier)
    failure('InvalidPermission.Duplicate',authorize)
    b.delete_vpc_peering_connection(VpcPeeringConnectionId=identifier)
    assert read()['ReferencedGroupInfo']==dict(expected,VpcPeeringConnectionId=identifier,PeeringStatus='deleted')
    identifier=create(a,va,vb,PeerOwnerId=account)['VpcPeeringConnectionId'];b.accept_vpc_peering_connection(VpcPeeringConnectionId=identifier)
    # A peer may delete a referenced group; its owner need not delete our rules.
    b.delete_security_group(GroupId=gb)
    assert a.describe_stale_security_groups(VpcId=va)['StaleSecurityGroupSet'][0]['GroupId']==ga
    replacement=b.create_security_group(VpcId=vb,GroupName='accepter',Description='Replacement')['GroupId']
    assert replacement!=gb and a.describe_stale_security_groups(VpcId=va)['StaleSecurityGroupSet']
    a.update_security_group_rule_descriptions_ingress(GroupId=ga,IpPermissions=[dict(perm,UserIdGroupPairs=[dict(perm['UserIdGroupPairs'][0],Description='stale')])])
    assert read()['Description']=='stale'
    # Revoke still works after the referenced group has disappeared.
    a.revoke_security_group_ingress(GroupId=ga,IpPermissions=[perm]);a.revoke_security_group_egress(GroupId=ga,IpPermissions=[perm])
    assert not a.describe_stale_security_groups(VpcId=va)['StaleSecurityGroupSet']
    a.authorize_security_group_ingress(GroupId=ga,IpPermissions=[permission(local,'123456789012')])
    failure('DependencyViolation',a.delete_security_group,GroupId=local)
    a.delete_security_group(GroupId=ga);a.delete_security_group(GroupId=local)
    b.delete_security_group(GroupId=other);b.delete_security_group(GroupId=replacement)
    a.delete_vpc(VpcId=va);b.delete_vpc(VpcId=vb)


def test_peer_group_references_reject_other_vpcs_regions_and_accounts(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    a=client(endpoint);b=client(endpoint,region='us-west-2');outsider=client(endpoint,account='345678901234')
    va=a.create_vpc(CidrBlock='10.61.0.0/16')['Vpc']['VpcId'];vb=b.create_vpc(CidrBlock='10.62.0.0/16')['Vpc']['VpcId'];vc=a.create_vpc(CidrBlock='10.63.0.0/16')['Vpc']['VpcId']
    groups=[]
    for ec2,vpc in [(a,va),(b,vb),(a,vc)]:groups.append(ec2.create_security_group(VpcId=vpc,GroupName='scoped',Description='Scope')['GroupId'])
    identifier=create(a,va,vb,PeerRegion='us-west-2')['VpcPeeringConnectionId'];b.accept_vpc_peering_connection(VpcPeeringConnectionId=identifier)
    for reference in groups[1:]:failure('InvalidGroup.NotFound',a.authorize_security_group_ingress,GroupId=groups[0],IpPermissions=[permission(reference,'123456789012')])
    assert not a.describe_security_groups(GroupIds=[groups[0]])['SecurityGroups'][0]['IpPermissions']
    failure('InvalidGroup.NotFound',outsider.describe_security_group_references,GroupId=[groups[0]])
    failure('InvalidVpcID.NotFound',outsider.describe_stale_security_groups,VpcId=va)
    for ec2,vpc,group in [(a,va,groups[0]),(b,vb,groups[1]),(a,vc,groups[2])]:ec2.delete_security_group(GroupId=group);ec2.delete_vpc(VpcId=vpc)


def test_stale_peer_group_pagination_and_vpc_deletion(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'));a=client(endpoint)
    va=a.create_vpc(CidrBlock='10.61.0.0/16')['Vpc']['VpcId'];vb=a.create_vpc(CidrBlock='10.62.0.0/16')['Vpc']['VpcId']
    identifier=create(a,va,vb)['VpcPeeringConnectionId'];a.accept_vpc_peering_connection(VpcPeeringConnectionId=identifier)
    default=a.describe_security_groups(Filters=[{'Name':'vpc-id','Values':[vb]}])['SecurityGroups'][0]['GroupId']
    groups=[]
    for i in range(6):
        group=a.create_security_group(VpcId=va,GroupName=f'stale-{i}',Description='Stale')['GroupId'];groups.append(group)
        a.authorize_security_group_ingress(GroupId=group,IpPermissions=[permission(default,'123456789012')])
    a.delete_vpc(VpcId=vb)
    first=a.describe_stale_security_groups(VpcId=va,MaxResults=5)
    second=a.describe_stale_security_groups(VpcId=va,MaxResults=5,NextToken=first['NextToken'])
    assert len(first['StaleSecurityGroupSet'])==5 and len(second['StaleSecurityGroupSet'])==1
    assert {row['GroupId'] for row in first['StaleSecurityGroupSet']+second['StaleSecurityGroupSet']}==set(groups)
    assert 'NextToken' not in second
    for args in [{'MaxResults':256},{'NextToken':'bad'},{'NextToken':'999'}]:failure('InvalidParameterValue',a.describe_stale_security_groups,VpcId=va,**args)
    for group in groups:a.delete_security_group(GroupId=group)
    a.delete_vpc(VpcId=va)
