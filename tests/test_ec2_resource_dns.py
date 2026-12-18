"""Resource hostnames resolve locally without launching a guest."""
import ipaddress
import json
import os
import sqlite3

import boto3
import dns.message
import dns.rcode
import pytest
import requests
from botocore.config import Config
from test_ec2_acls import failure


@pytest.mark.parametrize('region', ['us-east-1', 'eu-west-1'])
def test_resource_dns_flags_scope_and_restart(emulator, region):
    process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    ec2 = boto3.client('ec2', region_name=region, endpoint_url=endpoint,
                       aws_access_key_id='test', aws_secret_access_key='test',
                       config=Config(retries={'max_attempts': 0}))
    vpc = ec2.create_vpc(CidrBlock='10.94.0.0/16', AmazonProvidedIpv6CidrBlock=True)['Vpc']
    vid = vpc['VpcId']
    ec2.modify_vpc_attribute(VpcId=vid, EnableDnsHostnames={'Value': True})
    ipv6 = ipaddress.IPv6Network(vpc['Ipv6CidrBlockAssociationSet'][0]['Ipv6CidrBlock'])
    subnet = ec2.create_subnet(VpcId=vid, CidrBlock='10.94.1.0/24',
                              Ipv6CidrBlock=str(next(ipv6.subnets(new_prefix=64))))['Subnet']['SubnetId']
    eni = ec2.create_network_interface(SubnetId=subnet, Ipv6AddressCount=1)['NetworkInterface']
    iid = 'i-0123456789abcdef0'
    with sqlite3.connect(database) as db:
        interface = json.loads(db.execute("SELECT document FROM ec2_resources WHERE kind='network-interface' AND id=?", (eni['NetworkInterfaceId'],)).fetchone()[0])
        instance = dict(instanceId=iid, vpcId=vid, subnetId=subnet,
                        instanceState={'code': 16, 'name': 'running'},
                        privateIpAddress=eni['PrivateIpAddress'], networkInterfaceSet=[interface],
                        privateDnsNameOptions={'hostnameType': 'ip-name',
                                               'enableResourceNameDnsARecord': False,
                                               'enableResourceNameDnsAAAARecord': False})
        db.execute("INSERT INTO ec2_resources(account,region,kind,id,document,attributes) VALUES('000000000000',?,'instance',?,?,?)",
                   (region, iid, json.dumps(instance), json.dumps({'seedToken': 'resource-dns'})))
    suffix = 'ec2.internal' if region == 'us-east-1' else f'{region}.compute.internal'
    name = f'{iid}.{suffix}'
    url = f'{endpoint}/__aws_mock/ec2/{iid}/resource-dns/dns'

    def query(host=name, kind='A'):
        response = requests.post(url, data=dns.message.make_query(host, kind).to_wire(), timeout=5)
        response.raise_for_status()
        return dns.message.from_wire(response.content)

    def addresses(kind, host=name):
        reply = query(host, kind)
        assert reply.rcode() == dns.rcode.NOERROR
        return {record.to_text() for answer in reply.answer for record in answer}

    assert query().rcode() == dns.rcode.NXDOMAIN
    assert addresses('A', eni['PrivateDnsName']) == {eni['PrivateIpAddress']}
    failure('IncorrectInstanceState', ec2.modify_private_dns_name_options, InstanceId=iid,
            PrivateDnsHostnameType='resource-name', EnableResourceNameDnsARecord=True)
    assert query().rcode() == dns.rcode.NXDOMAIN
    ec2.modify_private_dns_name_options(InstanceId=iid, EnableResourceNameDnsARecord=True)
    assert addresses('A', name.upper() + '.') == {eni['PrivateIpAddress']}
    assert addresses('AAAA') == set()
    ec2.modify_private_dns_name_options(InstanceId=iid, EnableResourceNameDnsAAAARecord=True)
    assert addresses('AAAA') == {eni['Ipv6Addresses'][0]['Ipv6Address']}
    assert addresses('ANY') == {eni['PrivateIpAddress'], eni['Ipv6Addresses'][0]['Ipv6Address']}
    assert addresses('TXT') == set()
    ec2.modify_private_dns_name_options(InstanceId=iid, EnableResourceNameDnsARecord=False)
    assert addresses('A') == set()
    assert addresses('AAAA') == {eni['Ipv6Addresses'][0]['Ipv6Address']}
    assert addresses('A', eni['PrivateDnsName']) == {eni['PrivateIpAddress']}
    ec2.modify_vpc_attribute(VpcId=vid, EnableDnsHostnames={'Value': False})
    assert query(kind='AAAA').rcode() == dns.rcode.NXDOMAIN
    ec2.modify_vpc_attribute(VpcId=vid, EnableDnsHostnames={'Value': True})
    other = ec2.create_vpc(CidrBlock='10.95.0.0/16')['Vpc']['VpcId']
    ec2.modify_vpc_attribute(VpcId=other, EnableDnsHostnames={'Value': True})
    source = 'i-0123456789abcdef1'
    with sqlite3.connect(database) as db:
        db.execute("INSERT INTO ec2_resources(account,region,kind,id,document,attributes) SELECT account,region,kind,?,json_set(document,'$.instanceId',?,'$.vpcId',?),attributes FROM ec2_resources WHERE kind='instance' AND id=?", (source, source, other, iid))
    url = f'{endpoint}/__aws_mock/ec2/{source}/resource-dns/dns'
    assert query(kind='AAAA').rcode() == dns.rcode.NXDOMAIN
    assert query(eni['PrivateDnsName']).rcode() == dns.rcode.NXDOMAIN
    url = f'{endpoint}/__aws_mock/ec2/{iid}/resource-dns/dns'
    # Simulate a stopped guest across restart. Change only its lifecycle state.
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ec2_resources SET document=json_set(document,'$.instanceState.name','stopped',"
                   "'$.instanceState.code',80) WHERE kind='instance'")
    ec2.modify_private_dns_name_options(InstanceId=iid, PrivateDnsHostnameType='resource-name')
    process.terminate()
    process.wait(timeout=15)
    emulator()
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ec2_resources SET document=json_set(document,'$.instanceState.name','running',"
                   "'$.instanceState.code',16) WHERE kind='instance' AND id=?", (iid,))
    assert addresses('AAAA') == {eni['Ipv6Addresses'][0]['Ipv6Address']}
    ec2.modify_private_dns_name_options(InstanceId=iid, EnableResourceNameDnsAAAARecord=False)
    assert query().rcode() == dns.rcode.NXDOMAIN
