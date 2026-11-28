"""AmazonProvidedDNS must work with only the EC2 module and no DNS listener."""
import http.client
import json
import os
import sqlite3
from pathlib import Path

import dns.flags
import dns.message
import dns.opcode
import dns.rcode
import requests

from test_instances import AMI, ec2_client, vm_tools
from test_ec2_cpu_options import instance
from test_ebs_attachments import network
from test_ec2_route53 import lookup, packet, ready


def test_guest_resolver_without_route53_flags_protocols_and_restart(emulator, vm_tools):
    qemu, qemu_img, image = vm_tools
    def start():
        return emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}',
                        executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    process, endpoint, database = start()
    ec2 = ec2_client(endpoint)
    vpc, subnet, group = network(ec2)
    iid = ec2.run_instances(ImageId=AMI, InstanceType='t3.micro', MinCount=1, MaxCount=1,
                           SubnetId=subnet, SecurityGroupIds=[group],
                           UserData=Path('tests/terraform/ec2-route53/user-data.sh').read_text(),
                           MetadataOptions={'HttpEndpoint': 'disabled'})['Instances'][0]['InstanceId']
    try:
        before = ready(ec2, iid)
        connection = http.client.HTTPConnection(instance(ec2, iid)['PublicIpAddress'], 8080, timeout=30)
        try:
            for server in ['169.254.169.253', 'fd00:ec2::253', '10.99.0.2']:
                for tcp in [False, True]:
                    reply = packet(connection, 'example.com', tcp=tcp, server=server)
                    assert reply.rcode() == dns.rcode.NOERROR and reply.answer
                    assert reply.flags & dns.flags.RA and not reply.flags & dns.flags.AA
            assert lookup(connection, 'example.com')['addresses']
            # DNS support applies even when Route 53 is absent; hostname flags
            # do not disable ordinary recursive resolution.
            ec2.modify_vpc_attribute(VpcId=vpc, EnableDnsSupport={'Value': False})
            assert packet(connection, 'example.com').rcode() == dns.rcode.SERVFAIL
            ec2.modify_vpc_attribute(VpcId=vpc, EnableDnsSupport={'Value': True})
            assert lookup(connection, 'example.com')['addresses']
        finally:
            connection.close()
        with sqlite3.connect(database) as db:
            attrs = json.loads(db.execute('SELECT attributes FROM ec2_resources WHERE id=?', (iid,)).fetchone()[0])
        base = endpoint + '/__aws_mock/ec2/' + iid + '/' + attrs['seedToken']
        assert requests.get(base + '/resolver-config', timeout=5).json()['addresses'] == ['169.254.169.253', 'fd00:ec2::253', '10.99.0.2']
        def exchange(wire):
            return requests.post(base + '/dns', data=wire, timeout=10)
        assert exchange(b'x').status_code == 204
        assert dns.message.from_wire(exchange(b'xx').content).rcode() == dns.rcode.FORMERR
        for kind, expected in [('AXFR', dns.rcode.REFUSED), ('IXFR', dns.rcode.REFUSED)]:
            query = dns.message.make_query('example.com', kind)
            assert dns.message.from_wire(exchange(query.to_wire()).content).rcode() == expected
        query = dns.message.make_query('example.com', 'A', use_edns=1)
        assert dns.message.from_wire(exchange(query.to_wire()).content).rcode() == dns.rcode.BADVERS
        query = dns.message.make_query('example.com', 'SOA')
        query.set_opcode(dns.opcode.UPDATE)
        assert dns.message.from_wire(exchange(query.to_wire()).content).rcode() == dns.rcode.NOTIMP
        query = dns.message.make_query('example.com', 'A')
        query.question.clear()
        assert dns.message.from_wire(exchange(query.to_wire()).content).rcode() == dns.rcode.FORMERR
        process.kill(); process.wait(timeout=15); start()
        assert ready(ec2, iid)['identity'] == before['identity']
        connection = http.client.HTTPConnection(instance(ec2, iid)['PublicIpAddress'], 8080, timeout=30)
        try:
            assert lookup(connection, 'example.com')['addresses']
        finally:
            connection.close()
        # Old persisted guests without the bootstrap must retain QEMU DNS.
        ec2.stop_instances(InstanceIds=[iid], Force=True)
        with sqlite3.connect(database) as db:
            db.execute("UPDATE ec2_resources SET attributes=json_remove(attributes,'$.dnsResolver') WHERE id=?", (iid,))
        assert requests.get(base + '/resolver-config', timeout=5).json() == {'addresses': []}
        config = requests.get(base + '/network-config', timeout=5).json()
        assert config['ethernets']['primary']['nameservers']['addresses'] == ['10.99.0.2']
        assert 'resolver.py' not in requests.get(base + '/vendor-data', timeout=5).text
    finally:
        ec2.terminate_instances(InstanceIds=[iid], Force=True)
        ec2.delete_security_group(GroupId=group)
        ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
