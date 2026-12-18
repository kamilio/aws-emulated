import socket

import dns.flags
import dns.message
import dns.query
import dns.rcode
import dns.rdatatype
import requests

from test_route53 import change,client,record


def start(emulator,account='000000000000',executable=None):
    process,endpoint,database=emulator('--dns-bind','127.0.0.1:0','--dns-account',account,executable=executable)
    address=requests.get(endpoint+'/health',timeout=5).json()['dns_address']
    host,port=address.rsplit(':',1)
    return process,endpoint,database,host,int(port)


def query(host,port,name,kind='A',tcp=False,edns=False):
    message=dns.message.make_query(name,kind,use_edns=edns,payload=4096)
    return (dns.query.tcp if tcp else dns.query.udp)(message,host,port=port,timeout=5)


def values(message):
    return {value.to_text() for rrset in message.answer for value in rrset}


def test_authoritative_dns_udp_tcp_records_negatives_wildcards_and_restart(emulator):
    process,endpoint,_,host,port=start(emulator);api=client(endpoint)
    zone=api.create_hosted_zone(Name='dns.example.test',CallerReference='dns')['HostedZone']['Id']
    rows=[record('app.dns.example.test',values=('192.0.2.10','192.0.2.11'),ttl=123),record('v6.dns.example.test','AAAA',('2001:db8::1',)),record('text.dns.example.test','TXT',('"part one" "part two"',)),record('alias.dns.example.test','CNAME',('app.dns.example.test.',)),record('*.dns.example.test',values=('192.0.2.99',)),record('leaf.branch.dns.example.test',values=('192.0.2.100',))]
    change(api,zone,*[('CREATE',r) for r in rows])
    for tcp in [False,True]:
        answer=query(host,port,'app.dns.example.test',tcp=tcp)
        assert values(answer)=={'192.0.2.10','192.0.2.11'} and answer.answer[0].ttl==123
        assert answer.flags&dns.flags.AA and not answer.flags&dns.flags.RA
        assert values(query(host,port,'v6.dns.example.test','AAAA',tcp=tcp))=={'2001:db8::1'}
        assert values(query(host,port,'text.dns.example.test','TXT',tcp=tcp))=={'"part one" "part two"'}
        assert values(query(host,port,'alias.dns.example.test',tcp=tcp))=={'app.dns.example.test.','192.0.2.10','192.0.2.11'}
    assert values(query(host,port,'unknown.deep.dns.example.test'))=={'192.0.2.99'}
    # Existing records and empty nonterminals block broader wildcards.
    for name in ['text.dns.example.test','branch.dns.example.test']:
        answer=query(host,port,name);assert answer.rcode()==dns.rcode.NOERROR and not answer.answer and answer.authority[0].rdtype==dns.rdatatype.SOA
    answer=query(host,port,'missing.branch.dns.example.test')
    assert answer.rcode()==dns.rcode.NXDOMAIN and answer.authority[0].ttl==900
    assert query(host,port,'external.example.net').rcode()==dns.rcode.REFUSED
    rows[0]['ResourceRecords']=[{'Value':'192.0.2.77'}];change(api,zone,('UPSERT',rows[0]))
    assert values(query(host,port,'alias.dns.example.test'))=={'app.dns.example.test.','192.0.2.77'}
    process.kill();process.wait(timeout=10);_,_,_,host,port=start(emulator)
    assert values(query(host,port,'app.dns.example.test'))=={'192.0.2.77'}


def test_mx_additional_addresses(emulator):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='mail.test', CallerReference='mx')['HostedZone']['Id']
    change(api, zone,
           ('CREATE', record('mail.test', 'MX', ('10 smtp.mail.test.', '20 external.test.'))),
           ('CREATE', record('smtp.mail.test', values=('192.0.2.25',), ttl=123)),
           ('CREATE', record('smtp.mail.test', 'AAAA', ('2001:db8::25',), ttl=456)),
           ('CREATE', record('_smtp._tcp.mail.test', 'SRV',
                             ('1 1 25 smtp.mail.test.', '2 1 587 smtp.mail.test.'))),
           ('CREATE', record('unrelated.mail.test')))
    for tcp in [False, True]:
        answer = query(host, port, 'mail.test', 'MX', tcp=tcp)
        assert answer.rcode() == dns.rcode.NOERROR
        assert values(answer) == {'10 smtp.mail.test.', '20 external.test.'}
        assert {(rrset.name.to_text(), rrset.rdtype, rrset.ttl, value.to_text())
                for rrset in answer.additional for value in rrset} == {
                    ('smtp.mail.test.', dns.rdatatype.A, 123, '192.0.2.25'),
                    ('smtp.mail.test.', dns.rdatatype.AAAA, 456, '2001:db8::25')}
        # Count wire records before dnspython merges repeated addresses into RRsets.
        srv = query(host, port, '_smtp._tcp.mail.test', 'SRV', tcp=tcp)
        assert len(srv.answer[0]) == 2
        assert len(dns.message.from_wire(srv.wire, one_rr_per_rrset=True).additional) == 2


def test_dns_tcp_fallback_loops_edns_and_account_scope(emulator):
    _,endpoint,_,host,port=start(emulator);api=client(endpoint)
    zone=api.create_hosted_zone(Name='large.test',CallerReference='large')['HostedZone']['Id']
    large=record('text.large.test','TXT',tuple('"'+str(i)+'.'+'x'*180+'"' for i in range(16)))
    change(api,zone,('CREATE',large),('CREATE',record('loop.large.test','CNAME',('loop.large.test.',))))
    response=query(host,port,'text.large.test','TXT')
    assert response.flags&dns.flags.TC and not response.answer
    assert len(values(query(host,port,'text.large.test','TXT',tcp=True)))==16
    assert len(values(query(host,port,'text.large.test','TXT',edns=True)))==16
    assert query(host,port,'loop.large.test').rcode()==dns.rcode.SERVFAIL
    other=client(endpoint,key='222222222222')
    hidden=other.create_hosted_zone(Name='hidden.test',CallerReference='hidden')['HostedZone']['Id']
    change(other,hidden,('CREATE',record('hidden.test')))
    assert query(host,port,'hidden.test').rcode()==dns.rcode.REFUSED
    assert query(host,port,'large.test','AXFR').rcode()==dns.rcode.REFUSED
    message=dns.message.make_query('large.test','SOA',use_edns=1)
    assert dns.query.udp(message,host,port=port,timeout=5).rcode()==dns.rcode.BADVERS
    with socket.create_connection((host,port),timeout=5) as idle:
        assert values(query(host,port,'text.large.test','TXT',tcp=True))


def test_dns_same_zone_aliases_and_delegation_referrals(emulator):
    _,endpoint,_,host,port=start(emulator);api=client(endpoint)
    zone=api.create_hosted_zone(Name='alias.test',CallerReference='aliases')['HostedZone']['Id']
    alias={'Name':'alias.test','Type':'A','AliasTarget':{'HostedZoneId':zone.split('/')[-1],'DNSName':'target.alias.test','EvaluateTargetHealth':False}}
    change(api,zone,('CREATE',record('target.alias.test',ttl=135)),('CREATE',alias),('CREATE',record('child.alias.test','NS',('ns.child.alias.test.',))),('CREATE',record('ns.child.alias.test',values=('192.0.2.53',))))
    answer=query(host,port,'alias.test')
    assert values(answer)=={'192.0.2.10'} and answer.answer[0].name.to_text()=='alias.test.' and answer.answer[0].ttl==135
    referral=query(host,port,'app.child.alias.test')
    assert not referral.answer and not referral.flags&dns.flags.AA
    assert referral.authority[0].rdtype==dns.rdatatype.NS
    assert referral.additional[0][0].to_text()=='192.0.2.53'
    change(api,zone,('DELETE',record('target.alias.test',ttl=135)))
    assert query(host,port,'alias.test').rcode()==dns.rcode.SERVFAIL


def test_dns_account_selection_ambiguous_zones_and_bad_questions(emulator):
    _,endpoint,_,host,port=start(emulator,account='222222222222')
    first=client(endpoint);selected=client(endpoint,key='222222222222')
    for api,value in [(first,'192.0.2.1'),(selected,'192.0.2.222')]:
        zone=api.create_hosted_zone(Name='scope.test',CallerReference='scope')['HostedZone']['Id']
        change(api,zone,('CREATE',record('scope.test',values=(value,))))
    assert values(query(host,port,'scope.test'))=={'192.0.2.222'}
    duplicate=selected.create_hosted_zone(Name='scope.test',CallerReference='duplicate')['HostedZone']['Id']
    assert query(host,port,'scope.test').rcode()==dns.rcode.SERVFAIL
    selected.delete_hosted_zone(Id=duplicate)
    assert values(query(host,port,'scope.test'))=={'192.0.2.222'}
    message=dns.message.make_query('scope.test','A')
    message.question+=dns.message.make_query('other.scope.test','A').question
    response=dns.query.udp(message,host,port=port,timeout=5,ignore_errors=True)
    assert response.rcode()==dns.rcode.FORMERR and len(response.to_wire())<=512


def test_dns_bind_failure_releases_the_other_transport(tmp_path):
    import errno
    import json
    import os
    import subprocess
    from pathlib import Path

    target = os.environ.get('AWS_MOCK_BINARY')
    if not target:
        metadata = json.loads(subprocess.check_output(['cargo', 'metadata', '--no-deps', '--format-version', '1']))
        target = Path(metadata['target_directory']) / 'debug/aws-mock'
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp:
        # DNS opens TCP first. Reserve a port available on both transports, then block only UDP.
        for _ in range(10):
            with socket.socket() as tcp:
                tcp.bind(('127.0.0.1', 0))
                address = tcp.getsockname()
                try:
                    udp.bind(address)
                    break
                except OSError as exc:
                    if exc.errno != errno.EADDRINUSE:
                        raise
        else:
            raise AssertionError('No free TCP/UDP port pair')
        result = subprocess.run([target, '--bind', '127.0.0.1:0', '--data', str(tmp_path/'failed.sqlite'),
                                 '--dns-bind', f'127.0.0.1:{address[1]}'], capture_output=True, text=True, timeout=15)
        assert result.returncode != 0 and 'Address already in use' in result.stderr
        with socket.socket() as tcp:
            tcp.bind(address)


def test_dns_load_balancer_aliases_advertised_and_legacy_names(emulator):
    from test_elbv2 import client as elb_client, network
    from test_instances import ec2_client
    process,endpoint,_,host,port=start(emulator)
    api=client(endpoint);elb=elb_client(endpoint)
    _,subnets=network(ec2_client(endpoint))
    zone=api.create_hosted_zone(Name='balancers.test',CallerReference='balancers')['HostedZone']['Id']
    aliases=[]
    for kind in ['application','network']:
        lb=elb.create_load_balancer(Name=kind,Type=kind,Scheme='internal',Subnets=subnets)['LoadBalancers'][0]
        identifier=lb['LoadBalancerArn'].rsplit('/',1)[-1]
        suffix='elb.us-east-1.amazonaws.com' if kind=='network' else 'us-east-1.elb.amazonaws.com'
        advertised=f'internal-{kind}-{identifier}.{suffix}'
        for index,target in enumerate([lb['DNSName'],advertised,'dualstack.'+advertised.upper()+'.']):
            name=f'{kind}-{index}.balancers.test'
            alias={'Name':name,'Type':'A','AliasTarget':{'DNSName':target,'HostedZoneId':lb['CanonicalHostedZoneId'],'EvaluateTargetHealth':False}}
            change(api,zone,('CREATE',alias))
            aliases.append((name,lb['DNSName']))
        # A valid target name with a wrong zone must not resolve.
        change(api,zone,('CREATE',{'Name':'wrong-'+kind+'.balancers.test','Type':'A','AliasTarget':{
            'DNSName':advertised,'HostedZoneId':'ZWRONG','EvaluateTargetHealth':False}}))
        assert query(host,port,'wrong-'+kind+'.balancers.test').rcode()==dns.rcode.SERVFAIL
        # IPv4-only balancers return NODATA for AAAA, not SERVFAIL.
        change(api,zone,('CREATE',{'Name':kind+'.balancers.test','Type':'AAAA','AliasTarget':{
            'DNSName':advertised,'HostedZoneId':lb['CanonicalHostedZoneId'],'EvaluateTargetHealth':False}}))
        answer=query(host,port,kind+'.balancers.test','AAAA')
        assert answer.rcode()==dns.rcode.NOERROR and not answer.answer
    for tcp in [False,True]:
        for name,address in aliases:
            answer=query(host,port,name,tcp=tcp)
            assert values(answer)=={address} and answer.answer[0].name.to_text()==name+'.'
    # A different account cannot use the other account's balancer as an alias.
    other=client(endpoint,key='222222222222')
    other_zone=other.create_hosted_zone(Name='other.test',CallerReference='other')['HostedZone']['Id']
    change(other,other_zone,('CREATE',{'Name':'other.test','Type':'A','AliasTarget':{
        'DNSName':advertised,'HostedZoneId':lb['CanonicalHostedZoneId'],'EvaluateTargetHealth':False}}))
    process.terminate();process.wait(timeout=30)
    process,_,_,host,port=start(emulator,account='222222222222')
    assert query(host,port,'other.test').rcode()==dns.rcode.SERVFAIL
    process.terminate();process.wait(timeout=30)
    _,_,_,host,port=start(emulator)
    for name,address in aliases:
        assert values(query(host,port,name))=={address}
    elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
    assert query(host,port,'network-1.balancers.test').rcode()==dns.rcode.SERVFAIL
