"""Resource tagging uses live EC2/MSK owners across independent processes."""
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import sqlite3

import pytest
import requests
from botocore.exceptions import ClientError

from test_discovered_logs import services
from test_discovered_credentials import api, ACCOUNT
from test_resourcegroupstaggingapi import mappings
from test_msk_tls import active, kafka_roundtrip, settings


@pytest.fixture(params=[False, True], ids=['combined', 'independent'])
def compute(request, emulator, services):
    names = ['resourcegroupstaggingapi', 'ec2', 'kafka']
    arguments = ['--redpanda', str(Path('.tools/redpanda/run').resolve())]
    if request.param:
        processes = {name: services(name, *(arguments if name == 'kafka' else [])) for name in names}
    else:
        value = emulator(); processes = dict.fromkeys(names, value)
    def client(name, **kwargs): return api(name, processes[name][1], **kwargs)
    def restart(name, executable=None):
        process = processes[name][0]; process.kill(); process.wait(timeout=15)
        if request.param:
            assert executable is None
            processes[name] = services(name, *(arguments if name == 'kafka' else []))
        else:
            value = emulator(executable=executable)
            processes.update(dict.fromkeys(names, value))
    return dict(client=client, processes=processes, restart=restart, independent=request.param)


def ec2_arn(kind, identifier, region='us-east-1', account=ACCOUNT):
    partition = 'aws-cn' if region.startswith('cn-') else 'aws-us-gov' if region.startswith('us-gov-') else 'aws'
    return f'arn:{partition}:ec2:{region}:{account}:{kind}/{identifier}'


def owner_tags(ec2, identifier):
    return {tag['Key']: tag['Value'] for tag in ec2.describe_tags(Filters=[{'Name':'resource-id','Values':[identifier]}])['Tags']}


def network(ec2):
    vpc = ec2.create_vpc(CidrBlock='10.121.0.0/16')['Vpc']['VpcId']
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.121.{i}.0/24', AvailabilityZone='us-east-1'+zone)['Subnet']['SubnetId'] for i,zone in enumerate('ab')]
    return vpc, subnets


def test_ec2_resource_types_filters_and_bulk_changes(compute):
    ec2 = compute['client']('ec2'); tagging = compute['client']('resourcegroupstaggingapi')
    vpc, subnets = network(ec2)
    group = ec2.create_security_group(VpcId=vpc, GroupName='tagged', Description='tag ownership')['GroupId']
    rule = ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[{'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'10.121.0.0/16'}]}])['SecurityGroupRules'][0]['SecurityGroupRuleId']
    prefix = ec2.create_managed_prefix_list(PrefixListName='offices', AddressFamily='IPv4', MaxEntries=1)['PrefixList']['PrefixListId']
    route = ec2.create_route_table(VpcId=vpc)['RouteTable']['RouteTableId']
    acl = ec2.create_network_acl(VpcId=vpc)['NetworkAcl']['NetworkAclId']
    interface = ec2.create_network_interface(SubnetId=subnets[0], Groups=[group])['NetworkInterface']['NetworkInterfaceId']
    gateway = ec2.create_internet_gateway()['InternetGateway']['InternetGatewayId']
    egress = ec2.create_egress_only_internet_gateway(VpcId=vpc)['EgressOnlyInternetGateway']['EgressOnlyInternetGatewayId']
    address = ec2.allocate_address(Domain='vpc')['AllocationId']
    nat = ec2.create_nat_gateway(SubnetId=subnets[0], ConnectivityType='private')['NatGateway']['NatGatewayId']
    endpoint = ec2.create_vpc_endpoint(VpcId=vpc, VpcEndpointType='Gateway', ServiceName='com.amazonaws.us-east-1.s3', RouteTableIds=[route])['VpcEndpoint']['VpcEndpointId']
    peer = ec2.create_vpc(CidrBlock='10.122.0.0/16')['Vpc']['VpcId']
    peering = ec2.create_vpc_peering_connection(VpcId=vpc, PeerVpcId=peer)['VpcPeeringConnection']['VpcPeeringConnectionId']
    dhcp = ec2.create_dhcp_options(DhcpConfigurations=[{'Key':'domain-name','Values':['local.example']}])['DhcpOptions']['DhcpOptionsId']
    key = ec2.create_key_pair(KeyName='tagged')['KeyPairId']
    template = ec2.create_launch_template(LaunchTemplateName='tagged', LaunchTemplateData={'ImageId':'ami-00000000000000001','InstanceType':'t3.micro'})['LaunchTemplate']['LaunchTemplateId']
    resources = {'vpc':vpc,'subnet':subnets[0],'security-group':group,'security-group-rule':rule,
        'prefix-list':prefix,'route-table':route,'network-acl':acl,'network-interface':interface,
        'internet-gateway':gateway,'egress-only-internet-gateway':egress,'elastic-ip':address,
        'natgateway':nat,'vpc-endpoint':endpoint,'vpc-peering-connection':peering,'dhcp-options':dhcp,
        'key-pair':key,'launch-template':template}
    arns = [ec2_arn(kind, identifier) for kind,identifier in resources.items()]
    ec2.create_tags(Resources=list(resources.values()), Tags=[{'Key':'Team','Value':'compute'}])
    assert set(mappings(tagging, ResourceTypeFilters=['ec2'], TagFilters=[{'Key':'Team','Values':['compute']}], ResourcesPerPage=3)) == set(arns)
    for kind,identifier in resources.items():
        assert mappings(tagging, ResourceTypeFilters=['ec2:'+kind], TagFilters=[{'Key':'Team'}]) == {ec2_arn(kind,identifier):{'Team':'compute'}}
    assert tagging.tag_resources(ResourceARNList=arns, Tags={'Env':'stage','Empty':''})['FailedResourcesMap'] == {}
    for identifier in resources.values(): assert owner_tags(ec2,identifier) == {'Team':'compute','Env':'stage','Empty':''}
    assert tagging.untag_resources(ResourceARNList=arns, TagKeys=['Team','Empty'])['FailedResourcesMap'] == {}
    compute['restart']('ec2')
    assert mappings(tagging, ResourceARNList=arns) == {arn:{'Env':'stage'} for arn in arns}
    ec2.delete_managed_prefix_list(PrefixListId=prefix)
    missing = ec2_arn('prefix-list',prefix)
    assert missing not in mappings(tagging,ResourceARNList=arns)
    failed = tagging.tag_resources(ResourceARNList=[missing,arns[0]], Tags={'Live':'yes'})['FailedResourcesMap']
    assert set(failed) == {missing} and failed[missing]['ErrorCode'] == 'ResourceNotFoundException'
    assert owner_tags(ec2,vpc)['Live'] == 'yes'


def test_ec2_concurrency_validation_rollback_and_private_requests(compute):
    ec2 = compute['client']('ec2'); tagging = compute['client']('resourcegroupstaggingapi')
    identifier = ec2.create_vpc(CidrBlock='10.123.0.0/16')['Vpc']['VpcId']; arn = ec2_arn('vpc',identifier)
    def write(i):
        if i % 2:
            ec2.create_tags(Resources=[identifier],Tags=[{'Key':f'k{i}','Value':str(i)}]); return {}
        return tagging.tag_resources(ResourceARNList=[arn],Tags={f'k{i}':str(i)})['FailedResourcesMap']
    with ThreadPoolExecutor(max_workers=8) as pool: assert all(not result for result in pool.map(write,range(40)))
    before = owner_tags(ec2,identifier); assert before == {f'k{i}':str(i) for i in range(40)}
    for tags in [{'aws:reserved':'no'}, {f'extra{i}':'no' for i in range(11)}]:
        assert arn in tagging.tag_resources(ResourceARNList=[arn],Tags=tags)['FailedResourcesMap']
        assert owner_tags(ec2,identifier) == before
    endpoint = compute['processes']['ec2'][1]
    headers = {'X-Amz-Target':'AwsEmulatedTagging.Tag','Content-Type':'application/x-amz-json-1.1',
               'Authorization':f'AWS4-HMAC-SHA256 Credential={ACCOUNT}/20261204/us-east-1/ec2/aws4_request, SignedHeaders=host, Signature=local'}
    response = requests.post(endpoint,headers=headers,json={'Service':'ec2','ResourceARN':arn,'Tags':{'malformed':123}},timeout=5)
    assert response.status_code >= 400 and owner_tags(ec2,identifier) == before
    headers['X-Amz-Target'] = 'AwsEmulatedTagging.Untag'
    response = requests.post(endpoint,headers=headers,json={'Service':'ec2','ResourceARN':arn,'TagKeys':[]},timeout=5)
    assert response.status_code >= 400 and owner_tags(ec2,identifier) == before
    with sqlite3.connect(compute['processes']['ec2'][2]) as db:
        db.execute("CREATE TRIGGER fail_tag BEFORE UPDATE OF document ON ec2_resources BEGIN SELECT RAISE(ABORT,'tag checkpoint'); END")
    assert arn in tagging.tag_resources(ResourceARNList=[arn],Tags={'Failed':'write'})['FailedResourcesMap']
    assert owner_tags(ec2,identifier) == before
    with sqlite3.connect(compute['processes']['ec2'][2]) as db: db.execute('DROP TRIGGER fail_tag')
    assert tagging.tag_resources(ResourceARNList=[arn],Tags={'Recovered':'yes'})['FailedResourcesMap'] == {}


@pytest.mark.parametrize('region',['eu-west-1','cn-north-1','us-gov-west-1'])
def test_scope_and_owner_restart(compute, region):
    ec2 = compute['client']('ec2',region=region)
    identifier = ec2.create_vpc(CidrBlock='10.124.0.0/16',TagSpecifications=[{'ResourceType':'vpc','Tags':[{'Key':'Scope','Value':'local'}]}])['Vpc']['VpcId']
    arn = ec2_arn('vpc',identifier,region)
    tagging = compute['client']('resourcegroupstaggingapi',region=region)
    assert mappings(tagging, ResourceTypeFilters=['ec2']) == {arn:{'Scope':'local'}}
    assert mappings(compute['client']('resourcegroupstaggingapi'),ResourceTypeFilters=['ec2']) == {}
    foreign = compute['client']('resourcegroupstaggingapi',region=region,account='999988887777')
    assert mappings(foreign,ResourceTypeFilters=['ec2']) == {}
    assert foreign.tag_resources(ResourceARNList=[arn],Tags={'Scope':'wrong'})['FailedResourcesMap'][arn]['StatusCode'] == 403
    compute['restart']('resourcegroupstaggingapi')
    assert mappings(tagging,ResourceTypeFilters=['ec2']) == {arn:{'Scope':'local'}}
    kafka = compute['client']('kafka',region=region)
    configuration = kafka.create_configuration(Name='scoped',KafkaVersions=['3.9.x'],ServerProperties=b'auto.create.topics.enable=true')['Arn']
    assert tagging.tag_resources(ResourceARNList=[configuration],Tags={'Scope':'local'})['FailedResourcesMap'] == {}
    assert mappings(tagging,ResourceTypeFilters=['kafka']) == {configuration:{'Scope':'local'}}
    assert mappings(compute['client']('resourcegroupstaggingapi'),ResourceTypeFilters=['kafka']) == {}
    assert mappings(foreign,ResourceTypeFilters=['kafka']) == {}
    assert foreign.tag_resources(ResourceARNList=[configuration],Tags={'Scope':'wrong'})['FailedResourcesMap'][configuration]['StatusCode'] == 403
    compute['restart']('kafka')
    assert kafka.list_tags_for_resource(ResourceArn=configuration)['Tags'] == {'Scope':'local'}


def test_msk_cluster_configuration_and_native_traffic(compute):
    kafka = compute['client']('kafka'); ec2 = compute['client']('ec2'); tagging = compute['client']('resourcegroupstaggingapi')
    _,subnets = network(ec2)
    configuration = kafka.create_configuration(Name='tagged',KafkaVersions=['3.9.x'],ServerProperties=b'auto.create.topics.enable=true')['Arn']
    kafka.tag_resource(ResourceArn=configuration,Tags={'Team':'compute'})
    arn = kafka.create_cluster(ClusterName='tagged',KafkaVersion='3.9.x',NumberOfBrokerNodes=2,
        BrokerNodeGroupInfo={'ClientSubnets':subnets,'InstanceType':'kafka.t3.small'},Tags={'Team':'compute'},
        ConfigurationInfo={'Arn':configuration,'Revision':1})['ClusterArn']
    try:
        endpoints,_ = active(kafka,arn)
        config = settings(endpoints['BootstrapBrokerStringTls'],compute['processes']['kafka'][2].with_suffix('.msk')/'ca.crt')
        kafka_roundtrip(config,'before-tags',b'original native Kafka traffic')
        assert mappings(tagging,ResourceTypeFilters=['kafka']) == {a:{'Team':'compute'} for a in [arn,configuration]}
        for kind,a in [('cluster',arn),('configuration',configuration)]:
            assert mappings(tagging,ResourceTypeFilters=['kafka:'+kind]) == {a:{'Team':'compute'}}
        assert tagging.tag_resources(ResourceARNList=[arn,configuration],Tags={'Env':'stage'})['FailedResourcesMap'] == {}
        for a in [arn,configuration]:
            assert kafka.list_tags_for_resource(ResourceArn=a)['Tags'] == {'Team':'compute','Env':'stage'}
            kafka.tag_resource(ResourceArn=a,Tags={'Direct':'owner'})
            assert mappings(tagging,ResourceARNList=[a])[a]['Direct'] == 'owner'
        def write(i): return tagging.tag_resources(ResourceARNList=[arn,configuration],Tags={f'k{i}':str(i)})['FailedResourcesMap']
        with ThreadPoolExecutor(max_workers=8) as pool: assert all(not result for result in pool.map(write,range(20)))
        before = mappings(tagging,ResourceTypeFilters=['kafka'])
        assert set(tagging.tag_resources(ResourceARNList=[arn,configuration],Tags={f'extra{i}':'no' for i in range(30)})['FailedResourcesMap']) == {arn,configuration}
        assert mappings(tagging,ResourceTypeFilters=['kafka']) == before
        for table,column in [('msk_clusters','info'),('msk_configurations','tags')]:
            with sqlite3.connect(compute['processes']['kafka'][2]) as db:
                db.execute(f"CREATE TRIGGER fail_tag BEFORE UPDATE OF {column} ON {table} BEGIN SELECT RAISE(ABORT,'tag checkpoint'); END")
            a = arn if table == 'msk_clusters' else configuration
            assert a in tagging.tag_resources(ResourceARNList=[a],Tags={'Failed':'write'})['FailedResourcesMap']
            assert kafka.list_tags_for_resource(ResourceArn=a)['Tags'] == before[a]
            with sqlite3.connect(compute['processes']['kafka'][2]) as db: db.execute('DROP TRIGGER fail_tag')
        assert tagging.untag_resources(ResourceARNList=[arn,configuration],TagKeys=['Env'])['FailedResourcesMap'] == {}
        compute['restart']('kafka'); active(kafka,arn)
        assert kafka.get_bootstrap_brokers(ClusterArn=arn)['BootstrapBrokerStringTls'] == endpoints['BootstrapBrokerStringTls']
        assert all('Env' not in tags and len(tags)==22 for tags in mappings(tagging,ResourceTypeFilters=['kafka']).values())
        kafka_roundtrip(config,'after-tags',b'native Kafka still works after owner restart')
        foreign = compute['client']('resourcegroupstaggingapi',account='999988887777')
        assert mappings(foreign,ResourceTypeFilters=['kafka']) == {}
        assert set(foreign.tag_resources(ResourceARNList=[arn,configuration],Tags={'Wrong':'scope'})['FailedResourcesMap']) == {arn,configuration}
    finally:
        kafka.delete_cluster(ClusterArn=arn)
    kafka.delete_configuration(Arn=configuration)
    assert mappings(tagging,ResourceTypeFilters=['kafka']) == {}
    assert set(tagging.tag_resources(ResourceARNList=[arn,configuration],Tags={'Ghost':'no'})['FailedResourcesMap']) == {arn,configuration}


def test_independent_owner_outage_and_no_shadow_catalog(compute):
    if not compute['independent']: pytest.skip('Independent owner outage')
    ec2 = compute['client']('ec2'); tagging = compute['client']('resourcegroupstaggingapi'); kafka = compute['client']('kafka')
    identifier = ec2.create_vpc(CidrBlock='10.125.0.0/16')['Vpc']['VpcId']; arn = ec2_arn('vpc',identifier)
    configuration = kafka.create_configuration(Name='independent',KafkaVersions=['3.9.x'],ServerProperties=b'auto.create.topics.enable=true')['Arn']
    assert tagging.tag_resources(ResourceARNList=[arn,configuration],Tags={'Owner':'live'})['FailedResourcesMap'] == {}
    assert len(mappings(tagging)) == 2
    with sqlite3.connect(compute['processes']['resourcegroupstaggingapi'][2]) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('ec2_resources','msk_clusters','msk_configurations')").fetchall()
    process = compute['processes']['ec2'][0]; process.kill(); process.wait(timeout=10)
    with pytest.raises(ClientError): tagging.get_resources()
    assert mappings(tagging,ResourceTypeFilters=['kafka']) == {configuration:{'Owner':'live'}}
    assert arn in tagging.tag_resources(ResourceARNList=[arn],Tags={'Owner':'lost'})['FailedResourcesMap']
    compute['restart']('ec2')
    assert owner_tags(ec2,identifier) == {'Owner':'live'}
    assert mappings(tagging,ResourceARNList=[arn]) == {arn:{'Owner':'live'}}


def test_removed_local_modules_do_not_switch_owners(compute):
    if compute['independent']: pytest.skip('Local module removal')
    ec2 = compute['client']('ec2'); kafka = compute['client']('kafka'); tagging = compute['client']('resourcegroupstaggingapi')
    identifier = ec2.create_vpc(CidrBlock='10.126.0.0/16')['Vpc']['VpcId']; arn = ec2_arn('vpc',identifier)
    configuration = kafka.create_configuration(Name='retained',KafkaVersions=['3.9.x'],ServerProperties=b'auto.create.topics.enable=true')['Arn']
    assert tagging.tag_resources(ResourceARNList=[arn,configuration],Tags={'Owner':'local'})['FailedResourcesMap'] == {}
    compute['restart']('resourcegroupstaggingapi',executable=os.environ['AWS_MOCK_RESOURCEGROUPSTAGGINGAPI_BINARY'])
    with pytest.raises(ClientError): tagging.get_resources()
    assert set(tagging.tag_resources(ResourceARNList=[arn,configuration],Tags={'Owner':'lost'})['FailedResourcesMap']) == {arn,configuration}
    compute['restart']('resourcegroupstaggingapi')
    assert mappings(tagging,ResourceARNList=[arn,configuration]) == {arn:{'Owner':'local'},configuration:{'Owner':'local'}}


def test_serverless_cluster_tags_and_native_traffic(compute):
    from test_msk_serverless import active as serverless_active, traffic
    from test_msk_iam import oauth_config, LocalCredentials
    kafka = compute['client']('kafka'); ec2 = compute['client']('ec2'); tagging = compute['client']('resourcegroupstaggingapi')
    vpc,subnets = network(ec2)
    group = ec2.create_security_group(VpcId=vpc,GroupName='serverless-tags',Description='Tagged serverless cluster')['GroupId']
    arn = kafka.create_cluster_v2(ClusterName='serverless-tags',Serverless={
        'VpcConfigs':[{'SubnetIds':subnets,'SecurityGroupIds':[group]}],
        'ClientAuthentication':{'Sasl':{'Iam':{'Enabled':True}}}},Tags={'Name':'serverless'})['ClusterArn']
    try:
        _,endpoints = serverless_active(kafka,arn)
        config = oauth_config(endpoints,compute['processes']['kafka'][2],LocalCredentials(ACCOUNT,'test'))
        traffic(config,'serverless-tags')
        assert mappings(tagging,ResourceTypeFilters=['kafka:cluster']) == {arn:{'Name':'serverless'}}
        assert tagging.tag_resources(ResourceARNList=[arn],Tags={'Owner':'tagging'})['FailedResourcesMap'] == {}
        assert kafka.list_tags_for_resource(ResourceArn=arn)['Tags'] == {'Name':'serverless','Owner':'tagging'}
        compute['restart']('kafka'); serverless_active(kafka,arn)
        assert mappings(tagging,ResourceTypeFilters=['kafka:cluster']) == {arn:{'Name':'serverless','Owner':'tagging'}}
        assert tagging.untag_resources(ResourceARNList=[arn],TagKeys=['Owner'])['FailedResourcesMap'] == {}
        traffic(config,'serverless-tags',create_topic=False)
    finally:
        kafka.delete_cluster(ClusterArn=arn)
