import concurrent.futures
import os
import sqlite3

import requests
import pytest

from test_ec2_defaults import open_emulator, cleanup
from test_ec2_acls import client
from test_launch_templates import error


def configurations(**options):
    return [{'Key':key.replace('_','-'),'Values':value if isinstance(value,list) else [value]} for key,value in options.items()]


def values(options):
    return {entry['Key']:[value['Value'] for value in entry['Values']] for entry in options['DhcpConfigurations']}


def test_default_options_are_real_scoped_and_keep_legacy_vpc_ids(emulator):
    process,endpoint,database,ec2=open_emulator(emulator)
    default=ec2.describe_dhcp_options()['DhcpOptions'][0];did=default['DhcpOptionsId']
    assert values(default)=={'domain-name':['ec2.internal'],'domain-name-servers':['AmazonProvidedDNS'],'ipv6-address-preferred-lease-time':['140']}
    assert default['OwnerId']=='000000000000' and default.get('Tags',[])==[]
    vid=ec2.describe_vpcs()['Vpcs'][0]['VpcId']
    custom=ec2.create_vpc(CidrBlock='10.98.0.0/16')['Vpc']
    assert custom['DhcpOptionsId']==did
    for other in [client(endpoint,account='999999999999'),client(endpoint,account='test',region='eu-west-1')]:
        own=other.describe_dhcp_options()['DhcpOptions'][0]
        assert own['DhcpOptionsId']!=did
        error('InvalidDhcpOptionID.NotFound',other.describe_dhcp_options,DhcpOptionsIds=[did])
        if other.meta.region_name=='eu-west-1':assert values(own)['domain-name']==['eu-west-1.compute.internal']
    ec2.create_tags(Resources=[did],Tags=[{'Key':'Name','Value':'kept-default'}])
    process.kill();process.wait(timeout=15);process,_,_,_=open_emulator(emulator)
    assert ec2.describe_dhcp_options(DhcpOptionsIds=[did])['DhcpOptions'][0]['Tags']==[{'Key':'Name','Value':'kept-default'}]
    # Upgrade the previous version's placeholder IDs without changing its VPCs.
    process.terminate();process.wait(timeout=15)
    with sqlite3.connect(database) as db:
        db.execute("DELETE FROM ec2_resources WHERE kind='dhcp-options' OR (kind='region-state' AND id='default-dhcp-options')")
        db.execute("UPDATE ec2_resources SET document=json_set(document,'$.dhcpOptionsId','dopt-00000000000000001') WHERE kind='vpc'")
    open_emulator(emulator)
    legacy=ec2.describe_dhcp_options()['DhcpOptions'];assert len(legacy)==1
    assert legacy[0]['DhcpOptionsId']=='dopt-00000000000000001' and values(legacy[0])==values(default)
    assert {v['VpcId'] for v in ec2.describe_vpcs()['Vpcs']}=={vid,custom['VpcId']}
    assert all(v['DhcpOptionsId']==legacy[0]['DhcpOptionsId'] for v in ec2.describe_vpcs()['Vpcs'])


def test_option_validation_tags_filters_and_failed_writes(emulator):
    _,_,database,ec2=open_emulator(emulator)
    baseline=ec2.describe_dhcp_options()['DhcpOptions']
    cases=[([], 'MissingParameter'),([{'Key':'unknown','Values':['x']}],'InvalidParameterValue'),
           (configurations(domain_name_servers=[]),'InvalidParameterValue'),
           (configurations(domain_name_servers=['1.1.1.1']*5),'InvalidParameterValue'),
           (configurations(domain_name_servers=['::1']*5),'InvalidParameterValue'),
           (configurations(domain_name_servers='not-an-address'),'InvalidParameterValue'),
           (configurations(ntp_servers='AmazonProvidedDNS'),'InvalidParameterValue'),
           (configurations(netbios_name_servers=['10.1.0.1']*5),'InvalidParameterValue'),
           (configurations(netbios_node_type='3'),'InvalidParameterValue'),
           (configurations(ipv6_address_preferred_lease_time='139'),'InvalidParameterValue'),
           (configurations(ipv6_address_preferred_lease_time='2147483648'),'InvalidParameterValue'),
           (configurations(domain_name=''), 'InvalidParameterValue'),
           (configurations(domain_name='a')*2,'InvalidParameterValue')]
    for config,code in cases:error(code,ec2.create_dhcp_options,DhcpConfigurations=config)
    options=configurations(domain_name='app.internal',domain_name_servers=['AmazonProvidedDNS','10.0.0.1','2001:db8::1'],ntp_servers=['169.254.169.123','fd00:ec2::123'],netbios_name_servers=['10.0.0.2'],netbios_node_type='2',ipv6_address_preferred_lease_time='2147483647')
    error('InvalidParameterValue',ec2.create_dhcp_options,DhcpConfigurations=options,TagSpecifications=[{'ResourceType':'vpc','Tags':[{'Key':'Name','Value':'bad'}]}])
    assert ec2.describe_dhcp_options()['DhcpOptions']==baseline
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_dhcp BEFORE INSERT ON ec2_resources WHEN NEW.kind='dhcp-options' BEGIN SELECT RAISE(FAIL,'DHCP write failed'); END")
    error('InternalError',ec2.create_dhcp_options,DhcpConfigurations=options)
    assert ec2.describe_dhcp_options()['DhcpOptions']==baseline
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_dhcp')
    row=ec2.create_dhcp_options(DhcpConfigurations=options,TagSpecifications=[{'ResourceType':'dhcp-options','Tags':[{'Key':'Name','Value':'application'}]}])['DhcpOptions'];did=row['DhcpOptionsId']
    assert values(row)=={v['Key']:v['Values'] for v in options}
    for name,value in [('dhcp-options-id',did),('key','ntp-servers'),('value','app.*'),('tag:Name','app*'),('tag-key','Name'),('tag-value','application')]:
        assert ec2.describe_dhcp_options(Filters=[{'Name':name,'Values':[value]}])['DhcpOptions']==[row]
    assert ec2.describe_tags(Filters=[{'Name':'resource-id','Values':[did]}])['Tags']==[{'Key':'Name','ResourceId':did,'ResourceType':'dhcp-options','Value':'application'}]
    ec2.create_tags(Resources=[did],Tags=[{'Key':'Name','Value':'changed'}]);ec2.delete_tags(Resources=[did],Tags=[{'Key':'Name','Value':'changed'}])
    assert not ec2.describe_dhcp_options(DhcpOptionsIds=[did])['DhcpOptions'][0].get('Tags')
    ec2.delete_dhcp_options(DhcpOptionsId=did)
    error('InvalidDhcpOptionID.NotFound',ec2.delete_dhcp_options,DhcpOptionsId=did)
    error('InvalidDhcpOptionID.Malformed',ec2.describe_dhcp_options,DhcpOptionsIds=['invalid'])


def test_association_dependency_atomicity_deletion_and_restart(emulator):
    process,endpoint,database,ec2=open_emulator(emulator)
    default=ec2.describe_dhcp_options()['DhcpOptions'][0]['DhcpOptionsId']
    vid=ec2.describe_vpcs()['Vpcs'][0]['VpcId'];other=ec2.create_vpc(CidrBlock='10.97.0.0/16')['Vpc']['VpcId']
    did=ec2.create_dhcp_options(DhcpConfigurations=configurations(domain_name='development.local'))['DhcpOptions']['DhcpOptionsId']
    def associated(vpc):return ec2.describe_vpcs(VpcIds=[vpc])['Vpcs'][0]['DhcpOptionsId']
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_dhcp_association BEFORE UPDATE ON ec2_resources WHEN NEW.kind='vpc' BEGIN SELECT RAISE(FAIL,'association write failed'); END")
    error('InternalError',ec2.associate_dhcp_options,DhcpOptionsId=did,VpcId=vid)
    assert associated(vid)==default
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_dhcp_association')
    for vpc in [vid,other]:ec2.associate_dhcp_options(DhcpOptionsId=did,VpcId=vpc)
    assert {v['VpcId'] for v in ec2.describe_vpcs(Filters=[{'Name':'dhcp-options-id','Values':[did]}])['Vpcs']}=={vid,other}
    error('DependencyViolation',ec2.delete_dhcp_options,DhcpOptionsId=did)
    error('InvalidDhcpOptionID.NotFound',client(endpoint,account='999999999999').associate_dhcp_options,DhcpOptionsId=did,VpcId=vid)
    process.kill();process.wait(timeout=15);process,_,_,_=open_emulator(emulator)
    assert associated(vid)==associated(other)==did
    ec2.associate_dhcp_options(DhcpOptionsId='default',VpcId=vid)
    assert associated(vid)=='default'
    error('DependencyViolation',ec2.delete_dhcp_options,DhcpOptionsId=did)
    ec2.delete_vpc(VpcId=other);ec2.delete_dhcp_options(DhcpOptionsId=did)
    # Even the default set is deletable once detached, and must stay deleted.
    ec2.delete_dhcp_options(DhcpOptionsId=default)
    process.kill();process.wait(timeout=15);open_emulator(emulator)
    assert not ec2.describe_dhcp_options()['DhcpOptions']
    new=ec2.create_vpc(CidrBlock='10.96.0.0/16')['Vpc'];assert new['DhcpOptionsId']=='default'
    ec2.delete_vpc(VpcId=new['VpcId']);cleanup(ec2,vid)
    new=ec2.create_default_vpc()['Vpc'];assert new['DhcpOptionsId']=='default'
    assert not ec2.describe_dhcp_options()['DhcpOptions']
    cleanup(ec2,new['VpcId'])


def test_paginated_options_scope_deletion_and_restart(emulator):
    process,endpoint,_,ec2=open_emulator(emulator)
    ids=[]
    for n in range(12):ids.append(ec2.create_dhcp_options(DhcpConfigurations=configurations(domain_name=f'app-{n}.local'),TagSpecifications=[{'ResourceType':'dhcp-options','Tags':[{'Key':'app','Value':'yes'}]}])['DhcpOptions']['DhcpOptionsId'])
    filters=[{'Name':'tag:app','Values':['yes']}]
    first=ec2.describe_dhcp_options(MaxResults=5,Filters=filters);assert len(first['DhcpOptions'])==5
    token=first['NextToken'];last=first['DhcpOptions'][-1]['DhcpOptionsId']
    ec2.delete_dhcp_options(DhcpOptionsId=last)
    process.kill();process.wait(timeout=15);open_emulator(emulator)
    second=ec2.describe_dhcp_options(MaxResults=7,Filters=filters,NextToken=token)
    assert len(second['DhcpOptions'])==7 and 'NextToken' not in second
    assert {v['DhcpOptionsId'] for v in first['DhcpOptions']+second['DhcpOptions']}==set(ids)
    for other in [client(endpoint,account='999999999999'),client(endpoint,account='test',region='eu-west-1')]:
        error('InvalidNextToken',other.describe_dhcp_options,MaxResults=5,Filters=filters,NextToken=token)
    error('InvalidNextToken',ec2.describe_dhcp_options,NextToken=token)
    error('InvalidNextToken',ec2.describe_dhcp_options,Filters=filters,NextToken='bad-token')
    response=requests.post(endpoint,headers={'Authorization':'AWS4-HMAC-SHA256 Credential=test/20261127/us-east-1/ec2/aws4_request, SignedHeaders=host, Signature=local'},data={'Action':'DescribeDhcpOptions','Version':'2016-11-15','MaxResults':'4'},timeout=10)
    assert response.status_code==400 and '<Code>InvalidMaxResults</Code>' in response.text
    error('InvalidParameterCombination',ec2.describe_dhcp_options,MaxResults=5,DhcpOptionsIds=[ids[0]])
    result=list(ec2.get_paginator('describe_dhcp_options').paginate(Filters=filters,PaginationConfig={'PageSize':5}))
    assert sum(len(p['DhcpOptions']) for p in result)==11


def test_default_option_initialization_is_atomic_and_concurrent(emulator):
    _,_,database,ec2=open_emulator(emulator)
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_dhcp_marker BEFORE INSERT ON ec2_resources WHEN NEW.kind='region-state' AND NEW.id='default-dhcp-options' BEGIN SELECT RAISE(FAIL,'DHCP marker failed'); END")
    error('InternalError',ec2.describe_dhcp_options)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ec2_resources').fetchone()[0]==0
        db.execute('DROP TRIGGER reject_dhcp_marker')
    def discover(_):return ec2.describe_dhcp_options()['DhcpOptions'][0]['DhcpOptionsId']
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:ids=list(pool.map(discover,range(6)))
    assert len(set(ids))==1 and len(ec2.describe_vpcs()['Vpcs'])==1


def test_option_sets_associations_and_deleted_default_survive_module_switches(emulator):
    s3=os.environ.get('AWS_MOCK_S3_BINARY')
    if not s3:pytest.skip('Set AWS_MOCK_S3_BINARY for module isolation')
    process,endpoint,database,ec2=open_emulator(emulator)
    vid=ec2.describe_vpcs()['Vpcs'][0]['VpcId'];default=ec2.describe_dhcp_options()['DhcpOptions'][0]['DhcpOptionsId']
    did=ec2.create_dhcp_options(DhcpConfigurations=configurations(domain_name='retained.internal',domain_name_servers='AmazonProvidedDNS'))['DhcpOptions']['DhcpOptionsId']
    ec2.associate_dhcp_options(DhcpOptionsId=did,VpcId=vid);ec2.delete_dhcp_options(DhcpOptionsId=default)
    before=ec2.describe_dhcp_options()['DhcpOptions']
    with sqlite3.connect(database) as db:snapshot=db.execute('SELECT kind,id,document FROM ec2_resources ORDER BY kind,id').fetchall()
    process.kill();process.wait(timeout=15);process,_,_=emulator(executable=s3)
    assert set(requests.get(endpoint+'/health',timeout=5).json()['services'])=={'s3'}
    error('NotImplemented',ec2.describe_dhcp_options)
    with sqlite3.connect(database) as db:assert db.execute('SELECT kind,id,document FROM ec2_resources ORDER BY kind,id').fetchall()==snapshot
    process.terminate();process.wait(timeout=15);open_emulator(emulator)
    assert ec2.describe_dhcp_options()['DhcpOptions']==before
    assert ec2.describe_vpcs(VpcIds=[vid])['Vpcs'][0]['DhcpOptionsId']==did
    new=ec2.create_vpc(CidrBlock='10.92.0.0/16')['Vpc'];assert new['DhcpOptionsId']=='default'
    ec2.delete_vpc(VpcId=new['VpcId']);cleanup(ec2,vid);ec2.delete_dhcp_options(DhcpOptionsId=did)
    assert not ec2.describe_dhcp_options()['DhcpOptions']
