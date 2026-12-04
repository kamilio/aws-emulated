from concurrent.futures import ThreadPoolExecutor

from test_sns import client
from test_ec2_acls import failure


def test_hierarchical_pools_cross_region_vpcs_release_and_restart(emulator):
    process,endpoint,_=emulator()
    home=client(endpoint,'ec2',region='us-west-2')
    ec2=client(endpoint,'ec2')
    ipam=home.create_ipam(Description='Local addresses',OperatingRegions=[{'RegionName':'us-east-1'},{'RegionName':'us-west-2'}],ClientToken='ipam')['Ipam']
    assert home.create_ipam(Description='Local addresses',OperatingRegions=[{'RegionName':'us-east-1'},{'RegionName':'us-west-2'}],ClientToken='ipam')['Ipam']['IpamId']==ipam['IpamId']
    failure('IdempotentParameterMismatch',home.create_ipam,Description='changed',ClientToken='ipam')
    failure('NotImplemented',home.create_ipam_pool,IpamScopeId=ipam['PrivateDefaultScopeId'],AddressFamily='ipv4',AutoImport=True)
    assert home.describe_ipam_pools()['IpamPools']==[]
    parent=home.create_ipam_pool(IpamScopeId=ipam['PrivateDefaultScopeId'],AddressFamily='ipv4')['IpamPool']
    home.provision_ipam_pool_cidr(IpamPoolId=parent['IpamPoolId'],Cidr='10.0.0.0/8')
    pool=home.create_ipam_pool(IpamScopeId=ipam['PrivateDefaultScopeId'],SourceIpamPoolId=parent['IpamPoolId'],AddressFamily='ipv4',Locale='us-east-1',AllocationMinNetmaskLength=20,AllocationMaxNetmaskLength=24,AllocationDefaultNetmaskLength=24,TagSpecifications=[{'ResourceType':'ipam-pool','Tags':[{'Key':'environment','Value':'local'}]}])['IpamPool']
    pool_id=pool['IpamPoolId']
    home.provision_ipam_pool_cidr(IpamPoolId=pool_id,NetmaskLength=16)
    described=home.describe_ipam_pools(Filters=[{'Name':'locale','Values':['us-east-1']},{'Name':'tag:environment','Values':['local']}])['IpamPools']
    assert [p['IpamPoolId'] for p in described]==[pool_id]
    assert described[0]['IpamScopeType']=='private'
    assert home.get_ipam_pool_cidrs(IpamPoolId=pool_id)['IpamPoolCidrs'][0]['Cidr']=='10.0.0.0/16'
    failure('InvalidParameterValue',home.create_vpc,Ipv4IpamPoolId=pool_id,Ipv4NetmaskLength=24)
    failure('InvalidParameterValue',ec2.create_vpc,Ipv4IpamPoolId=pool_id,Ipv4NetmaskLength=19)
    failure('InvalidParameterValue',ec2.create_vpc,Ipv4IpamPoolId=pool_id,CidrBlock='10.1.0.0/16')
    with ThreadPoolExecutor(max_workers=8) as workers:
        vpcs=list(workers.map(lambda _:ec2.create_vpc(Ipv4IpamPoolId=pool_id,Ipv4NetmaskLength=24)['Vpc'],range(8)))
    assert len({v['CidrBlock'] for v in vpcs})==8
    allocations=home.get_ipam_pool_allocations(IpamPoolId=pool_id)['IpamPoolAllocations']
    assert {a['ResourceId'] for a in allocations}=={v['VpcId'] for v in vpcs}
    assert all(a['ResourceRegion']=='us-east-1' and a['ResourceType']=='vpc' for a in allocations)
    failure('DependencyViolation',home.delete_ipam_pool,IpamPoolId=pool_id)
    failure('DependencyViolation',home.deprovision_ipam_pool_cidr,IpamPoolId=pool_id,Cidr='10.0.0.0/16')
    first=vpcs.pop(0)
    ec2.delete_vpc(VpcId=first['VpcId'])
    replacement=ec2.create_vpc(Ipv4IpamPoolId=pool_id)['Vpc']
    assert replacement['CidrBlock']==first['CidrBlock']
    vpcs.append(replacement)
    process.kill();process.wait(timeout=15);emulator()
    assert len(home.get_ipam_pool_allocations(IpamPoolId=pool_id)['IpamPoolAllocations'])==8
    for vpc in vpcs:ec2.delete_vpc(VpcId=vpc['VpcId'])
    home.deprovision_ipam_pool_cidr(IpamPoolId=pool_id,Cidr='10.0.0.0/16')
    assert home.get_ipam_pool_allocations(IpamPoolId=parent['IpamPoolId'])['IpamPoolAllocations']==[]
    home.delete_ipam_pool(IpamPoolId=pool_id)
    home.delete_ipam_pool(IpamPoolId=parent['IpamPoolId'])
    home.delete_ipam(IpamId=ipam['IpamId'])
    assert home.describe_ipams()['Ipams']==[]


def test_ipv6_allocations_do_not_scan_addresses_and_are_scoped(emulator):
    _,endpoint,_=emulator()
    api=client(endpoint,'ec2')
    ipam=api.create_ipam()['Ipam']
    pool=api.create_ipam_pool(IpamScopeId=ipam['PrivateDefaultScopeId'],AddressFamily='ipv6',AllocationDefaultNetmaskLength=64)['IpamPool']['IpamPoolId']
    api.provision_ipam_pool_cidr(IpamPoolId=pool,Cidr='fd00::/8')
    large=api.allocate_ipam_pool_cidr(IpamPoolId=pool,Cidr='fd00::/16')['IpamPoolAllocation']
    small=api.allocate_ipam_pool_cidr(IpamPoolId=pool,ClientToken='small')['IpamPoolAllocation']
    assert small['Cidr']=='fd01::/64'
    assert api.allocate_ipam_pool_cidr(IpamPoolId=pool,ClientToken='small')['IpamPoolAllocation']==small
    failure('InsufficientCidrBlocks',api.allocate_ipam_pool_cidr,IpamPoolId=pool,Cidr='fd00:1::/64')
    assert client(endpoint,'ec2',region='eu-west-1').describe_ipam_pools()['IpamPools']==[]
    for allocation in [large,small]:
        api.release_ipam_pool_allocation(IpamPoolId=pool,IpamPoolAllocationId=allocation['IpamPoolAllocationId'],Cidr=allocation['Cidr'])
    assert api.get_ipam_pool_allocations(IpamPoolId=pool)['IpamPoolAllocations']==[]
