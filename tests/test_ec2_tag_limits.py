import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest
from botocore.exceptions import ClientError
from test_instances import AMI, ec2_client, vm_tools


def rejected(code, operation, **arguments):
    with pytest.raises(ClientError) as error: operation(**arguments)
    assert error.value.response['Error']['Code'] == code


def tag_list(count):
    return [{'Key':f'key-{n}','Value':'original'} for n in range(count)]


def test_tag_count_excludes_system_tags_and_failed_batches_are_atomic(emulator):
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process,endpoint,database = emulator(executable=binary); api = ec2_client(endpoint)
    vpcs = [api.create_vpc(CidrBlock=f'10.{116+n}.0.0/16',TagSpecifications=[{'ResourceType':'vpc','Tags':tag_list(48+2*n)}])['Vpc']['VpcId'] for n in range(2)]
    with sqlite3.connect(database) as db:
        document = json.loads(db.execute('SELECT document FROM ec2_resources WHERE id=?',(vpcs[1],)).fetchone()[0])
        document['tagSet'].append({'key':'aws:owner','value':'retained'})
        db.execute('UPDATE ec2_resources SET document=? WHERE id=?',(json.dumps(document),vpcs[1]))
    def current(): return api.describe_vpcs(VpcIds=vpcs)['Vpcs']
    before = current()
    rejected('TagLimitExceeded',api.create_tags,Resources=vpcs,Tags=[{'Key':'new-a','Value':'a'},{'Key':'new-b','Value':'b'}])
    assert current() == before
    api.create_tags(Resources=vpcs,Tags=[{'Key':'key-0','Value':'updated'},{'Key':'key-0','Value':'last'}])
    assert all(next(t['Value'] for t in v['Tags'] if t['Key']=='key-0')=='last' for v in current())
    assert [len(v['Tags']) for v in current()] == [48,51]
    api.delete_tags(Resources=[vpcs[1]],Tags=[{'Key':'key-1'}])
    api.create_tags(Resources=[vpcs[1]],Tags=[{'Key':'replacement','Value':'value'}])
    expected = current()
    process.terminate();process.wait(timeout=10);emulator(executable=binary)
    assert current() == expected
    for vpc in vpcs: api.delete_vpc(VpcId=vpc)


def test_concurrent_tag_updates_cannot_exceed_resource_limit(emulator):
    _,endpoint,_ = emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY')); api=ec2_client(endpoint)
    vpc=api.create_vpc(CidrBlock='10.115.0.0/16')['Vpc']['VpcId']
    api.create_tags(Resources=[vpc],Tags=tag_list(49)); ready=Barrier(2)
    def add(n):
        ready.wait(timeout=10)
        try: api.create_tags(Resources=[vpc],Tags=[{'Key':f'concurrent-{n}','Value':'yes'}]); return True
        except ClientError as error:
            assert error.response['Error']['Code']=='TagLimitExceeded'; return False
    with ThreadPoolExecutor(max_workers=2) as pool: assert sorted(pool.map(add,range(2))) == [False,True]
    tags=api.describe_vpcs(VpcIds=[vpc])['Vpcs'][0]['Tags']
    assert len(tags)==50 and sum(t['Key'].startswith('concurrent-') for t in tags)==1
    api.delete_vpc(VpcId=vpc)


@pytest.mark.parametrize('tag', [{'Key':'k'*129,'Value':'v'},{'Key':'k','Value':'v'*257},{'Key':'😀'*129,'Value':'v'},{'Key':'k','Value':'😀'*257}])
def test_tag_lengths_use_unicode_characters_and_failed_updates_leave_tags(emulator,tag):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'));api=ec2_client(endpoint)
    vpc=api.create_vpc(CidrBlock='10.114.0.0/16')['Vpc']['VpcId']
    valid=[{'Key':'😀'*128,'Value':'😀'*256}]
    api.create_tags(Resources=[vpc],Tags=valid)
    rejected('InvalidParameterValue',api.create_tags,Resources=[vpc],Tags=[{'Key':'extra','Value':'rollback'},tag])
    assert api.describe_vpcs(VpcIds=[vpc])['Vpcs'][0]['Tags']==valid
    api.delete_vpc(VpcId=vpc)


@pytest.mark.parametrize('resource', ['vpc','subnet','security-group','network-interface','route-table','key-pair'])
def test_invalid_creation_tags_leave_no_resource(emulator,resource):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'));api=ec2_client(endpoint)
    vpc=api.create_vpc(CidrBlock='10.113.0.0/16')['Vpc']['VpcId']
    subnet=api.create_subnet(VpcId=vpc,CidrBlock='10.113.0.0/24')['Subnet']['SubnetId']
    operation,args={
        'vpc':(api.create_vpc,dict(CidrBlock='10.112.0.0/16')),
        'subnet':(api.create_subnet,dict(VpcId=vpc,CidrBlock='10.113.1.0/24')),
        'security-group':(api.create_security_group,dict(VpcId=vpc,GroupName='invalid-tags',Description='Creation rollback')),
        'network-interface':(api.create_network_interface,dict(SubnetId=subnet)),
        'route-table':(api.create_route_table,dict(VpcId=vpc)),
        'key-pair':(api.create_key_pair,dict(KeyName='invalid-tags',KeyType='ed25519')),
    }[resource]
    def stored():
        with sqlite3.connect(database) as db: return db.execute('SELECT * FROM ec2_resources ORDER BY account,region,kind,id').fetchall()
    before=stored()
    for tags,code in [(tag_list(51),'TagLimitExceeded'),([{'Key':'k'*129,'Value':'v'}],'InvalidParameterValue'),([{'Key':'k','Value':'v'*257}],'InvalidParameterValue')]:
        rejected(code,operation,**args,TagSpecifications=[{'ResourceType':resource,'Tags':tags}])
        assert stored()==before
    api.delete_subnet(SubnetId=subnet);api.delete_vpc(VpcId=vpc)


def test_invalid_launch_tags_leave_no_disks_interfaces_or_instances(emulator,vm_tools):
    qemu,qemu_img,image=vm_tools
    _,endpoint,database=emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}',executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    api=ec2_client(endpoint)
    vpc=api.create_vpc(CidrBlock='10.111.0.0/16')['Vpc']['VpcId']
    subnet=api.create_subnet(VpcId=vpc,CidrBlock='10.111.0.0/24')['Subnet']['SubnetId']
    for kind in ['instance','volume','network-interface']:
        rejected('TagLimitExceeded',api.run_instances,ImageId=AMI,MinCount=1,MaxCount=1,SubnetId=subnet,TagSpecifications=[{'ResourceType':kind,'Tags':tag_list(51)}])
        assert not api.describe_instances()['Reservations']
        assert not api.describe_volumes()['Volumes']
        assert not api.describe_network_interfaces()['NetworkInterfaces']
        root=database.with_suffix('.ec2')
        assert not root.exists() or not list(root.glob('i-*/root.qcow2'))
    api.delete_subnet(SubnetId=subnet);api.delete_vpc(VpcId=vpc)


def test_legacy_overlimit_tags_remain_removable(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'));api=ec2_client(endpoint)
    vpc=api.create_vpc(CidrBlock='10.110.0.0/16')['Vpc']['VpcId']
    with sqlite3.connect(database) as db:
        tags=[{'key':t['Key'],'value':t['Value']} for t in tag_list(51)]
        tags.append({'key':'aws:owner','value':'retained'})
        db.execute("UPDATE ec2_resources SET document=json_set(document,'$.tagSet',json(?)) WHERE id=?",(json.dumps(tags),vpc))
    api.delete_tags(Resources=[vpc],Tags=[{'Key':'key-50'}])
    api.create_tags(Resources=[vpc],Tags=[{'Key':'key-0','Value':'valid-update'}])
    assert len(api.describe_vpcs(VpcIds=[vpc])['Vpcs'][0]['Tags'])==51
    api.delete_tags(Resources=[vpc])
    assert api.describe_vpcs(VpcIds=[vpc])['Vpcs'][0]['Tags']==[{'Key':'aws:owner','Value':'retained'}]
    api.delete_vpc(VpcId=vpc)


@pytest.mark.parametrize('action', ['create_tags','delete_tags'])
def test_invalid_tag_targets_report_aws_errors_and_preserve_the_batch(emulator,action):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'));api=ec2_client(endpoint)
    vpc=api.create_vpc(CidrBlock='10.109.0.0/16')['Vpc']['VpcId']
    api.create_tags(Resources=[vpc],Tags=[{'Key':'Name','Value':'preserve'}])
    operation=getattr(api,action)
    for resources,code in [([], 'MissingParameter'),([vpc,'not-an-id'],'InvalidID')]:
        rejected(code,operation,Resources=resources,Tags=[{'Key':'Name','Value':'change'}])
        assert api.describe_vpcs(VpcIds=[vpc])['Vpcs'][0]['Tags']==[{'Key':'Name','Value':'preserve'}]
    api.delete_vpc(VpcId=vpc)
