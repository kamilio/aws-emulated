import sqlite3

import pytest
import requests

from test_ec2_cpu_options import start, instance
from test_instances import AMI, ec2_client, vm_tools
from test_ec2_acls import client
from test_ebs_attachments import network
from test_launch_templates import error


def credit(ec2, iid):
    return ec2.describe_instance_credit_specifications(InstanceIds=[iid])['InstanceCreditSpecifications'][0]['CpuCredits']


def update(ec2, iid, value, **kwargs):
    return ec2.modify_instance_credit_specification(InstanceCreditSpecifications=[{'InstanceId':iid,'CpuCredits':value}],**kwargs)


@pytest.fixture
def setup(emulator,vm_tools):
    process,endpoint,database=start(emulator,vm_tools);ec2=ec2_client(endpoint)
    _,subnet,group=network(ec2);ids=[]
    def launch(kind='t3.micro', **extra):
        request=dict(ImageId=AMI,InstanceType=kind,MinCount=1,MaxCount=1,SubnetId=subnet,SecurityGroupIds=[group])
        request.update(extra)
        iid=ec2.run_instances(**request)['Instances'][0]['InstanceId'];ids.append(iid)
        ec2.get_waiter('instance_running').wait(InstanceIds=[iid],WaiterConfig={'Delay':1,'MaxAttempts':90})
        return iid
    yield process,endpoint,database,ec2,launch
    for iid in set(ids):
        ec2.terminate_instances(InstanceIds=[iid],Force=True)


def test_defaults_launch_templates_resize_and_restart(setup,emulator,vm_tools):
    process,endpoint,database,ec2,launch=setup
    for family,value in [('t2','standard'),('t3','unlimited'),('t3a','unlimited'),('t4g','unlimited'),('t8i','unlimited')]:
        assert ec2.get_default_credit_specification(InstanceFamily=family)['InstanceFamilyCreditSpecification']=={'InstanceFamily':family,'CpuCredits':value}
    old=launch();standard=launch('t2.micro');fixed=launch('c6i.large')
    assert [credit(ec2,i) for i in [old,standard,fixed]]==['unlimited','standard','standard']
    ec2.modify_default_credit_specification(InstanceFamily='t3',CpuCredits='standard')
    current=launch();override=launch(CreditSpecification={'CpuCredits':'unlimited'})
    assert credit(ec2,old)=='unlimited' and credit(ec2,current)=='standard' and credit(ec2,override)=='unlimited'
    for other in [client(endpoint,account='999999999999'),client(endpoint,region='eu-west-1')]:
        assert other.get_default_credit_specification(InstanceFamily='t3')['InstanceFamilyCreditSpecification']['CpuCredits']=='unlimited'
    tid=ec2.create_launch_template(LaunchTemplateName='credits',LaunchTemplateData={'CreditSpecification':{'CpuCredits':'standard'}})['LaunchTemplate']['LaunchTemplateId']
    templated=launch(LaunchTemplate={'LaunchTemplateId':tid})
    assert credit(ec2,templated)=='standard'
    ec2.create_launch_template_version(LaunchTemplateId=tid,SourceVersion='1',LaunchTemplateData={'CreditSpecification':{'CpuCredits':'unlimited'}})
    versioned=launch(LaunchTemplate={'LaunchTemplateId':tid,'Version':'2'})
    assert credit(ec2,versioned)=='unlimited'
    assert ec2.describe_launch_template_versions(LaunchTemplateId=tid)['LaunchTemplateVersions'][0]['LaunchTemplateData']['CreditSpecification']=={'CpuCredits':'standard'}
    for iid,kind,expected in [(old,'c6i.large','unlimited'),(standard,'t3.micro','standard'),(fixed,'t3.micro','standard')]:
        ec2.stop_instances(InstanceIds=[iid],Force=True)
        ec2.modify_instance_attribute(InstanceId=iid,InstanceType={'Value':kind})
        assert credit(ec2,iid)==expected
    process.kill();process.wait(timeout=15);start(emulator,vm_tools)
    assert ec2.get_default_credit_specification(InstanceFamily='t3')['InstanceFamilyCreditSpecification']['CpuCredits']=='standard'
    assert credit(ec2,current)=='standard' and credit(ec2,old)=='unlimited'
    ec2.delete_launch_template(LaunchTemplateId=tid)


def test_invalid_configuration_and_failed_writes_leave_state_unchanged(setup):
    _,_,database,ec2,launch=setup
    iid=launch()
    before=ec2.describe_instances()['Reservations']
    error('InvalidParameterValue',launch,CreditSpecification={'CpuCredits':'broken'})
    error('InvalidParameterValue',launch,kind='c6i.large',CreditSpecification={'CpuCredits':'standard'})
    assert ec2.describe_instances()['Reservations']==before
    error('InvalidParameterValue',ec2.create_launch_template,LaunchTemplateName='bad',LaunchTemplateData={'CreditSpecification':{'CpuCredits':'bad'}})
    error('InvalidParameterValue',ec2.create_launch_template,LaunchTemplateName='bad',LaunchTemplateData={'InstanceType':'c6i.large','CreditSpecification':{'CpuCredits':'standard'}})
    assert not ec2.describe_launch_templates()['LaunchTemplates']
    error('InvalidParameterValue',ec2.modify_default_credit_specification,InstanceFamily='t3',CpuCredits='bad')
    error('InvalidParameterValue',ec2.get_default_credit_specification,InstanceFamily='c6i')
    error('InvalidParameterValue',update,ec2=ec2,iid=iid,value='bad')
    assert credit(ec2,iid)=='unlimited'
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_credit BEFORE UPDATE OF attributes ON ec2_resources WHEN NEW.kind='instance' BEGIN SELECT RAISE(FAIL,'credit write failed'); END")
    error('InternalError',update,ec2=ec2,iid=iid,value='standard',ClientToken='rollback')
    assert credit(ec2,iid)=='unlimited'
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM ec2_resources WHERE kind='credit-request'").fetchone()[0]==0
        db.execute('DROP TRIGGER reject_credit')
        db.execute("CREATE TRIGGER reject_credit_token BEFORE INSERT ON ec2_resources WHEN NEW.kind='credit-request' BEGIN SELECT RAISE(FAIL,'token write failed'); END")
    error('InternalError',update,ec2=ec2,iid=iid,value='standard',ClientToken='rollback')
    assert credit(ec2,iid)=='unlimited'
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_credit_token')
    update(ec2,iid,'standard',ClientToken='rollback')
    assert credit(ec2,iid)=='standard'


def test_batch_errors_atomicity_tokens_and_restart(setup,emulator,vm_tools):
    process,endpoint,_,ec2,launch=setup
    iid=launch();fixed=launch('c6i.large')
    spec=lambda i,v:{'InstanceId':i,'CpuCredits':v}
    result=ec2.modify_instance_credit_specification(InstanceCreditSpecifications=[spec(iid,'standard'),spec(fixed,'unlimited')],ClientToken='batch')
    assert result['SuccessfulInstanceCreditSpecifications']==[{'InstanceId':iid}]
    assert result['UnsuccessfulInstanceCreditSpecifications'][0]['Error']['Code']=='InstanceCreditSpecification.NotSupported'
    assert credit(ec2,iid)=='standard' and credit(ec2,fixed)=='standard'
    update(ec2,iid,'unlimited')
    error('InvalidInstanceID.NotFound',ec2.modify_instance_credit_specification,InstanceCreditSpecifications=[spec(iid,'standard'),spec('i-00000000000000000','standard')])
    error('InvalidParameterValue',ec2.modify_instance_credit_specification,InstanceCreditSpecifications=[spec(iid,'standard'),spec(fixed,'bad')])
    assert credit(ec2,iid)=='unlimited'
    error('InvalidInstanceID.Malformed',update,ec2=ec2,iid='not-an-instance',value='standard')
    for other in [client(endpoint,account='999999999999'),client(endpoint,region='eu-west-1')]:
        error('InvalidInstanceID.NotFound',update,ec2=other,iid=iid,value='standard',ClientToken='batch')
    ec2.stop_instances(InstanceIds=[iid],Force=True)
    update(ec2,iid,'standard');update(ec2,iid,'unlimited')
    process.kill();process.wait(timeout=15);start(emulator,vm_tools)
    replay=ec2.modify_instance_credit_specification(InstanceCreditSpecifications=[spec(iid,'standard'),spec(fixed,'unlimited')],ClientToken='batch')
    for field in ['SuccessfulInstanceCreditSpecifications','UnsuccessfulInstanceCreditSpecifications']:assert replay[field]==result[field]
    assert credit(ec2,iid)=='unlimited'
    error('IdempotentParameterMismatch',update,ec2=ec2,iid=iid,value='standard',ClientToken='batch')
    ec2.terminate_instances(InstanceIds=[iid],Force=True)
    error('InvalidInstanceID.NotFound',update,ec2=ec2,iid=iid,value='standard')


def test_unlimited_listing_pagination_scope_and_legacy_defaults(setup,emulator,vm_tools):
    process,endpoint,database,ec2,launch=setup
    ids=[launch() for _ in range(7)];standard=launch('t2.micro');fixed=launch('c6i.large')
    # Existing saved instances have no dedicated credit field.
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ec2_resources SET attributes=json_remove(attributes,'$.cpuCredits') WHERE id IN (?,?)",[ids[0],standard])
    assert credit(ec2,ids[0])=='unlimited' and credit(ec2,standard)=='standard'
    first=ec2.describe_instance_credit_specifications(MaxResults=5)
    assert [r['InstanceId'] for r in first['InstanceCreditSpecifications']]==sorted(ids)[:5]
    token=first['NextToken']
    for other in [client(endpoint,account='999999999999'),client(endpoint,region='eu-west-1')]:
        error('InvalidParameterValue',other.describe_instance_credit_specifications,NextToken=token)
    error('InvalidParameterValue',ec2.describe_instance_credit_specifications,NextToken=token,Filters=[{'Name':'instance-id','Values':['i-*']}])
    error('InvalidParameterValue',ec2.describe_instance_credit_specifications,InstanceIds=[ids[0]],MaxResults=5)
    for size in [0,4,1001]:
        response=requests.post(endpoint,headers={'Authorization':'AWS4-HMAC-SHA256 Credential=test/20261127/us-east-1/ec2/aws4_request'},data={'Action':'DescribeInstanceCreditSpecifications','Version':'2016-11-15','MaxResults':str(size)},timeout=10)
        assert response.status_code==400 and '<Code>InvalidParameterValue</Code>' in response.text
    error('InvalidParameterValue',ec2.describe_instance_credit_specifications,Filters=[{'Name':'instance-type','Values':['t3.micro']}])
    process.kill();process.wait(timeout=15);start(emulator,vm_tools)
    rest=ec2.describe_instance_credit_specifications(NextToken=token,MaxResults=10)
    assert [r['InstanceId'] for r in rest['InstanceCreditSpecifications']]==sorted(ids)[5:] and 'NextToken' not in rest
    rows=[r for page in ec2.get_paginator('describe_instance_credit_specifications').paginate(PaginationConfig={'PageSize':5}) for r in page['InstanceCreditSpecifications']]
    assert [r['InstanceId'] for r in rows]==sorted(ids)
    assert ec2.describe_instance_credit_specifications(Filters=[{'Name':'instance-id','Values':[standard]}])['InstanceCreditSpecifications']==[]
    assert credit(ec2,fixed)=='standard'
