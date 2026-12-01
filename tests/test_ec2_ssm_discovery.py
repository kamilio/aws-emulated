"""EC2 resolves SSM aliases without sharing the parameter database."""
from concurrent.futures import ThreadPoolExecutor
import os
import sqlite3

import pytest
from botocore.exceptions import BotoCoreError

from test_discovered_logs import services
from test_ssm_discovered_images import ec2_arguments
from test_ec2_ssm import AMI, SECOND, PUBLIC, PUBLIC_AMI, parameter, template, versions, error
from test_instances import vm_tools
from test_rds import client
from test_service_discovery import publish
from test_secretsmanager_discovered_writes import delayed_kms


@pytest.fixture
def independent(services, vm_tools):
    arguments = (*ec2_arguments(vm_tools), '--ec2-image', f'{PUBLIC_AMI}={vm_tools[2]}')
    process, endpoint, database = services('ec2', *arguments)
    source, source_endpoint, _ = services('ssm')
    return client(endpoint, 'ec2'), client(source_endpoint, 'ssm'), process, source, database, arguments


def test_aliases_versions_public_parameters_and_independent_restarts(independent, services):
    ec2, ssm, process, source, database, arguments = independent
    parameter(ssm); ssm.label_parameter_version(Name='/app/image', Labels=['stable'])
    alias = 'resolve:ssm:/app/image'
    tid = template(ec2, alias, ClientToken='create')
    request = dict(LaunchTemplateId=tid, SourceVersion='1', LaunchTemplateData={'ImageId':alias+':1'}, ClientToken='version')
    saved = ec2.create_launch_template_version(**request)['LaunchTemplateVersion']
    ec2.create_launch_template_version(LaunchTemplateId=tid, SourceVersion='1', LaunchTemplateData={'ImageId':alias+':stable'})
    parameter(ssm, value=SECOND, Overwrite=True)
    assert [v['LaunchTemplateData']['ImageId'] for v in versions(ec2, tid, ResolveAlias=True)] == [SECOND, AMI, AMI]
    assert [v['LaunchTemplateData']['ImageId'] for v in versions(ec2, tid)] == [alias, alias+':1', alias+':stable']
    ssm.label_parameter_version(Name='/app/image', ParameterVersion=2, Labels=['stable'])
    assert versions(ec2, tid, Versions=['3'], ResolveAlias=True)[0]['LaunchTemplateData']['ImageId'] == SECOND
    arn = ssm.get_parameter(Name='/app/image')['Parameter']['ARN']
    for i, reference in enumerate([arn+':1', PUBLIC, ssm.get_parameter(Name=PUBLIC)['Parameter']['ARN']]):
        other = template(ec2, 'resolve:ssm:'+reference, name='selector-'+str(i))
        assert versions(ec2, other, ResolveAlias=True)[0]['LaunchTemplateData']['ImageId'] == (AMI if i==0 else PUBLIC_AMI)
    process.kill(); process.wait(timeout=10); services('ec2', *arguments)
    source.kill(); source.wait(timeout=10); services('ssm')
    assert versions(ec2, tid, Versions=['3'], ResolveAlias=True)[0]['LaunchTemplateData']['ImageId'] == SECOND
    ssm.delete_parameter(Name='/app/image')
    assert versions(ec2, tid, ResolveAlias=True)[0]['LaunchTemplateData']['ImageId'] == alias
    assert template(ec2, alias, ClientToken='create') == tid
    assert ec2.create_launch_template_version(**request)['LaunchTemplateVersion'] == saved
    error('IdempotentParameterMismatch', ec2.create_launch_template_version, **dict(request, VersionDescription='changed'))
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='ssm_parameters'").fetchall()
        document = db.execute("SELECT attributes FROM ec2_resources WHERE id=?", [tid]).fetchone()[0]
        assert alias in document and AMI not in document and SECOND not in document


def test_invalid_aliases_and_failed_writes_leave_no_resources(independent, services):
    ec2, ssm, _, _, database, _ = independent
    parameter(ssm)
    ssm.put_parameter(Name='/text', Type='String', Value=AMI)
    ssm.put_parameter(Name='/list', Type='StringList', Value=AMI)
    arn = ssm.get_parameter(Name='/app/image')['Parameter']['ARN']
    for name in ['/missing', '/text', '/list', '/app/image:99', '/aws/reference/secretsmanager/private',
                 arn.replace('000000000000', '111111111111'), arn.replace('us-east-1', 'eu-west-1')]:
        alias = 'resolve:ssm:'+name
        error('SsmInvalidParameter', template, ec2, alias)
        error('InvalidAMIID.NotFound', ec2.run_instances, ImageId=alias, MinCount=1, MaxCount=1)
    error('InvalidAMIID.Malformed', ec2.run_instances, ImageId='resolve:ssm:', MinCount=1, MaxCount=1)
    error('InvalidParameterValue', template, ec2, 'resolve:ssm:/missing', VersionDescription='x'*256)
    assert not ec2.describe_launch_templates()['LaunchTemplates']
    assert not ec2.describe_instances()['Reservations']
    assert not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not ec2.describe_volumes()['Volumes']
    tid = template(ec2, 'resolve:ssm:/app/image')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_template BEFORE UPDATE ON ec2_resources WHEN NEW.kind='launch-template' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', ec2.create_launch_template_version, LaunchTemplateId=tid, SourceVersion='1', LaunchTemplateData={})
    assert len(versions(ec2, tid)) == 1


def test_outages_replays_and_page_only_resolution(independent, services, tmp_path):
    ec2, ssm, _, source, _, _ = independent
    parameter(ssm)
    tid = template(ec2, AMI)
    ec2.create_launch_template_version(LaunchTemplateId=tid, LaunchTemplateData={'ImageId':'resolve:ssm:/app/image'}, ClientToken='saved')
    source.kill(); source.wait(timeout=10)
    # Resolving a page containing no aliases must not contact SSM.
    assert versions(ec2, tid, MaxResults=1, ResolveAlias=True)[0]['LaunchTemplateData']['ImageId'] == AMI
    assert len(versions(ec2, tid)) == 2
    error('InternalError', ec2.describe_launch_template_versions, LaunchTemplateId=tid, ResolveAlias=True)
    assert ec2.create_launch_template_version(LaunchTemplateId=tid, LaunchTemplateData={'ImageId':'resolve:ssm:/app/image'}, ClientToken='saved')['LaunchTemplateVersion']['VersionNumber'] == 2
    error('InternalError', template, ec2, 'resolve:ssm:/app/image', name='new-template')
    publish(tmp_path, {'ec2': services.endpoints['ec2']})
    error('ServiceDisabled', ec2.run_instances, ImageId='resolve:ssm:/app/image', MinCount=1, MaxCount=1)
    services('ssm')
    assert versions(ec2, tid, Versions=['2'], ResolveAlias=True)[0]['LaunchTemplateData']['ImageId'] == AMI


def test_compiled_ssm_remains_authoritative(emulator, services, vm_tools, tmp_path):
    binary = os.environ.get('AWS_MOCK_AMI_SSM_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_AMI_SSM_BINARY')
    _, remote_endpoint, _ = services('ssm')
    _, endpoint, _ = emulator(*ec2_arguments(vm_tools), '--service-endpoints', str(tmp_path/'endpoints.json'), executable=binary)
    ec2 = client(endpoint, 'ec2'); local = client(endpoint, 'ssm')
    # Point remote image validation at EC2; only the source parameter differs.
    publish(tmp_path, dict(services.endpoints, ec2=endpoint))
    parameter(local)
    parameter(client(remote_endpoint, 'ssm'), value=SECOND)
    tid = template(ec2, 'resolve:ssm:/app/image')
    assert versions(ec2, tid, ResolveAlias=True)[0]['LaunchTemplateData']['ImageId'] == AMI


def test_concurrent_parameter_rotation_does_not_deadlock_ec2(independent, services, tmp_path):
    ec2, ssm, _, _, _, _ = independent
    parameter(ssm)
    with delayed_kms(services, tmp_path, services.endpoints['ssm'], action='GetParameter', service='ssm') as (accepted, release), ThreadPoolExecutor() as pool:
        future = pool.submit(template, ec2, 'resolve:ssm:/app/image')
        assert accepted.wait(5)
        # SSM calls back to EC2 DescribeImages while EC2 is awaiting GetParameter.
        assert parameter(ssm, value=SECOND, Overwrite=True)['Version'] == 2
        assert ec2.describe_launch_templates()['LaunchTemplates'] == []
        release.set()
        tid = future.result(timeout=10)
    assert versions(ec2, tid)[0]['LaunchTemplateData']['ImageId'] == 'resolve:ssm:/app/image'
    assert versions(ec2, tid, ResolveAlias=True)[0]['LaunchTemplateData']['ImageId'] == SECOND


def test_interrupted_resolution_does_not_create_a_template(independent, services, tmp_path):
    ec2, ssm, process, _, _, arguments = independent
    parameter(ssm)
    with delayed_kms(services, tmp_path, services.endpoints['ssm'], action='GetParameter', service='ssm') as (accepted, release), ThreadPoolExecutor() as pool:
        future = pool.submit(template, ec2, 'resolve:ssm:/app/image', ClientToken='interrupted')
        assert accepted.wait(5)
        process.kill(); process.wait(timeout=10); release.set()
        with pytest.raises(BotoCoreError): future.result(timeout=10)
    services('ec2', *arguments)
    assert ec2.describe_launch_templates()['LaunchTemplates'] == []
    tid = template(ec2, 'resolve:ssm:/app/image', ClientToken='interrupted')
    assert template(ec2, 'resolve:ssm:/app/image', ClientToken='interrupted') == tid


def test_native_alias_launches_keep_selected_image_on_replay_and_restart(emulator, services, vm_tools, tmp_path):
    import base64
    from test_ec2_ssm_native import start, script, app
    from test_ebs_attachments import network

    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_EC2_BINARY')
    arguments = ('--service-endpoints', str(tmp_path/'endpoints.json'))
    process, endpoint, database = start(emulator, vm_tools, executable=binary, arguments=arguments)
    source, source_endpoint, _ = services('ssm')
    services.endpoints['ec2'] = endpoint; publish(tmp_path, services.endpoints)
    ec2 = client(endpoint, 'ec2'); ssm = client(source_endpoint, 'ssm')
    vpc, subnet, group = network(ec2); parameter(ssm)
    tid = ec2.create_launch_template(LaunchTemplateName='native-discovered-ssm', LaunchTemplateData={
        'ImageId':'resolve:ssm:/app/image', 'InstanceType':'t3.micro', 'SecurityGroupIds':[group],
        'UserData':base64.b64encode(script().encode()).decode(),
        'BlockDeviceMappings':[{'DeviceName':'/dev/vda','Ebs':{'VolumeSize':25,'VolumeType':'gp3'}}]
    }, ClientToken='native-template')['LaunchTemplate']['LaunchTemplateId']
    ec2.create_launch_template_version(LaunchTemplateId=tid, SourceVersion='1', LaunchTemplateData={'ImageId':'resolve:ssm:/app/image:1'})
    request = dict(LaunchTemplate={'LaunchTemplateId':tid,'Version':'1'}, MinCount=1, MaxCount=1, SubnetId=subnet, ClientToken='alias-retry')
    instances = []
    try:
        old = ec2.run_instances(**request)['Instances'][0]; instances.append(old['InstanceId'])
        initial, release = app(ec2, old)
        assert old['ImageId'] == AMI and 'ID=debian' in release
        parameter(ssm, value=PUBLIC_AMI, Overwrite=True)
        source.kill(); source.wait(timeout=10)
        assert ec2.run_instances(**request)['Instances'][0]['InstanceId'] == old['InstanceId']
        error('IdempotentParameterMismatch', ec2.run_instances, **dict(request, InstanceType='t3.small'))
        error('InternalError', ec2.run_instances, **dict(request, ClientToken='new-during-outage'))
        assert len(ec2.describe_instances()['Reservations']) == 1
        process.kill(); process.wait(timeout=15)
        process, _, _ = start(emulator, vm_tools, executable=binary, arguments=arguments)
        assert ec2.run_instances(**request)['Instances'][0]['InstanceId'] == old['InstanceId']
        assert app(ec2, old)[0] == initial
        services('ssm')
        for version, image, os_id in [('1', PUBLIC_AMI, 'ID="amzn"'), ('2', AMI, 'ID=debian')]:
            instance = ec2.run_instances(**dict(request, LaunchTemplate={'LaunchTemplateId':tid,'Version':version}, ClientToken='new-'+version))['Instances'][0]
            instances.append(instance['InstanceId'])
            assert instance['ImageId'] == image and os_id in app(ec2, instance)[1]
        ssm.delete_parameter(Name='/app/image'); ec2.delete_launch_template(LaunchTemplateId=tid)
        assert ec2.run_instances(**request)['Instances'][0]['InstanceId'] == old['InstanceId']
        assert app(ec2, old)[0] == initial
    finally:
        for iid in instances: ec2.terminate_instances(InstanceIds=[iid], Force=True)
        for saved in ec2.describe_launch_templates()['LaunchTemplates']: ec2.delete_launch_template(LaunchTemplateId=saved['LaunchTemplateId'])
        ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)
    assert ec2.describe_volumes()['Volumes'] == []
    assert ec2.describe_network_interfaces()['NetworkInterfaces'] == []
    assert not list(database.with_suffix('.ec2').iterdir())
