import datetime as dt
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import time

import pytest

from test_iam_service_linked import client
from test_discovered_logs import services, until
from test_service_discovery import publish
from test_msk_autoscaling import scope, volume, wait
from test_msk_configuration_updates import broker_state, send
from test_msk_tls import active, kafka_roundtrip, settings
from test_msk_discovered_logs import start
from test_applicationautoscaling_discovered_role import usage
from test_iam_service_linked import delete
from test_rds_discovered_network import count


@pytest.mark.parametrize('version', ['6.70.0', '6.74.0'])
@pytest.mark.parametrize('mode',['combined','independent','services'])
def test_published_module_storage_autoscaling_import_update_restart_destroy(emulator, tmp_path, version, mode, services):
    binary = os.environ.get('AWS_MOCK_MSK_SCALING_BINARY')
    independent=mode!='combined'
    arguments=[]
    if independent:
        cp,ce,cd=services('cloudwatch')
        arguments=['--service-endpoints',str(tmp_path/'endpoints.json')]
    if mode=='services':
        ip,ie,_=services('iam');iam=client(ie,'iam')
        ep,ee,_=services('ec2')
        process,endpoint,database=start(services)
        sp,se,sd=services('application-autoscaling')
    else:
        process, endpoint, database = emulator(*arguments,executable=binary)
    if mode=='independent':
        services.endpoints.update({'application-autoscaling':endpoint,'kafka':endpoint,'ec2':endpoint})
        publish(tmp_path,services.endpoints)
    kafka, scaling, cw = [client(endpoint, service) for service in ['kafka', 'application-autoscaling', 'cloudwatch']]
    if independent:cw=client(ce,'cloudwatch')
    if mode=='services':scaling=client(se,'application-autoscaling')
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/msk-module', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.70.0':
        main = work / 'main.tf'
        main.write_text(main.read_text().replace('= 6.70.0', '= ' + version))
        lock = work / '.terraform.lock.hcl'
        random = re.search(r'provider "registry.terraform.io/hashicorp/random" \{.*?\n\}', lock.read_text(), re.S).group()
        lock.write_text((Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl')).read_text() + '\n\n' + random + '\n')
    if mode=='services':(work/'endpoints.auto.tfvars.json').write_text(json.dumps({'service_endpoints':services.endpoints}))
    variables = ['-var=endpoint=' + endpoint, '-var=enable_storage_autoscaling=true']

    def run(*args, configured=True):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:],
                                 *(variables if configured else [])], cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    run('init', '-lockfile=readonly', configured=False)
    run('apply', '-auto-approve')
    outputs = {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    arn = outputs['cluster_arn']
    config = settings(outputs['bootstrap_brokers_tls'], database.with_suffix('.msk') / 'ca.crt')
    kafka_roundtrip(config, 'terraform-autoscale', b'before storage growth')
    before = broker_state(database)
    assert volume(kafka, arn) == 10
    target = scaling.describe_scalable_targets(ServiceNamespace='kafka')['ScalableTargets'][0]
    assert target['ResourceId'] == arn and target['MaxCapacity'] == 30
    if mode=='services':
        role='AWSServiceRoleForApplicationAutoScaling_KafkaCluster'
        identity=iam.get_role(RoleName=role)['Role']['RoleId'];usage(iam,[target['ScalableTargetARN']],role)
    assert scaling.list_tags_for_resource(ResourceARN=target['ScalableTargetARN'])['Tags'] == {'Environment': 'development', 'ManagedBy': 'Terraform'}
    cw.put_metric_data(Namespace='AWS/Kafka', MetricData=[{'MetricName': 'KafkaDataLogsDiskUsed',
        'Dimensions': [{'Name': 'Cluster Name', 'Value': 'kafka-module'}], 'Value': 10000, 'Unit': 'Percent',
        'Timestamp': dt.datetime.fromtimestamp(int(time.time() // 60) * 60 - 60, dt.timezone.utc)}])
    wait(lambda: volume(kafka, arn) == 20)
    assert broker_state(database) == before
    assert 'No changes' in run('plan', '-detailed-exitcode')
    send(config, 'terraform-autoscale', b'after storage growth')
    import_id = f'kafka/{arn}/kafka:broker-storage:VolumeSize'
    for kind, identifier in [('target', import_id), ('policy', import_id + '/kafka-module-broker-storage-scaling')]:
        address = f'module.cluster.aws_appautoscaling_{kind}.this[0]'
        subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
        result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, address, identifier],
                                cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=environment=staging', '-var=scaling_max_capacity=40', '-var=scaling_target_value=60']
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert scaling.list_tags_for_resource(ResourceARN=target['ScalableTargetARN'])['Tags']['Environment'] == 'staging'
    assert cw.describe_alarms()['MetricAlarms'][0]['Threshold'] == 60
    process.kill(); process.wait(timeout=15)
    if independent:
        cp.kill();cp.wait(timeout=15);services('cloudwatch')
    if mode=='services':
        sp.kill();sp.wait(timeout=15);services('application-autoscaling')
        ep.kill();ep.wait(timeout=15);services('ec2')
        ip.kill();ip.wait(timeout=15);services('iam')
        start(services)
    else:emulator(executable=binary)
    active(kafka, arn)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert volume(kafka, arn) == 20
    if mode=='services':
        assert iam.get_role(RoleName=role)['Role']['RoleId']==identity;usage(iam,[target['ScalableTargetARN']],role)
    send(config, 'terraform-autoscale', b'after restart')
    run('destroy', '-auto-approve')
    assert kafka.list_clusters()['ClusterInfoList'] == []
    assert scaling.describe_scalable_targets(ServiceNamespace='kafka')['ScalableTargets'] == []
    assert scaling.describe_scaling_policies(ServiceNamespace='kafka')['ScalingPolicies'] == []
    until(lambda:not cw.describe_alarms()['MetricAlarms'])

    if mode=='services':
        until(lambda:count(sd,'application_scaling_roles')==0)
        assert delete(iam,role)[1]['Status']=='SUCCEEDED'
