"""Terraform discovers live EC2/MSK resources in combined and independent stacks."""
import json
from pathlib import Path
import shutil
import subprocess
import uuid

import pytest
from confluent_kafka import Consumer, TopicPartition

from test_discovered_logs import services
from test_tagging_compute import compute
from test_resourcegroupstaggingapi import mappings
from test_msk_tls import active, kafka_roundtrip, settings


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_compute_tag_discovery_lifecycle(compute,tmp_path,version):
    endpoints = {name:value[1] for name,value in compute['processes'].items()}
    work = tmp_path/'terraform'; shutil.copytree('tests/terraform/tagging-compute',work)
    path = work/'main.tf'; path.write_text(path.read_text().replace('= 6.74.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    variables = ['-var=service_endpoints='+json.dumps(endpoints)]
    def run(*args):
        result = subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode == 0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs(): return json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work))
    run('init','-lockfile=readonly'); run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    out = outputs(); assert out['discovered']['value'] == out['expected']['value'] and len(out['discovered']['value']) == 5
    arn = out['cluster_arn']['value']; kafka = compute['client']('kafka'); ec2 = compute['client']('ec2')
    brokers,_ = active(kafka,arn)
    config = settings(brokers['BootstrapBrokerStringTls'],compute['processes']['kafka'][2].with_suffix('.msk')/'ca.crt')
    kafka_roundtrip(config,'terraform-tagged',b'preserve Kafka data through tag changes')
    for address,identifier in [('aws_vpc.app',out['vpc_id']['value']),('aws_msk_cluster.app',arn)]:
        subprocess.run([terraform,'state','rm',address],cwd=work,check=True,capture_output=True,timeout=30)
        run('import',*variables,address,identifier)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables += ['-var=environment=stage']; run('apply','-auto-approve',*variables)
    assert outputs()['discovered']['value'] == out['expected']['value']
    tagging = compute['client']('resourcegroupstaggingapi')
    assert tagging.tag_resources(ResourceARNList=out['expected']['value'],Tags={'Environment':'drifted'})['FailedResourcesMap'] == {}
    run('apply','-auto-approve',*variables)
    assert outputs()['discovered']['value'] == out['expected']['value']
    names = ['ec2','kafka','resourcegroupstaggingapi'] if compute['independent'] else ['kafka']
    for name in names: compute['restart'](name)
    active(kafka,arn)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    consumer = Consumer(dict(config,**{'group.id':uuid.uuid4().hex,'enable.auto.commit':False}))
    try:
        consumer.assign([TopicPartition('terraform-tagged',0,0)])
        message = consumer.poll(15)
        assert message is not None and not message.error() and message.value() == b'preserve Kafka data through tag changes'
    finally: consumer.close()
    run('destroy','-auto-approve',*variables)
    assert mappings(tagging,TagFilters=[{'Key':'Project','Values':['tagged-compute']}]) == {}
    assert kafka.list_clusters()['ClusterInfoList'] == []
    assert out['vpc_id']['value'] not in {v['VpcId'] for v in ec2.describe_vpcs()['Vpcs']}
