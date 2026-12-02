import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from test_rds import client
from test_msk_tls import active, kafka_roundtrip, settings
from test_msk_configuration_updates import broker_state, send
from test_msk_metrics import checkpoint, metrics, sample, wait
from test_msk_lag import commit, value
from test_discovered_logs import services


@pytest.mark.parametrize('independent',[False,True],ids=['combined','independent'])
@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_terraform_enhanced_monitoring_and_native_alarm(emulator,tmp_path,version,independent,services):
    binary=os.environ.get('AWS_MOCK_MSK_BINARY')
    arguments=()
    if independent:
        ep,ee,_=services('ec2');cp,ce,_=services('cloudwatch');sp,se,_=services('sts')
        binary=os.environ.get('AWS_MOCK_KAFKA_BINARY')
        if not binary:pytest.skip('Set AWS_MOCK_KAFKA_BINARY')
        arguments=('--service-endpoints',str(tmp_path/'endpoints.json'))
    process,endpoint,database=emulator(*arguments,executable=binary)
    if not independent:ce=endpoint
    api=client(endpoint,'kafka');cw=client(ce,'cloudwatch')
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/msk-tls',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version).replace('  endpoints {','  endpoints {\n    cloudwatch = lookup(var.service_endpoints, "cloudwatch", var.endpoint)'))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    (work/'monitoring.tf').write_text('''resource "aws_cloudwatch_metric_alarm" "partitions" {
  alarm_name = "native-kafka-partitions"
  namespace = "AWS/Kafka"
  metric_name = "GlobalPartitionCount"
  dimensions = { "Cluster Name" = aws_msk_cluster.app.cluster_name }
  comparison_operator = "GreaterThanThreshold"
  threshold = 0
  statistic = "Maximum"
  period = 60
  evaluation_periods = 1
  treat_missing_data = "notBreaching"
}
resource "aws_cloudwatch_metric_alarm" "lag" {
  alarm_name = "native-kafka-lag"
  namespace = "AWS/Kafka"
  metric_name = "SumOffsetLag"
  dimensions = { "Cluster Name" = aws_msk_cluster.app.cluster_name, "Consumer Group" = "terraform-reader", "Topic" = "terraform-measured" }
  comparison_operator = "GreaterThanThreshold"
  threshold = 0
  statistic = "Maximum"
  period = 60
  evaluation_periods = 1
  treat_missing_data = "notBreaching"
}
resource "aws_cloudwatch_metric_alarm" "partition_lag" {
  alarm_name = "native-kafka-partition-lag"
  namespace = "AWS/Kafka"
  metric_name = "OffsetLag"
  dimensions = { "Consumer Group" = "terraform-reader", "Topic" = "terraform-measured", "Partition" = "0" }
  comparison_operator = "GreaterThanThreshold"
  threshold = 0
  statistic = "Maximum"
  period = 60
  evaluation_periods = 1
  treat_missing_data = "notBreaching"
}
''')
    variables=['-var=endpoint='+endpoint,'-var=enhanced_monitoring=PER_BROKER']
    if independent:variables+=['-var=service_endpoints='+json.dumps({'ec2':ee,'cloudwatch':ce,'sts':se})]
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    output=json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work));arn=output['cluster_arn']['value']
    endpoints,info=active(api,arn);assert info['EnhancedMonitoring']=='PER_BROKER'
    config=settings(endpoints['BootstrapBrokerStringTls'],database.with_suffix('.msk')/'ca.crt')
    kafka_roundtrip(config,'terraform-measured',b'Terraform broker metrics')
    commit(config,'terraform-reader','terraform-measured',[0,0])
    wait(lambda:checkpoint(database));sample(database)
    assert metrics(cw,'VolumeWriteBytes',{'Cluster Name':'kafka-tls','Broker ID':'0'})
    wait(lambda:cw.describe_alarms(AlarmNames=['native-kafka-partitions'])['MetricAlarms'][0]['StateValue']=='ALARM')
    wait(lambda:cw.describe_alarms(AlarmNames=['native-kafka-lag'])['MetricAlarms'][0]['StateValue']=='ALARM')
    original=broker_state(database)
    subprocess.check_call([terraform,'state','rm','aws_msk_cluster.app'],cwd=work,stdout=subprocess.DEVNULL)
    run('import','aws_msk_cluster.app',arn)
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables[1]='-var=enhanced_monitoring=PER_TOPIC_PER_BROKER';run('apply','-auto-approve')
    send(config,'terraform-measured',b'after monitoring change');sample(database)
    assert max((p['Maximum'] for broker in range(2) for p in metrics(cw,'MessagesInPerSec',{'Cluster Name':'kafka-tls','Broker ID':str(broker),'Topic':'terraform-measured'})),default=0)>0
    assert broker_state(database)==original
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables[1]='-var=enhanced_monitoring=PER_TOPIC_PER_PARTITION';run('apply','-auto-approve');sample(database)
    assert value(cw,'OffsetLag',group='terraform-reader',topic='terraform-measured',partition=0)>0
    wait(lambda:cw.describe_alarms(AlarmNames=['native-kafka-partition-lag'])['MetricAlarms'][0]['StateValue']=='ALARM')
    assert broker_state(database)==original
    assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=15);emulator(executable=binary);active(api,arn)
    if independent:
        ep.kill();ep.wait(timeout=15);services('ec2')
        cp.kill();cp.wait(timeout=15);services('cloudwatch')
        sp.kill();sp.wait(timeout=15);services('sts')
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables[1]='-var=enhanced_monitoring=DEFAULT';run('apply','-auto-approve')
    assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['EnhancedMonitoring']=='DEFAULT'
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert api.list_clusters()['ClusterInfoList']==[]
    assert cw.describe_alarms()['MetricAlarms']==[]
