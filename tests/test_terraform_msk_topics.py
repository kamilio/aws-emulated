import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from confluent_kafka.admin import AdminClient, AlterConfigOpType, ConfigEntry, ConfigResource, ResourceType
from test_rds import client
from test_msk_tls import active, settings
from test_msk_topics import traffic, native_configs, decoded
from test_msk_configuration_updates import broker_state


@pytest.mark.parametrize('version',['6.70.0','6.74.0'])
def test_terraform_topic_native_lifecycle_import_drift_growth_and_restart(emulator,tmp_path,version):
    binary=os.environ.get('AWS_MOCK_MSK_BINARY')
    process,endpoint,database=emulator(executable=binary);api=client(endpoint,'kafka')
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/msk-tls',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version!='6.70.0':
        main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    (work/'topic.tf').write_text('''variable "partitions" { default = 2 }
variable "retention_ms" { default = 120000 }
resource "aws_msk_topic" "events" {
  name = "terraform-events"
  cluster_arn = aws_msk_cluster.app.arn
  partition_count = var.partitions
  replication_factor = 2
  configs = jsonencode({ "retention.ms" = tostring(var.retention_ms), "cleanup.policy" = "delete" })
}
output "topic_arn" { value = aws_msk_topic.events.arn }
''')
    variables=['-var=endpoint='+endpoint,'-var=partitions=2','-var=retention_ms=120000']
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    output=json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work));arn=output['cluster_arn']['value']
    assert output['topic_arn']['value']==arn.replace(':cluster/',':topic/')+'/terraform-events'
    endpoints,_=active(api,arn);config=settings(endpoints['BootstrapBrokerStringTls'],database.with_suffix('.msk')/'ca.crt')
    admin=AdminClient(config);original=broker_state(database)
    traffic(config,'terraform-events')
    assert native_configs(admin,'terraform-events')['retention.ms']=='120000'
    assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.check_call([terraform,'state','rm','aws_msk_topic.events'],cwd=work,stdout=subprocess.DEVNULL)
    run('import','aws_msk_topic.events',arn+',terraform-events')
    # Import reads the complete native configuration. Apply selects the configured subset.
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    variables[1]='-var=partitions=4';variables[2]='-var=retention_ms=240000';run('apply','-auto-approve')
    traffic(config,'terraform-events',partition=3,value=b'after Terraform growth')
    assert api.describe_topic(ClusterArn=arn,TopicName='terraform-events')['PartitionCount']==4
    assert native_configs(admin,'terraform-events')['retention.ms']=='240000'
    assert broker_state(database)==original
    resource=ConfigResource(ResourceType.TOPIC,'terraform-events',incremental_configs=[ConfigEntry('retention.ms','60000',incremental_operation=AlterConfigOpType.SET)])
    admin.incremental_alter_configs([resource])[resource].result(timeout=15)
    assert decoded(api.describe_topic(ClusterArn=arn,TopicName='terraform-events'))['retention.ms']=='60000'
    run('apply','-auto-approve');assert native_configs(admin,'terraform-events')['retention.ms']=='240000'
    process.kill();process.wait(timeout=15);emulator(executable=binary);active(api,arn)
    assert 'No changes' in run('plan','-detailed-exitcode')
    traffic(config,'terraform-events',value=b'after Terraform restart',offset=1)
    run('destroy','-auto-approve');assert not api.list_clusters()['ClusterInfoList']
