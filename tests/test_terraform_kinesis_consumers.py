import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_kinesis_consumers import start,subscription,data
from test_sns import client


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_terraform_consumers_import_replacement_drift_restart_and_destroy(emulator,tmp_path,version):
    process,endpoint,_=start(emulator);api=client(endpoint,'kinesis');work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/kinesis',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    (work/'consumer.tf').write_text('''variable "consumer_name" { default = "application" }
resource "aws_kinesis_stream_consumer" "application" {
  name = var.consumer_name
  stream_arn = aws_kinesis_stream.events.arn
'''+('  tags = { Environment = var.environment }\n' if version.startswith('6.') else '')+'''}
output "consumer" { value = aws_kinesis_stream_consumer.application.arn }
''')
    terraform=str(Path('.tools/terraform').resolve());variables=['-var=endpoint='+endpoint]
    def run(*args):
        r=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,capture_output=True,text=True,timeout=180)
        assert r.returncode==0,r.stdout+r.stderr
        return r.stdout
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def traffic(consumer,payload):
        written=api.put_record(StreamName='terraform-events',PartitionKey='key',Data=payload)
        stream,reader=subscription(api,{'ConsumerARN':consumer},written['ShardId'],'AT_SEQUENCE_NUMBER',SequenceNumber=written['SequenceNumber'])
        assert data(reader)['Records'][0]['Data']==payload
        stream.close()
    run('init','-lockfile=readonly');run('apply','-auto-approve');initial=outputs()['consumer'];traffic(initial,b'initial')
    assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.check_call([terraform,'state','rm','aws_kinesis_stream_consumer.application'],cwd=work,stdout=subprocess.DEVNULL)
    run('import','aws_kinesis_stream_consumer.application',initial)
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=environment=staging'];run('apply','-auto-approve')
    if version.startswith('6.'):
        assert {t['Key']:t['Value'] for t in api.list_tags_for_resource(ResourceARN=initial)['Tags']}=={'Environment':'staging','ManagedBy':'Terraform'}
    variables+=['-var=consumer_name=renamed'];run('apply','-auto-approve');renamed=outputs()['consumer'];assert renamed!=initial
    api.deregister_stream_consumer(ConsumerARN=renamed);run('apply','-auto-approve');repaired=outputs()['consumer'];assert repaired!=renamed
    process.kill();process.wait(timeout=10);start(emulator)
    assert 'No changes' in run('plan','-detailed-exitcode');traffic(repaired,b'after restart')
    assert api.describe_stream_summary(StreamName='terraform-events')['StreamDescriptionSummary']['ConsumerCount']==1
    run('destroy','-auto-approve');assert api.list_streams()['StreamNames']==[]
