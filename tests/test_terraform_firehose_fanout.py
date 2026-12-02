import json
from pathlib import Path
import shutil
import subprocess

import pytest
from test_firehose_fanout import start
from test_sns import client
from test_sns_http import wait
from test_eventbridge import event
from test_discovered_logs import services
import gzip


def records(s3,prefix):
    data=b''.join(gzip.decompress(s3.get_object(Bucket='terraform-firehose-events',Key=o['Key'])['Body'].read()) for o in s3.list_objects_v2(Bucket='terraform-firehose-events',Prefix=prefix).get('Contents',[])).decode()
    values=[];decoder=json.JSONDecoder()
    while data.strip():
        value,end=decoder.raw_decode(data.lstrip());values.append(value);data=data.lstrip()[end:]
    return values


@pytest.mark.parametrize('deployment',['combined','independent'])
@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_terraform_sns_eventbridge_firehose_import_updates_restart_and_destroy(emulator,tmp_path,version,deployment,services):
    independent=deployment=='independent'
    children={}
    if independent:
        for kind in ['s3','firehose','iam','sts','sns','events']:children[kind]=services(kind)
        endpoint=services.endpoints['firehose']
        s3_endpoint,sns_endpoint,events_endpoint=[services.endpoints[k] for k in ['s3','sns','events']]
    else:
        process,endpoint,database=start(emulator)
        s3_endpoint=sns_endpoint=events_endpoint=endpoint
    s3,sns,events=client(s3_endpoint,'s3'),client(sns_endpoint,'sns'),client(events_endpoint,'events')
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/firehose',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    main=work/'main.tf';text=main.read_text().replace('= 6.70.0','= '+version)
    main.write_text(text)
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    (work/'fanout.tf').write_text('''variable "raw" { default = false }
resource "aws_iam_role" "fanout" {
  name = "terraform-firehose-fanout"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = ["sns.amazonaws.com", "events.amazonaws.com"] } }] })
}
resource "aws_iam_role_policy" "fanout" {
  role = aws_iam_role.fanout.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = ["firehose:DescribeDeliveryStream", "firehose:PutRecord", "firehose:PutRecordBatch"], Resource = aws_kinesis_firehose_delivery_stream.events.arn }] })
}
resource "aws_sns_topic" "fanout" { name = "terraform-firehose-fanout" }
resource "aws_sns_topic_subscription" "archive" {
  topic_arn = aws_sns_topic.fanout.arn
  protocol = "firehose"
  endpoint = aws_kinesis_firehose_delivery_stream.events.arn
  subscription_role_arn = aws_iam_role.fanout.arn
  raw_message_delivery = var.raw
  filter_policy = jsonencode({ environment = [var.environment] })
}
resource "aws_cloudwatch_event_rule" "archive" {
  name = "terraform-firehose-archive"
  event_pattern = jsonencode({ source = ["application"], detail = { environment = [var.environment] } })
}
resource "aws_cloudwatch_event_target" "archive" {
  rule = aws_cloudwatch_event_rule.archive.name
  target_id = "archive"
  arn = aws_kinesis_firehose_delivery_stream.events.arn
  role_arn = aws_iam_role.fanout.arn
  input_transformer {
    input_paths = { environment = "$.detail.environment", order = "$.detail.order" }
    input_template = "{\\"origin\\":\\"events\\",\\"environment\\":<environment>,\\"order\\":<order>}"
  }
}
output "topic" { value = aws_sns_topic.fanout.arn }
output "subscription" { value = aws_sns_topic_subscription.archive.arn }
''')
    variables=['-var=endpoint='+endpoint,'-var=environment=development','-var=raw=false']
    if independent:variables.append('-var=service_endpoints='+json.dumps(services.endpoints))
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    outputs={k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def publish(environment):
        body=json.dumps({'origin':'sns','environment':environment})
        sns.publish(TopicArn=outputs['topic'],Message=body,MessageAttributes={'environment':{'DataType':'String','StringValue':environment}})
        event(events,detail={'order':42,'environment':environment})
    publish('development');wait(lambda:len(records(s3,'development/'))==2)
    values=records(s3,'development/');wrapped,=[v for v in values if v.get('Type')=='Notification']
    assert json.loads(wrapped['Message'])=={'origin':'sns','environment':'development'}
    assert {'origin':'events','environment':'development','order':42} in values
    assert 'No changes' in run('plan','-detailed-exitcode')
    for resource,identity in [('aws_kinesis_firehose_delivery_stream.events',outputs['arn']),('aws_s3_bucket.events',outputs['bucket']),('aws_sns_topic_subscription.archive',outputs['subscription']),('aws_cloudwatch_event_target.archive','terraform-firehose-archive/archive')]:
        subprocess.check_call([terraform,'state','rm',resource],cwd=work,stdout=subprocess.DEVNULL)
        run('import',resource,identity)
    # Import cannot recover provider-only cleanup and confirmation settings.
    run('plan','-out=import.tfplan')
    plan=json.loads(subprocess.check_output([terraform,'show','-json','import.tfplan'],cwd=work))
    for change in plan.get('resource_changes',[]):
        if change['change']['actions']==['no-op']:continue
        allowed={'aws_s3_bucket.events':{'force_destroy'},'aws_sns_topic_subscription.archive':{'confirmation_timeout_in_minutes','endpoint_auto_confirms'}}
        assert change['address'] in allowed and change['change']['actions']==['update'],change
        before,after=change['change']['before'],change['change']['after']
        assert {key for key in set(before)|set(after) if before.get(key)!=after.get(key)}==allowed[change['address']],change
    run('apply','-auto-approve');(work/'import.tfplan').unlink()
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables[1]='-var=environment=staging';variables[2]='-var=raw=true';run('apply','-auto-approve')
    if independent:
        for child,_,_ in children.values():child.kill();child.wait(timeout=10)
        for kind in children:services(kind)
    else:
        process.kill();process.wait(timeout=15);start(emulator)
    assert 'No changes' in run('plan','-detailed-exitcode')
    publish('development');publish('staging');wait(lambda:len(records(s3,'staging/'))==2)
    assert sorted(records(s3,'staging/'),key=lambda v:v['origin'])==[{'origin':'events','environment':'staging','order':42},{'origin':'sns','environment':'staging'}]
    assert len(records(s3,'development/'))==2
    run('destroy','-auto-approve')
    assert not sns.list_topics()['Topics'] and not events.list_rules()['Rules'] and not s3.list_buckets()['Buckets']
