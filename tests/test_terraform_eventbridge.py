import json
import os
import shutil
import sqlite3
import time
import subprocess
from pathlib import Path

import pytest
from test_eventbridge import client, event
from test_sns import client as service, messages
from test_discovered_logs import services


@pytest.mark.parametrize('deployment,provider_version', [('combined','6.70.0'),('independent','5.100.0'),('independent','6.74.0')])
def test_terraform_eventbridge_import_updates_delivery_restart_and_destroy(emulator,tmp_path,services,deployment,provider_version):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    independent = deployment == 'independent'
    children = {}
    if independent:
        for kind in ['events','sqs','sns','sts']:
            children[kind] = services(kind)
        process,endpoint,state_file = children['events']
        sqs_endpoint = children['sqs'][1]
    else:
        process,endpoint,state_file=emulator(executable=os.environ.get('AWS_MOCK_EVENTS_FULL_BINARY'))
        sqs_endpoint=endpoint
    api,sqs=client(endpoint),service(sqs_endpoint,'sqs')
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/eventbridge',work)
    if provider_version != '6.70.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.70.0','= '+provider_version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(provider_version+'.lock.hcl'),work/'.terraform.lock.hcl')
    def run(*args):
        result=subprocess.run([terraform,*args,'-input=false','-no-color'],cwd=work,text=True,capture_output=True,timeout=120)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly');variables=['-var=endpoint='+endpoint]
    if independent: variables+=['-var=service_endpoints='+json.dumps(services.endpoints)]
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    outputs={k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    with sqlite3.connect(state_file) as db:
        db.execute('UPDATE eventbridge_schedules SET due=?', (time.time() - 1,))
    assert json.loads(messages(sqs,outputs['queue_url'],wait=5)[0]['Body'])=={'scheduled':True,'environment':'development'}
    event(api,bus='application',detail={'order':42,'amount':7})
    assert json.loads(messages(sqs,outputs['queue_url'],wait=5)[0]['Body'])=={'order':42,'amount':7,'environment':'development'}
    assert json.loads(messages(sqs,outputs['forwarded_queue_url'],wait=5)[0]['Body'])=={'order':42,'amount':7}
    for resource,identity in [('aws_cloudwatch_event_bus.app','application'),('aws_cloudwatch_event_rule.orders','application/orders'),('aws_cloudwatch_event_target.queue','application/orders/orders-queue'),('aws_cloudwatch_event_rule.scheduled','scheduled'),('aws_cloudwatch_event_target.scheduled','scheduled/scheduled-queue'),('aws_cloudwatch_event_target.forward','application/orders/forward')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True,timeout=30)
        result=subprocess.run([terraform,'import','-input=false','-no-color',*variables,resource,identity],cwd=work,text=True,capture_output=True,timeout=120)
        assert result.returncode==0,result.stdout+result.stderr
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=environment=staging','-var=event_source=application.new','-var=schedule=rate(10 minutes)']
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert api.describe_rule(Name='scheduled')['ScheduleExpression']=='rate(10 minutes)'
    event(api,bus='application',detail={'order':43,'amount':8})
    assert messages(sqs,outputs['queue_url'],wait=1)==[]
    event(api,bus='application',Source='application.new',detail={'order':44,'amount':9})
    assert json.loads(messages(sqs,outputs['queue_url'],wait=5)[0]['Body'])=={'order':44,'amount':9,'environment':'staging'}
    assert json.loads(messages(sqs,outputs['forwarded_queue_url'],wait=5)[0]['Body'])=={'order':44,'amount':9}
    assert messages(sqs,outputs['forwarded_queue_url'],wait=1)==[]
    for arn in [outputs['bus_arn'],outputs['rule_arn']]:
        assert {t['Key']:t['Value'] for t in api.list_tags_for_resource(ResourceARN=arn)['Tags']}=={'ManagedBy':'Terraform','Environment':'staging'}
    if independent:
        for kind, (child, _, _) in children.items():
            child.kill(); child.wait(timeout=10)
            services(kind)
    else:
        process.kill();process.wait(timeout=10);emulator(executable=os.environ.get('AWS_MOCK_EVENTS_FULL_BINARY'))
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert messages(sqs,outputs['queue_url'],wait=1)==[]
    run('destroy','-auto-approve',*variables)
    assert [b['Name'] for b in api.list_event_buses()['EventBuses']]==['default']
    with sqlite3.connect(state_file) as db:
        assert db.execute('SELECT count(*) FROM eventbridge_schedules').fetchone()[0]==0
