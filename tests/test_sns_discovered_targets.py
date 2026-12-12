"""SNS Lambda and Firehose fanout across separate service databases."""
import json
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services, events, until
from test_sns import client, queue, messages
from test_sns_signatures import verify
from test_lambda_runtime import deployment
from test_service_discovery import publish
from test_firehose import create, update
from test_firehose_fanout import buffered, output

SOURCE = '''import json, os
def handler(event, context):
 print('SNS_EVENT '+json.dumps({'event':event,'version':context.function_version,'arn':context.invoked_function_arn,'environment':os.environ.get('APP_ENVIRONMENT')}), flush=True)
 if event['Records'][0]['Sns']['Message'] == 'fail': raise ValueError('application failure')
 return 'accepted'
'''


def captured(logs, name='subscriber'):
    return [json.loads(row['message'].split('SNS_EVENT ', 1)[1])
        for row in events(logs, '/aws/lambda/'+name) if 'SNS_EVENT ' in row['message']]


def pending(database):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT id,attempts,last_error,chain_depth FROM sns_deliveries ORDER BY id').fetchall()


def function(api, account='000000000000', partition='aws'):
    api.create_function(FunctionName='subscriber', Runtime='python3.12', Handler='app.handler',
        Role=f'arn:{partition}:iam::{account}:role/function', Timeout=3, MemorySize=256,
        Code={'ZipFile': deployment(SOURCE)}, Publish=True)
    return api.create_alias(FunctionName='subscriber', Name='live', FunctionVersion='1')['AliasArn']


@pytest.mark.parametrize('account,region,partition', [('000000000000','us-east-1','aws'), ('111122223333','cn-north-1','aws-cn')])
def test_native_lambda_alias_envelope_signature_attributes_filters_and_scope(services, account, region, partition):
    _, endpoint, _ = services('logs'); logs = client(endpoint, 'logs', account=account, region=region)
    target, endpoint, _ = services('lambda', '--docker', '/does-not-exist'); api = client(endpoint, 'lambda', account=account, region=region)
    source, endpoint, database = services('sns'); sns = client(endpoint, 'sns', account=account, region=region)
    arn = function(api, account, partition)
    topic = sns.create_topic(Name='native-events', Attributes={'SignatureVersion':'2'})['TopicArn']
    sub = sns.subscribe(TopicArn=topic, Protocol='lambda', Endpoint=arn, Attributes={'FilterPolicy':'{"amount":[{"numeric":[">",10]}],"colors":["blue"]}'})['SubscriptionArn']
    attrs = {'amount':{'DataType':'Number','StringValue':'42'}, 'colors':{'DataType':'String.Array','StringValue':'["blue","red"]'}, 'bytes':{'DataType':'Binary','BinaryValue':b'\x00\xff'}}
    published = sns.publish(TopicArn=topic, MessageStructure='json', Message=json.dumps({'default':'fallback','lambda':'café\nselected'}), Subject='subject', MessageAttributes=attrs)
    result, = until(lambda: captured(logs))
    record, = result['event']['Records']; envelope = record['Sns']
    assert result['version'] == '1' and result['arn'] == arn
    assert record['EventSource'] == 'aws:sns' and record['EventVersion'] == '1.0' and record['EventSubscriptionArn'] == sub
    assert envelope['MessageId'] == published['MessageId'] and envelope['Message'] == 'café\nselected' and envelope['TopicArn'] == topic
    assert envelope['Subject'] == 'subject' and envelope['SignatureVersion'] == '2'
    assert envelope['MessageAttributes'] == {'amount':{'Type':'String','Value':'42'},'colors':{'Type':'String','Value':'["blue","red"]'},'bytes':{'Type':'Binary','Value':'AP8='}}
    certificate = verify(envelope)
    sns.publish(TopicArn=topic, Message='filtered', MessageAttributes={'amount':{'DataType':'Number','StringValue':'1'}})
    until(lambda: not pending(database))
    assert len(captured(logs)) == 1
    source.kill(); source.wait(timeout=10); target.kill(); target.wait(timeout=10)
    services('sns'); services('lambda', '--docker', '/does-not-exist')
    assert verify(envelope) == certificate
    api.update_function_configuration(FunctionName='subscriber', Environment={'Variables':{'revision':'two'}})
    assert api.publish_version(FunctionName='subscriber')['Version'] == '2'
    api.update_alias(FunctionName='subscriber', Name='live', FunctionVersion='2')
    sns.set_subscription_attributes(SubscriptionArn=sub, AttributeName='FilterPolicy', AttributeValue='{}')
    sns.publish(TopicArn=topic, Message='second')
    rows = until(lambda: captured(logs) if len(captured(logs)) == 2 else None)
    second = rows[1]
    assert second['version'] == '2' and second['event']['Records'][0]['Sns']['Subject'] is None
    assert second['event']['Records'][0]['Sns']['MessageAttributes'] == {}
    verify(second['event']['Records'][0]['Sns'])
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('lambda_functions','lambda_events','logs_groups')").fetchall()


@pytest.fixture
def independent_lambda(services):
    _, endpoint, _ = services('logs'); logs = client(endpoint, 'logs')
    target, endpoint, target_db = services('lambda', '--docker', '/does-not-exist'); api = client(endpoint, 'lambda')
    source, endpoint, database = services('sns'); sns = client(endpoint, 'sns')
    arn = function(api)
    topic = sns.create_topic(Name='events')['TopicArn']
    sub = sns.subscribe(TopicArn=topic, Protocol='lambda', Endpoint=arn)['SubscriptionArn']
    return source, sns, database, target, api, target_db, logs, topic, sub


def test_missing_discovery_failed_admission_and_outage_survive_source_restart(independent_lambda, services, tmp_path):
    source, sns, database, target, api, target_db, logs, topic, sub = independent_lambda
    publish(tmp_path, {'sns':sns.meta.endpoint_url})
    eid = sns.publish(TopicArn=topic, Message='retained')['MessageId']
    rows = until(lambda: pending(database) if pending(database) and pending(database)[0][2] else None)
    assert rows[0][1] == 0 and 'ServiceDisabled' in rows[0][2]
    with sqlite3.connect(target_db) as db:
        db.execute("CREATE TRIGGER fail_admission BEFORE INSERT ON lambda_events BEGIN SELECT RAISE(FAIL,'admission unavailable'); END")
    publish(tmp_path, services.endpoints)
    until(lambda: pending(database)[0][1] > 0)
    target.kill(); target.wait(timeout=10)
    sns.set_subscription_attributes(SubscriptionArn=sub, AttributeName='FilterPolicy', AttributeValue='{"new":["filter"]}')
    source.kill(); source.wait(timeout=10)
    with sqlite3.connect(target_db) as db: db.execute('DROP TRIGGER fail_admission')
    services('sns'); services('lambda', '--docker', '/does-not-exist')
    result, = until(lambda: captured(logs))
    assert result['event']['Records'][0]['Sns']['MessageId'] == eid
    assert result['event']['Records'][0]['Sns']['Message'] == 'retained'
    until(lambda: not pending(database))


def test_lost_remote_acknowledgement_replays_stable_envelope(independent_lambda, services):
    source, sns, database, _, _, _, logs, topic, _ = independent_lambda
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON sns_deliveries BEGIN SELECT RAISE(FAIL,'source acknowledgement unavailable'); END")
    eid = sns.publish(TopicArn=topic, Message='at least once')['MessageId']
    first = until(lambda: captured(logs))[0]['event']
    source.kill(); source.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_ack')
    services('sns')
    rows = until(lambda: captured(logs) if len(captured(logs)) >= 2 else None)
    assert first['Records'][0]['Sns']['MessageId'] == eid
    assert all(row['event'] == first for row in rows)
    until(lambda: not pending(database))


def test_lambda_recursion_depth_and_function_failures_do_not_redrive(independent_lambda, services):
    _, sns, database, _, api, _, logs, topic, sub = independent_lambda
    _, endpoint, _ = services('sqs'); sqs = client(endpoint,'sqs'); url, arn = queue(sqs,'failed-admissions')
    sns.set_subscription_attributes(SubscriptionArn=sub, AttributeName='RedrivePolicy', AttributeValue=json.dumps({'deadLetterTargetArn':arn}))
    api.put_function_event_invoke_config(FunctionName='subscriber', Qualifier='live', MaximumRetryAttempts=0)
    sns.publish(TopicArn=topic, Message='fail')
    until(lambda: any('application failure' in e['message'] for e in events(logs,'/aws/lambda/subscriber')))
    until(lambda: not pending(database))
    assert not messages(sqs,url,wait=1)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER recursive AFTER INSERT ON sns_deliveries BEGIN UPDATE sns_deliveries SET chain_depth=16 WHERE id=NEW.id; END")
    sns.publish(TopicArn=topic,Message='recursion limited')
    until(lambda: not pending(database))
    time.sleep(.3)
    assert len(captured(logs)) == 1
    api.put_function_recursion_config(FunctionName='subscriber', RecursiveLoop='Allow')
    sns.publish(TopicArn=topic,Message='recursion explicitly allowed')
    rows = until(lambda: captured(logs) if len(captured(logs)) == 2 else None)
    assert rows[1]['event']['Records'][0]['Sns']['Message'] == 'recursion explicitly allowed'


@pytest.mark.parametrize('kind',['lambda','firehose'])
def test_remote_target_errors_reach_independent_sqs_dead_letters(services, kind):
    _, endpoint, _ = services(kind, *(['--docker','/does-not-exist'] if kind=='lambda' else []))
    _, endpoint, _ = services('sqs'); sqs = client(endpoint,'sqs'); url, arn = queue(sqs,'failed-admissions')
    _, endpoint, database = services('sns'); sns = client(endpoint,'sns')
    topic = sns.create_topic(Name='errors')['TopicArn']
    target = f'arn:aws:{kind}:us-east-1:000000000000:' + ('function:missing' if kind=='lambda' else 'deliverystream/missing')
    attributes = {'RedrivePolicy':json.dumps({'deadLetterTargetArn':arn})}
    if kind=='firehose': attributes['SubscriptionRoleArn']='arn:aws:iam::000000000000:role/events'
    sns.subscribe(TopicArn=topic, Protocol=kind, Endpoint=target, Attributes=attributes)
    eid = sns.publish(TopicArn=topic, Message='retained dead letter')['MessageId']
    until(lambda: pending(database) and pending(database)[0][1] > 0)
    with sqlite3.connect(database) as db: db.execute('UPDATE sns_deliveries SET attempts=4,available=0')
    row, = messages(sqs,url,wait=5)
    envelope=json.loads(row['Body'])
    assert envelope['MessageId']==eid and envelope['Message']=='retained dead letter'
    verify(envelope)
    until(lambda: not pending(database))


def test_network_wait_releases_sns_database_and_unsubscribe_cancels_future_delivery(independent_lambda, services, tmp_path):
    from test_secretsmanager_discovered_writes import delayed_kms
    _, sns, database, _, api, _, logs, topic, sub = independent_lambda
    with delayed_kms(services,tmp_path,api.meta.endpoint_url,action='EnqueueServiceEvent',service='lambda') as (accepted,release):
        eid=sns.publish(TopicArn=topic,Message='already admitted')['MessageId']
        assert accepted.wait(5)
        began=time.monotonic()
        sns.unsubscribe(SubscriptionArn=sub)
        sns.publish(TopicArn=topic,Message='no subscribers')
        assert time.monotonic()-began<2
        release.set()
    result,=until(lambda:captured(logs))
    assert result['event']['Records'][0]['Sns']['MessageId']==eid
    until(lambda:not pending(database))


def test_firehose_raw_and_signed_envelopes_survive_module_removal_and_deliver_s3(services, emulator, tmp_path):
    full=os.environ.get('AWS_MOCK_SNS_FULL_BINARY')
    source,endpoint,database=services('sns');sns=client(endpoint,'sns')
    process,endpoint,target_db=emulator(executable=full)
    s3,firehose=client(endpoint,'s3'),client(endpoint,'firehose')
    s3.create_bucket(Bucket='fanout-delivery')
    streams={name:create(firehose,'fanout-delivery',name=name,Prefix=name+'/',CompressionFormat='GZIP',BufferingHints={'IntervalInSeconds':900,'SizeInMBs':1})['DeliveryStreamARN'] for name in ['raw','wrapped']}
    process.kill();process.wait(timeout=10)
    binary=os.environ.get('AWS_MOCK_FIREHOSE_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_FIREHOSE_BINARY to a standalone executable')
    process,_,_=emulator(executable=binary)
    services.endpoints['firehose']=endpoint;publish(tmp_path,services.endpoints)
    topic=sns.create_topic(Name='archive',Attributes={'SignatureVersion':'2'})['TopicArn']
    subscriptions={}
    for name,arn in streams.items():
        subscriptions[name]=sns.subscribe(TopicArn=topic,Protocol='firehose',Endpoint=arn,Attributes={'SubscriptionRoleArn':'arn:aws:iam::000000000000:role/firehose', 'RawMessageDelivery':str(name=='raw').lower(), 'FilterPolicyScope':'MessageBody','FilterPolicy':'{"accepted":[true]}'})['SubscriptionArn']
    body='{"accepted":true,"text":"café"}'
    eid=sns.publish(TopicArn=topic,Message=body,MessageAttributes={'kind':{'DataType':'String','StringValue':'data'}})['MessageId']
    until(lambda:len(buffered(target_db,'raw'))==1 and len(buffered(target_db,'wrapped'))==1)
    assert buffered(target_db,'raw')==[body.encode()]
    envelope=json.loads(buffered(target_db,'wrapped')[0]);verify(envelope)
    assert envelope['MessageId']==eid and envelope['Message']==body and envelope['MessageAttributes']=={'kind':{'Type':'String','Value':'data'}}
    sns.publish(TopicArn=topic,Message='{"accepted":false}')
    sns.set_subscription_attributes(SubscriptionArn=subscriptions['raw'],AttributeName='FilterPolicy',AttributeValue='{}')
    sns.publish(TopicArn=topic,MessageStructure='json',Message=json.dumps({'default':'fallback','firehose':''}))
    until(lambda:len(buffered(target_db,'raw'))==2)
    assert buffered(target_db,'raw')==[body.encode(),b'']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_stream_ack BEFORE DELETE ON sns_deliveries BEGIN SELECT RAISE(FAIL,'stream acknowledgement unavailable'); END")
    sns.publish(TopicArn=topic,MessageStructure='json',Message=json.dumps({'default':'fallback','firehose':'replayed bytes\n'}))
    until(lambda:len(buffered(target_db,'raw'))>=3)
    source.kill();source.wait(timeout=10)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_stream_ack')
    services('sns')
    until(lambda:not pending(database))
    raw=buffered(target_db,'raw')
    assert len(raw)>=4 and all(record==b'replayed bytes\n' for record in raw[2:])
    process.kill();process.wait(timeout=10);emulator(executable=full)
    for name in streams:update(firehose,name=name,BufferingHints={'IntervalInSeconds':0})
    until(lambda:output(s3,'raw')==b''.join(raw))
    until(lambda:bool(output(s3,'wrapped')))
    assert json.loads(output(s3,'wrapped'))==envelope


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_terraform_native_subscription_import_update_restart_destroy(services,tmp_path,version):
    from pathlib import Path
    import shutil
    import subprocess

    processes={};databases={}
    for kind in ['logs','lambda','sqs','sns','sts']:
        args=('--docker','/does-not-exist') if kind=='lambda' else ()
        processes[kind],_,databases[kind]=services(kind,*args)
    sns,functions,logs,sqs=[client(services.endpoints[kind],kind) for kind in ['sns','lambda','logs','sqs']]
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/standalone-sns-lambda',work)
    config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    (work/'function.zip').write_bytes(deployment(SOURCE))
    settings={'discovery_file':str(tmp_path/'endpoints.json')}
    def configure():(work/'settings.auto.tfvars.json').write_text(json.dumps(settings))
    configure()
    def run(*args):
        result=subprocess.run([terraform,*args],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def apply():run('apply','-auto-approve','-input=false','-no-color')
    def unchanged():assert 'No changes' in run('plan','-detailed-exitcode','-input=false','-no-color')
    run('init','-input=false','-no-color','-lockfile=readonly');apply();unchanged()
    topic=sns.list_topics()['Topics'][0]['TopicArn'];sub=sns.list_subscriptions()['Subscriptions'][0]['SubscriptionArn'];name='terraform-sns-handler'
    def deliver(environment):
        current=functions.get_alias(FunctionName=name,Name='live')['FunctionVersion']
        body=json.dumps({'environment':environment,'order':42})
        eid=sns.publish(TopicArn=topic,Message=body)['MessageId']
        result=until(lambda:[e for e in captured(logs,name) if e['event']['Records'][0]['Sns']['MessageId']==eid])[0]
        assert result['version']==current and result['environment']==environment
        assert json.loads(result['event']['Records'][0]['Sns']['Message'])==json.loads(body)
        assert result['event']['Records'][0]['EventSubscriptionArn']==sub
        verify(result['event']['Records'][0]['Sns'])
        until(lambda:not pending(databases['sns']))
        return current
    first=deliver('development')
    for address,identifier in [
        ('aws_sns_topic.events',topic),('aws_sns_topic_subscription.app',sub),
        ('aws_lambda_function.app',name),('aws_lambda_alias.live',name+'/live'),
        ('aws_lambda_permission.events',name+':live/AllowSNS'),('aws_cloudwatch_log_group.app','/aws/lambda/'+name),
    ]:
        run('state','rm',address);run('import','-input=false','-no-color',address,identifier)
    run('plan','-input=false','-no-color','-out=import.plan')
    plan=json.loads(run('show','-json','import.plan'))
    for resource in plan['resource_changes']:
        change=resource['change'];assert 'create' not in change['actions'] and 'delete' not in change['actions'],resource
        if change['actions']==['no-op']:continue
        unknown=change.get('after_unknown',{})
        changed={key for key in change['before'].keys()|change['after'].keys() if unknown.get(key) is not True and change['before'].get(key)!=change['after'].get(key)}
        allowed={'aws_sns_topic_subscription.app':{'confirmation_timeout_in_minutes','endpoint_auto_confirms'},'aws_lambda_function.app':{'filename','source_code_hash','publish'},'aws_lambda_alias.live':set()}
        assert resource['address'] in allowed and changed<=allowed[resource['address']],(resource['address'],changed)
    run('apply','-input=false','-no-color','import.plan');unchanged()
    settings['environment']='staging';configure();apply();unchanged()
    assert deliver('staging')!=first
    sns.publish(TopicArn=topic,Message='{"environment":"development"}')
    before=captured(logs,name)
    for child in processes.values():child.kill();child.wait(timeout=10)
    for kind in ['logs','lambda','sqs','sns','sts']:
        services(kind,*(['--docker','/does-not-exist'] if kind=='lambda' else []))
    unchanged();assert captured(logs,name)==before
    deliver('staging')
    def drained():
        with sqlite3.connect(databases['lambda']) as db:
            return db.execute('SELECT count(*) FROM lambda_events').fetchone()[0]==0 and db.execute('SELECT count(*) FROM native_log_deliveries').fetchone()[0]==0
    until(drained)
    run('destroy','-auto-approve','-input=false','-no-color')
    assert not sns.list_topics()['Topics'] and not sns.list_subscriptions()['Subscriptions']
    assert not functions.list_functions()['Functions'] and not logs.describe_log_groups()['logGroups']
    assert not sqs.list_queues().get('QueueUrls',[])
    assert not list(databases['lambda'].with_suffix('.lambda').iterdir())


@pytest.mark.parametrize('kind',['lambda','firehose'])
def test_compiled_destination_is_authoritative_and_ack_failure_is_atomic(emulator,services,tmp_path,kind):
    target,endpoint,remote_db=services(kind,*(['--docker','/does-not-exist'] if kind=='lambda' else []))
    remote=client(endpoint,kind)
    if kind=='lambda':function(remote)
    process,endpoint,database=emulator('--docker','/does-not-exist','--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ.get('AWS_MOCK_SNS_FULL_BINARY'))
    sns=client(endpoint,'sns');topic=sns.create_topic(Name='local-authority')['TopicArn']
    attributes={}
    if kind=='lambda':
        api=client(endpoint,'lambda');arn=function(api)
        # Persist admission without starting a runtime so transaction rollback and
        # destination ownership can be checked directly.
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER delay_lambda AFTER INSERT ON lambda_events BEGIN UPDATE lambda_events SET available=available+3600 WHERE id=NEW.id; END")
        table='lambda_events'
    else:
        s3=client(endpoint,'s3');s3.create_bucket(Bucket='local-stream')
        arn=create(client(endpoint,'firehose'),'local-stream',BufferingHints={'IntervalInSeconds':900,'SizeInMBs':1})['DeliveryStreamARN']
        attributes={'SubscriptionRoleArn':'arn:aws:iam::000000000000:role/events'}
        table='firehose_records'
    sns.subscribe(TopicArn=topic,Protocol=kind,Endpoint=arn,Attributes=attributes)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON sns_deliveries BEGIN SELECT RAISE(FAIL,'local acknowledgement unavailable'); END")
    sns.publish(TopicArn=topic,Message='atomic admission')
    until(lambda:'local acknowledgement unavailable' in (database.parent/'server.log').read_text())
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM '+table).fetchone()[0]==0
        assert db.execute('SELECT attempts FROM sns_deliveries').fetchone()[0]==0
        db.execute('DROP TRIGGER fail_ack')
    until(lambda:not pending(database))
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM '+table).fetchone()[0]==1
    with sqlite3.connect(remote_db) as db:assert db.execute('SELECT count(*) FROM '+table).fetchone()[0]==0
    # Missing local resources must not cause a remote fallback, even if the remote
    # Lambda has the same ARN and could accept it.
    if kind=='lambda':
        api.delete_function(FunctionName='subscriber')
        sns.publish(TopicArn=topic,Message='must remain local')
        until(lambda:pending(database) and pending(database)[0][1]>0)
        with sqlite3.connect(remote_db) as db:assert db.execute('SELECT count(*) FROM lambda_events').fetchone()[0]==0


def test_preexisting_sns_outbox_upgrades_without_losing_lambda_message(services,emulator,tmp_path):
    old=os.environ.get('AWS_MOCK_SNS_OLD_BINARY')
    if not old:pytest.skip('Set AWS_MOCK_SNS_OLD_BINARY to a pre-discovery SNS executable')
    source,endpoint,database=emulator(executable=old)
    sns=client(endpoint,'sns');topic=sns.create_topic(Name='upgrade')['TopicArn']
    arn='arn:aws:lambda:us-east-1:000000000000:function:subscriber:live'
    sns.subscribe(TopicArn=topic,Protocol='lambda',Endpoint=arn)
    eid=sns.publish(TopicArn=topic,Message='from previous executable')['MessageId']
    until(lambda:pending(database) and pending(database)[0][2])
    source.kill();source.wait(timeout=10)
    _,log_endpoint,_=services('logs');logs=client(log_endpoint,'logs')
    _,target_endpoint,_=services('lambda','--docker','/does-not-exist');function(client(target_endpoint,'lambda'))
    services.endpoints['sns']=endpoint;publish(tmp_path,services.endpoints)
    emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_SNS_BINARY'])
    row,=until(lambda:captured(logs))
    assert row['event']['Records'][0]['Sns']['MessageId']==eid
    until(lambda:not pending(database))


def test_s3_topic_notification_reaches_native_lambda_and_independent_logs(independent_lambda,services):
    _,sns,database,_,_,_,logs,topic,_=independent_lambda
    _,endpoint,_=services('s3');s3=client(endpoint,'s3')
    s3.create_bucket(Bucket='native-topic-notifications')
    sns.set_topic_attributes(TopicArn=topic,AttributeName='Policy',AttributeValue=json.dumps({'Statement':[{'Effect':'Allow','Principal':{'Service':'s3.amazonaws.com'},'Action':'sns:Publish','Resource':topic,'Condition':{'ArnEquals':{'aws:SourceArn':'arn:aws:s3:::native-topic-notifications'}}}]}))
    s3.put_bucket_notification_configuration(Bucket='native-topic-notifications',NotificationConfiguration={
        'TopicConfigurations':[{'Id':'native-consumer','TopicArn':topic,'Events':['s3:ObjectCreated:*']}]})
    s3.put_object(Bucket='native-topic-notifications',Key='actual-object',Body=b'notification bytes')
    def delivered():
        for result in captured(logs):
            body=json.loads(result['event']['Records'][0]['Sns']['Message'])
            if body.get('Records'):return body
    body=until(delivered)
    record,=body['Records']
    assert record['eventName']=='ObjectCreated:Put' and record['s3']['bucket']['name']=='native-topic-notifications'
    assert record['s3']['object']['key']=='actual-object' and record['s3']['object']['size']==len(b'notification bytes')
    until(lambda:not pending(database))
