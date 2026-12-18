"""Universal message targets with independent native service databases."""
import json

from test_discovered_logs import services
from test_scheduler import config, execution_role, records, wait
from test_scheduler_dlq_metrics import check_delivery
from test_scheduler_universal_sns import universal as publish
from test_scheduler_universal_sqs import universal as send
from test_sns import client, messages, queue


def test_scheduler_delivers_to_standalone_queues_and_topics(services):
    _, iam, _ = services('iam')
    services('sts')
    execution_role(iam)
    _, endpoint, _ = services('sqs')
    sqs = client(endpoint, 'sqs')
    _, endpoint, _ = services('sns')
    sns = client(endpoint, 'sns')
    _, endpoint, database = services('scheduler')
    scheduler = client(endpoint, 'scheduler')
    direct, _ = queue(sqs, 'direct')
    fanout, destination = queue(sqs, 'fanout')
    topic = sns.create_topic(Name='work')['TopicArn']
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=destination)
    scheduler.create_schedule(**send('direct', direct, MessageBody='direct-<aws.scheduler.attempt-number>'))
    scheduler.create_schedule(**publish('fanout', topic, Message='topic-<aws.scheduler.attempt-number>'))
    assert messages(sqs, direct, wait=5)[0]['Body'] == 'direct-1'
    event = json.loads(messages(sqs, fanout, wait=5)[0]['Body'])
    assert event['TopicArn'] == topic and event['Message'] == 'topic-1'
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))


def test_scheduler_truncates_oversized_dead_letter_to_standalone_queue(services):
    _, iam, _ = services('iam')
    services('sts')
    execution_role(iam)
    _, endpoint, _ = services('sqs')
    sqs = client(endpoint, 'sqs')
    _, endpoint, _ = services('cloudwatch')
    cw = client(endpoint, 'cloudwatch')
    _, endpoint, database = services('scheduler')
    scheduler = client(endpoint, 'scheduler')
    dead, dead_arn = queue(sqs, 'dead')
    sqs.set_queue_attributes(QueueUrl=dead, Attributes={'MaximumMessageSize': '1024'})
    scheduler.create_schedule_group(Name='jobs')
    payload = '雪🙂' * 2048
    request = config(GroupName='jobs')
    request['Target'].update(Input=payload, RetryPolicy={'MaximumRetryAttempts': 0},
                             DeadLetterConfig={'Arn': dead_arn})
    scheduler.create_schedule(**request)
    result = messages(sqs, dead, wait=5)[0]
    check_delivery(result, payload, cw, database)


def test_scheduler_batch_partial_success_across_processes(services):
    from test_scheduler_universal_sqs_batch import universal

    _, iam, _ = services('iam')
    services('sts')
    execution_role(iam)
    _, endpoint, _ = services('sqs')
    sqs = client(endpoint, 'sqs')
    _, endpoint, database = services('scheduler')
    scheduler = client(endpoint, 'scheduler')
    url, _ = queue(sqs, 'batch')
    sqs.set_queue_attributes(QueueUrl=url, Attributes={'MaximumMessageSize': '1024'})
    entries = [{'Id': 'first', 'MessageBody': 'first'},
               {'Id': 'oversize', 'MessageBody': 'x' * 1025},
               {'Id': 'last', 'MessageBody': 'last-<aws.scheduler.attempt-number>'}]
    scheduler.create_schedule(**universal('partial', url, entries))
    received = messages(sqs, url, count=2, wait=5)
    assert sorted(row['Body'] for row in received) == ['first', 'last-1']
    # SQS returns HTTP 200 with per-entry failures. Retrying the batch duplicates successes.
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    assert not sqs.receive_message(QueueUrl=url).get('Messages')


def test_scheduler_publish_batch_across_processes(services):
    from test_scheduler_universal_sns_batch import universal

    _, iam, _ = services('iam')
    services('sts')
    execution_role(iam)
    _, endpoint, _ = services('sqs')
    sqs = client(endpoint, 'sqs')
    _, endpoint, _ = services('sns')
    sns = client(endpoint, 'sns')
    _, endpoint, database = services('scheduler')
    scheduler = client(endpoint, 'scheduler')
    url, destination = queue(sqs, 'published')
    topic = sns.create_topic(Name='batch')['TopicArn']
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=destination)
    # A missing default fails just this entry at publish time.
    entries = [{'Id': 'first', 'Message': 'first'},
               {'Id': 'bad', 'MessageStructure': 'json', 'Message': '{"sqs":"missing default"}'},
               {'Id': 'last', 'MessageStructure': 'json',
                'Message': json.dumps({'default': 'fallback', 'sqs': 'last-<aws.scheduler.attempt-number>'})}]
    scheduler.create_schedule(**universal('publish-batch', topic, entries))
    received = messages(sqs, url, count=2, wait=5)
    assert sorted(json.loads(row['Body'])['Message'] for row in received) == ['first', 'last-1']
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    assert not sqs.receive_message(QueueUrl=url).get('Messages')
