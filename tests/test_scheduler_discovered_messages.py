"""Universal message targets with independent native service databases."""
import json

from test_discovered_logs import services
from test_scheduler import execution_role, records, wait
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
