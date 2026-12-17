import json

import pytest
from botocore.exceptions import ClientError

from test_sns import client, messages, queue


def setup(emulator, policy, body=False):
    _, endpoint, _ = emulator()
    sns, sqs = client(endpoint, 'sns'), client(endpoint, 'sqs')
    topic = sns.create_topic(Name='updates')['TopicArn']
    url, arn = queue(sqs, 'updates')
    sub = sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn, Attributes={
        'RawMessageDelivery': 'true', 'FilterPolicy': json.dumps(policy),
        'FilterPolicyScope': 'MessageBody' if body else 'MessageAttributes'})['SubscriptionArn']
    return sns, sqs, topic, sub, url


def set_policy(sns, sub, policy):
    sns.set_subscription_attributes(SubscriptionArn=sub, AttributeName='FilterPolicy',
                                    AttributeValue=json.dumps(policy))


def test_wildcard_and_negated_arrays_survive_restart(emulator):
    sns, sqs, topic, sub, url = setup(emulator, {'sports': [{'wildcard': '*ball'}]})

    def publish(label, sports):
        sns.publish(TopicArn=topic, Message=label, MessageAttributes={
            'sports': {'DataType': 'String.Array', 'StringValue': json.dumps(sports)}})

    publish('selected', ['baseball', 'hockey'])
    publish('wrong-case', ['BasketBall'])
    set_policy(sns, sub, {'sports': [{'anything-but': {'wildcard': '*ball'}}]})
    emulator.stop()
    emulator()
    publish('excluded', ['basketball', 'tennis'])
    publish('allowed', ['rugby', 'tennis'])
    set_policy(sns, sub, {'sports': [{'anything-but': ['rugby', 'tennis']}]})
    publish('excluded-list', ['hockey', 'tennis'])
    publish('allowed-list', ['hockey'])
    assert {m['Body'] for m in messages(sqs, url, count=3)} == {'selected', 'allowed', 'allowed-list'}
    assert not messages(sqs, url, wait=1)


def test_payload_arrays_match_one_record_and_exists_requires_leaf(emulator):
    policy = {'changes': {'path': [{'wildcard': 'project/*/a*b*.json'}], 'ready': [True]}}
    sns, sqs, topic, sub, url = setup(emulator, policy, body=True)
    path = 'project/東京/a-b-c.json'

    def publish(obj):
        sns.publish(TopicArn=topic, Message=json.dumps(obj))

    publish({'changes': [{'path': path, 'ready': False}, {'path': 'other', 'ready': True}]})
    publish({'changes': [{'path': path + '.bak', 'ready': True}]})
    matching = {'changes': [{'path': path, 'ready': True}]}
    publish(matching)
    set_policy(sns, sub, {'value': [{'exists': True}]})
    for value in [None, '', [], {}, {'nested': True}, False, 0]:
        publish({'value': value})
    bodies = {m['Body'] for m in messages(sqs, url, count=3)}
    assert bodies == {json.dumps(obj) for obj in [matching, {'value': False}, {'value': 0}]}
    assert not messages(sqs, url, wait=1)


def test_exists_false_requires_an_attribute(emulator):
    sns, sqs, topic, _, url = setup(emulator, {'missing': [{'exists': False}]})
    sns.publish(TopicArn=topic, Message='empty')
    for key in ['missing', 'present']:
        sns.publish(TopicArn=topic, Message=key, MessageAttributes={key: {'DataType': 'String', 'StringValue': 'x'}})
    assert [m['Body'] for m in messages(sqs, url)] == ['present']
    assert not messages(sqs, url, wait=1)


def test_policy_complexity_limits_preserve_previous_filter(emulator):
    boundary = {'name': [{'wildcard': f'{n}*'} for n in range(10)]}
    sns, _, _, sub, _ = setup(emulator, boundary, body=True)
    for bad in [
        {'name': [{'wildcard': 'a*b*c*d*'}]},
        {**boundary, 'other': [{'wildcard': 'x*'}]},
        {'name': [{'wildcard': f'{n}*a*b*'} for n in range(4)]},
        {'nested': {'a': list(range(7)), 'b': list(range(6))}},
    ]:
        with pytest.raises(ClientError, match='InvalidParameter'):
            set_policy(sns, sub, bad)
        assert json.loads(sns.get_subscription_attributes(SubscriptionArn=sub)['Attributes']['FilterPolicy']) == boundary
    set_policy(sns, sub, {'nested': {'a': list(range(5)), 'b': list(range(7))}})


def test_numeric_policy_range_and_fractional_precision(emulator):
    policy = {'cost': [{'numeric': ['>=', 0.00001, '<=', 1_000_000_000]}]}
    sns, _, _, sub, _ = setup(emulator, policy)
    for term in [1_000_000_001, {'anything-but': -1_000_000_001}, {'numeric': ['>', 0.000001]}]:
        with pytest.raises(ClientError, match='InvalidParameter'):
            set_policy(sns, sub, {'cost': [term]})
    assert json.loads(sns.get_subscription_attributes(SubscriptionArn=sub)['Attributes']['FilterPolicy']) == policy


def test_raw_sqs_attribute_limit_does_not_affect_other_subscribers(emulator):
    sns, sqs, topic, _, raw_url = setup(emulator, {})
    url, arn = queue(sqs, 'envelopes')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn)
    for count in (10, 11):
        attributes = {f'key{i}': {'DataType': 'String', 'StringValue': str(i)} for i in range(count)}
        sns.publish(TopicArn=topic, Message=str(count), MessageAttributes=attributes)
    assert [m['Body'] for m in messages(sqs, raw_url)] == ['10']
    assert not messages(sqs, raw_url, wait=1)
    assert {len(json.loads(m['Body'])['MessageAttributes']) for m in messages(sqs, url, 2)} == {10, 11}
