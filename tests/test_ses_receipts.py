"""SES receipt configuration persists through the boto3 Query protocol."""
import datetime as dt
import os

from test_rds import error
from test_ses import client


def receipt(name='inbound'):
    topic = 'arn:aws:sns:us-east-1:000000000000:receipt-events'
    role = 'arn:aws:iam::000000000000:role/receipt-delivery'
    return dict(Name=name, Enabled=True, TlsPolicy='Require', ScanEnabled=False,
        Recipients=['reader@example.test', 'example.test'], Actions=[
            {'S3Action': dict(BucketName='receipt-storage', ObjectKeyPrefix='mail/&<',
                KmsKeyArn='arn:aws:kms:us-east-1:000000000000:key/local', IamRoleArn=role, TopicArn=topic)},
            {'BounceAction': dict(SmtpReplyCode='550', StatusCode='5.1.1',
                Message='Unknown <recipient> & address', Sender='sender@example.test', TopicArn=topic)},
            {'WorkmailAction': dict(OrganizationArn='arn:aws:workmail:us-east-1:000000000000:organization/m-local', TopicArn=topic)},
            {'LambdaAction': dict(FunctionArn='arn:aws:lambda:us-east-1:000000000000:function:receipt',
                InvocationType='Event', TopicArn=topic)},
            {'StopAction': dict(Scope='RuleSet', TopicArn=topic)},
            {'AddHeaderAction': dict(HeaderName='X-Receipt', HeaderValue='local & <synthetic> café')},
            {'SNSAction': dict(TopicArn=topic, Encoding='UTF-8')},
            {'ConnectAction': dict(InstanceARN='arn:aws:connect:us-east-1:000000000000:instance/local', IAMRoleARN=role)},
        ])


def test_receipt_round_trip_clone_scope_and_restart(emulator):
    binary = os.environ.get('AWS_MOCK_SES_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    assert api.list_receipt_rule_sets().get('RuleSets', []) == []
    assert 'Metadata' not in api.describe_active_receipt_rule_set()
    api.create_receipt_rule_set(RuleSetName='inbound')
    args = dict(RuleSetName='inbound')
    original = receipt()
    api.create_receipt_rule(**args, Rule=original)
    assert api.describe_receipt_rule(**args, RuleName='inbound')['Rule'] == original
    described = api.describe_receipt_rule_set(**args)
    metadata = described['Metadata']
    assert metadata['Name'] == 'inbound'
    assert isinstance(metadata['CreatedTimestamp'], dt.datetime)
    assert described['Rules'] == [original]
    assert api.list_receipt_rule_sets()['RuleSets'] == [metadata]
    api.set_active_receipt_rule_set(**args)
    assert api.describe_active_receipt_rule_set()['Metadata'] == metadata
    assert api.describe_active_receipt_rule_set()['Rules'] == [original]
    api.clone_receipt_rule_set(RuleSetName='copy', OriginalRuleSetName='inbound')
    assert api.describe_receipt_rule_set(RuleSetName='copy')['Rules'] == [original]
    updated = dict(Name='inbound', Enabled=False, TlsPolicy='Optional', ScanEnabled=True,
                   Recipients=[], Actions=[])
    api.update_receipt_rule(**args, Rule=updated)
    assert api.describe_receipt_rule(**args, RuleName='inbound')['Rule'] == updated
    assert api.describe_active_receipt_rule_set()['Rules'] == [updated]
    assert api.describe_receipt_rule_set(RuleSetName='copy')['Rules'] == [original]
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='222222222222')]:
        assert other.list_receipt_rule_sets().get('RuleSets', []) == []
        assert 'Metadata' not in other.describe_active_receipt_rule_set()
        error('RuleSetDoesNotExist', other.describe_receipt_rule_set, **args)
        other.create_receipt_rule_set(**args)
        assert other.describe_receipt_rule_set(**args).get('Rules', []) == []
    process.kill()
    process.wait(timeout=10)
    emulator(executable=binary)
    assert api.describe_active_receipt_rule_set()['Metadata'] == metadata
    assert api.describe_active_receipt_rule_set()['Rules'] == [updated]
    assert api.describe_receipt_rule_set(RuleSetName='copy')['Rules'] == [original]
    error('CannotDelete', api.delete_receipt_rule_set, **args)
    api.set_active_receipt_rule_set()
    assert 'Metadata' not in api.describe_active_receipt_rule_set()
    api.delete_receipt_rule(**args, RuleName='inbound')
    api.delete_receipt_rule(**args, RuleName='inbound')
    assert api.describe_receipt_rule_set(**args).get('Rules', []) == []
    api.delete_receipt_rule_set(**args)
    api.delete_receipt_rule_set(**args)
    api.delete_receipt_rule_set(RuleSetName='copy')
    assert api.list_receipt_rule_sets().get('RuleSets', []) == []


def test_receipt_ordering_and_atomic_errors(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    api = client(endpoint)
    args = dict(RuleSetName='ordered')
    for operation, extra in [
        (api.describe_receipt_rule_set, {}),
        (api.describe_receipt_rule, {'RuleName': 'first'}),
        (api.create_receipt_rule, {'Rule': receipt('first')}),
        (api.update_receipt_rule, {'Rule': receipt('first')}),
        (api.delete_receipt_rule, {'RuleName': 'first'}),
        (api.set_active_receipt_rule_set, {}),
        (api.set_receipt_rule_position, {'RuleName': 'first'}),
        (api.reorder_receipt_rule_set, {'RuleNames': ['first']}),
    ]:
        error('RuleSetDoesNotExist', operation, **args, **extra)
    error('RuleSetDoesNotExist', api.clone_receipt_rule_set,
          RuleSetName='copy', OriginalRuleSetName='missing')
    api.create_receipt_rule_set(**args)
    error('AlreadyExists', api.create_receipt_rule_set, **args)
    api.create_receipt_rule(**args, Rule=receipt('first'))
    api.create_receipt_rule(**args, Rule=receipt('last'), After='first')
    api.create_receipt_rule(**args, Rule=receipt('middle'), After='first')
    api.create_receipt_rule(**args, Rule=receipt('head'))

    def names():
        return [rule['Name'] for rule in api.describe_receipt_rule_set(**args)['Rules']]

    assert names() == ['head', 'first', 'middle', 'last']
    api.set_receipt_rule_position(**args, RuleName='last', After='head')
    assert names() == ['head', 'last', 'first', 'middle']
    api.set_receipt_rule_position(**args, RuleName='middle')
    assert names() == ['middle', 'head', 'last', 'first']
    order = ['first', 'last', 'head', 'middle']
    api.reorder_receipt_rule_set(**args, RuleNames=order)
    assert names() == order
    error('AlreadyExists', api.create_receipt_rule, **args, Rule=receipt('first'))
    error('AlreadyExists', api.clone_receipt_rule_set,
          RuleSetName='ordered', OriginalRuleSetName='ordered')
    for operation, extra in [
        (api.describe_receipt_rule, {'RuleName': 'missing'}),
        (api.update_receipt_rule, {'Rule': receipt('missing')}),
        (api.create_receipt_rule, {'Rule': receipt('new'), 'After': 'missing'}),
        (api.set_receipt_rule_position, {'RuleName': 'missing'}),
        (api.set_receipt_rule_position, {'RuleName': 'first', 'After': 'missing'}),
        (api.reorder_receipt_rule_set, {'RuleNames': ['first', 'last', 'head', 'missing']}),
    ]:
        error('RuleDoesNotExist', operation, **args, **extra)
        assert names() == order
    for invalid in [order[:-1], ['first', 'first', 'head', 'middle']]:
        error('InvalidParameterValue', api.reorder_receipt_rule_set, **args, RuleNames=invalid)
        assert names() == order
    api.update_receipt_rule(**args, Rule=dict(receipt('last'), Enabled=False))
    assert names() == order
    api.delete_receipt_rule(**args, RuleName='head')
    assert names() == ['first', 'last', 'middle']


def test_receipt_defaults_limits_and_large_permutation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    args = dict(RuleSetName='main')
    api.create_receipt_rule_set(**args)
    api.create_receipt_rule(**args, Rule={'Name': 'rule.0'})
    default = api.describe_receipt_rule(**args, RuleName='rule.0')['Rule']
    assert default == dict(Name='rule.0', TlsPolicy='Optional', Enabled=False, ScanEnabled=False,
                           Recipients=[], Actions=[])
    for invalid in [dict(Name='bad-'), dict(Name='bad', TlsPolicy='Other'),
                    dict(Name='bad', Actions=[{'StopAction': {'Scope': 'Other'}}])]:
        error('InvalidParameterValue', api.create_receipt_rule, **args, Rule=invalid)
    for over in [dict(Actions=[{'StopAction': {'Scope': 'RuleSet'}}] * 11),
                 dict(Recipients=[f'user{i}@example.test' for i in range(101)])]:
        error('LimitExceeded', api.create_receipt_rule, **args, Rule=dict(Name='extra', **over))
    names = [f'rule.{i}' for i in range(200)]
    for name in names[1:]:
        api.create_receipt_rule(**args, Rule={'Name': name})
    error('LimitExceeded', api.create_receipt_rule, **args, Rule={'Name': 'extra'})
    api.reorder_receipt_rule_set(**args, RuleNames=names)
    assert [r['Name'] for r in api.describe_receipt_rule_set(**args)['Rules']] == names
    for i in range(39):
        api.create_receipt_rule_set(RuleSetName=f'group-{i}')
    error('LimitExceeded', api.clone_receipt_rule_set, RuleSetName='extra', OriginalRuleSetName='main')
    assert len(api.list_receipt_rule_sets()['RuleSets']) == 40
