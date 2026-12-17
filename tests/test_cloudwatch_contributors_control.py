import json
import sqlite3
import time

import botocore.model
import pytest
from botocore.exceptions import ClientError

from test_cloudwatch_metrics import client
from test_cloudwatch_contributor_ingestion import definition


@pytest.mark.parametrize('protocol', ['json', 'query', 'smithy-rpc-v2-cbor'])
def test_rule_lifecycle_tags_pagination_and_restart(emulator, monkeypatch, protocol):
    monkeypatch.setattr(botocore.model, 'PRIORITY_ORDERED_SUPPORTED_PROTOCOLS',
                        [protocol, *botocore.model.PRIORITY_ORDERED_SUPPORTED_PROTOCOLS])
    process, endpoint, database = emulator()
    api = client(endpoint)
    raw = json.dumps(definition('/contributors'))
    for name in ['a', 'b', 'c', 'd']:
        api.put_insight_rule(RuleName=name, RuleDefinition=raw,
                            Tags=[{'Key': 'owner', 'Value': 'initial'}])
    page = api.describe_insight_rules(MaxResults=1)
    assert page['InsightRules'][0] == {
        'Name': 'a', 'State': 'ENABLED', 'Schema': 'CloudWatchLogRule/1',
        'Definition': raw, 'ManagedRule': False, 'ApplyOnTransformedLogs': False}
    api.delete_insight_rules(RuleNames=['a'])
    assert [r['Name'] for r in api.describe_insight_rules(
        MaxResults=2, NextToken=page['NextToken'])['InsightRules']] == ['b', 'c']
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='111111111111')]:
        assert other.describe_insight_rules()['InsightRules'] == []
        with pytest.raises(ClientError):
            other.describe_insight_rules(NextToken=page['NextToken'])
    arn = 'arn:aws:cloudwatch:us-east-1:000000000000:insight-rule/b'
    api.put_insight_rule(RuleName='b', RuleDefinition=raw, RuleState='DISABLED',
                        Tags=[{'Key': 'owner', 'Value': 'ignored'}], ApplyOnTransformedLogs=True)
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags'] == [{'Key': 'owner', 'Value': 'initial'}]
    api.tag_resource(ResourceARN=arn, Tags=[{'Key': 'new', 'Value': 'value'}])
    api.untag_resource(ResourceARN=arn, TagKeys=['owner'])
    for method, expected in [(api.enable_insight_rules, 'ENABLED'), (api.disable_insight_rules, 'DISABLED')]:
        result = method(RuleNames=['b', 'missing'])
        assert [f['FailureResource'] for f in result['Failures']] == ['missing']
        assert api.describe_insight_rules()['InsightRules'][0]['State'] == expected
    before = api.describe_insight_rules()['InsightRules']
    with pytest.raises(ClientError):
        api.put_insight_rule(RuleName='b', RuleDefinition='{}', RuleState='ENABLED')
    assert api.describe_insight_rules()['InsightRules'] == before
    process.kill(); process.wait(timeout=10); emulator()
    assert api.describe_insight_rules()['InsightRules'] == before
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags'] == [{'Key': 'new', 'Value': 'value'}]
    with sqlite3.connect(database) as db:
        rule_id = db.execute("SELECT id FROM cloudwatch_contributor_rules WHERE name='b'").fetchone()[0]
        db.execute('INSERT INTO cloudwatch_contributor_events(rule_id,timestamp,keys,value) VALUES(?,?,?,?)',
                   (rule_id, time.time(), '["client"]', 1))
    api.delete_insight_rules(RuleNames=['b'])
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM cloudwatch_contributor_events').fetchone()[0] == 0


def test_quota_retention_and_incompatible_definition_update(emulator):
    _, endpoint, database = emulator()
    api = client(endpoint)
    config = definition('/contributors')
    for i in range(100):
        api.put_insight_rule(RuleName=str(i), RuleDefinition=json.dumps(config))
    with pytest.raises(ClientError) as error:
        api.put_insight_rule(RuleName='overflow', RuleDefinition=json.dumps(config))
    assert error.value.response['Error']['Code'] == 'LimitExceeded'
    api.put_insight_rule(RuleName='0', RuleDefinition=json.dumps(config))
    with sqlite3.connect(database) as db:
        rule_id = db.execute("SELECT id FROM cloudwatch_contributor_rules WHERE name='0'").fetchone()[0]
        for timestamp in [time.time(), time.time() - 16 * 86400]:
            db.execute('INSERT INTO cloudwatch_contributor_events(rule_id,timestamp,keys,value) VALUES(?,?,?,?)',
                       (rule_id, timestamp, '["client"]', 1))
    api.describe_insight_rules()
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM cloudwatch_contributor_events').fetchone()[0] == 1
    api.put_insight_rule(RuleName='0', RuleDefinition=json.dumps(config), RuleState='DISABLED')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM cloudwatch_contributor_events').fetchone()[0] == 1
    # Changing keys starts a fresh history rather than relabeling previous observations.
    config['Contribution']['Keys'] = ['$.different']
    api.put_insight_rule(RuleName='0', RuleDefinition=json.dumps(config))
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM cloudwatch_contributor_events').fetchone()[0] == 0
    api.delete_insight_rules(RuleNames=['0'])
    api.put_insight_rule(RuleName='overflow', RuleDefinition=json.dumps(config))


@pytest.mark.parametrize('protocol', ['json', 'query', 'smithy-rpc-v2-cbor'])
def test_managed_privatelink_templates_and_partial_failures(emulator, monkeypatch, protocol):
    monkeypatch.setattr(botocore.model, 'PRIORITY_ORDERED_SUPPORTED_PROTOCOLS',
                        [protocol, *botocore.model.PRIORITY_ORDERED_SUPPORTED_PROTOCOLS])
    _, endpoint, _ = emulator()
    api = client(endpoint)
    arn = 'arn:aws:ec2:us-east-1:000000000000:vpc-endpoint-service/vpce-svc-0123456789abcdef0'
    page = api.list_managed_insight_rules(ResourceARN=arn, MaxResults=2)
    rules = page['ManagedRules'] + api.list_managed_insight_rules(
        ResourceARN=arn, NextToken=page['NextToken'])['ManagedRules']
    assert len({rule['TemplateName'] for rule in rules}) == 4
    assert all(rule['ResourceARN'] == arn and 'RuleState' not in rule for rule in rules)
    result = api.put_managed_insight_rules(ManagedRules=[
        *rules, {'ResourceARN': arn, 'TemplateName': 'unknown-template'}])
    assert len(result['Failures']) == 1
    assert result['Failures'][0]['FailureResource'] == arn
    active = api.list_managed_insight_rules(ResourceARN=arn)['ManagedRules']
    assert len(active) == 4
    assert all(rule['RuleState']['State'] == 'ENABLED' for rule in active)
    assert {rule['RuleState']['RuleName'] for rule in active} == {
        rule['Name'] for rule in api.describe_insight_rules()['InsightRules'] if rule['ManagedRule']}
