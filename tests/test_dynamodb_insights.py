"""DynamoDB-owned native Contributor Insights rules and measured hot keys."""
from datetime import datetime,timezone,timedelta
import json

import boto3
import pytest
from botocore.config import Config
from test_dynamodb import client,table
from test_rds import error


def cloudwatch(endpoint):
    return boto3.client('cloudwatch',endpoint_url=endpoint,aws_access_key_id='test',aws_secret_access_key='test',region_name='us-east-1',config=Config(retries={'max_attempts':0}))


def enable(ddb,**kwargs):
    return ddb.update_contributor_insights(TableName='records',ContributorInsightsAction='ENABLE',**kwargs)


def rules(ddb,**kwargs):
    return {name.split('-')[1]:name for name in ddb.describe_contributor_insights(TableName='records',**kwargs)['ContributorInsightsRuleList']}


def report(cw,name,**kwargs):
    now=datetime.now(timezone.utc)
    return cw.get_insight_rule_report(RuleName=name,StartTime=now-timedelta(minutes=5),EndTime=now+timedelta(minutes=1),Period=60,**kwargs)


def test_native_hot_keys_consumed_units_query_modes_and_restart(emulator):
    process,endpoint,_=emulator();ddb=client(endpoint);cw=cloudwatch(endpoint)
    table(ddb,sort=True)
    assert ddb.describe_contributor_insights(TableName='records')['ContributorInsightsStatus']=='DISABLED'
    assert ddb.list_contributor_insights()['ContributorInsightsSummaries'][0]['ContributorInsightsStatus']=='DISABLED'
    enable(ddb);owned=rules(ddb)
    assert set(owned)=={'PKC','PKT','SKC','SKT'}
    assert all(r['ManagedRule'] for r in cw.describe_insight_rules()['InsightRules'])
    key={'pk':{'S':'hot'},'sk':{'N':'1'}}
    ddb.put_item(TableName='records',Item=key)
    ddb.get_item(TableName='records',Key=key,ConsistentRead=True)
    ddb.get_item(TableName='records',Key=key)
    ddb.update_item(TableName='records',Key=key,UpdateExpression='SET body=:v',ExpressionAttributeValues={':v':{'S':'ok'}})
    ddb.put_item(TableName='records',Item={'pk':{'S':'cold'},'sk':{'N':'2'}})
    assert report(cw,owned['PKC'])['Contributors'][0]['Keys']==['hot']
    assert report(cw,owned['PKC'])['Contributors'][0]['ApproximateAggregateValue']==7.5
    query=ddb.query(TableName='records',KeyConditionExpression='pk=:pk',ExpressionAttributeValues={':pk':{'S':'hot'}},ConsistentRead=True,ReturnConsumedCapacity='TOTAL')
    assert report(cw,owned['PKC'])['Contributors'][0]['ApproximateAggregateValue']==7.5+query['ConsumedCapacity']['CapacityUnits']
    assert report(cw,owned['SKC'])['Contributors'][0]['ApproximateAggregateValue']==7.5
    assert report(cw,owned['PKT'])['Contributors']==[]
    error('InvalidParameterValue',cw.get_insight_rule_report,RuleName=owned['PKC'],StartTime=datetime.now(timezone.utc)-timedelta(minutes=1),EndTime=datetime.now(timezone.utc),Period=60,MaxContributorCount=26)
    enable(ddb,ContributorInsightsMode='THROTTLED_KEYS')
    assert rules(ddb)=={k:v for k,v in owned.items() if k.endswith('T')}
    assert len(cw.describe_insight_rules()['InsightRules'])==2
    ddb.get_item(TableName='records',Key=key)
    assert report(cw,owned['PKT'])['Contributors']==[]
    enable(ddb,ContributorInsightsMode='ACCESSED_AND_THROTTLED_KEYS');new=rules(ddb)
    ddb.delete_item(TableName='records',Key={'pk':{'S':'missing'},'sk':{'N':'0'}})
    assert report(cw,new['PKC'])['Contributors'][0]['ApproximateAggregateValue']==3
    process.kill();process.wait(timeout=10);emulator()
    assert rules(ddb)==new
    assert report(cw,new['PKC'])['Contributors'][0]['Keys']==['missing']
    ddb.update_contributor_insights(TableName='records',ContributorInsightsAction='DISABLE')
    assert cw.describe_insight_rules()['InsightRules']==[]


def test_gsi_observations_index_delete_table_recreation_and_isolation(emulator):
    _,endpoint,_=emulator();ddb=client(endpoint);cw=cloudwatch(endpoint)
    table(ddb,GlobalSecondaryIndexes=[dict(IndexName='bygroup',KeySchema=[dict(AttributeName='pk',KeyType='HASH')],Projection=dict(ProjectionType='ALL'))])
    enable(ddb,IndexName='bygroup');owned=rules(ddb,IndexName='bygroup')
    ddb.put_item(TableName='records',Item={'pk':{'S':'a'}})
    ddb.query(TableName='records',IndexName='bygroup',KeyConditionExpression='pk=:pk',ExpressionAttributeValues={':pk':{'S':'a'}})
    assert report(cw,owned['PKC'])['Contributors'][0]['ApproximateAggregateValue']==3.5
    listed=ddb.list_contributor_insights(TableName='records',MaxResults=1)
    assert listed['ContributorInsightsSummaries'][0]['ContributorInsightsStatus']=='DISABLED'
    assert ddb.list_contributor_insights(TableName='records',NextToken=listed['NextToken'])['ContributorInsightsSummaries'][0]['IndexName']=='bygroup'
    assert client(endpoint,account='111122223333').list_contributor_insights()['ContributorInsightsSummaries']==[]
    error('ValidationException',client(endpoint,region='eu-west-1').list_contributor_insights,NextToken=listed['NextToken'])
    ddb.update_table(TableName='records',GlobalSecondaryIndexUpdates=[{'Delete':{'IndexName':'bygroup'}}])
    assert cw.describe_insight_rules()['InsightRules']==[]
    error('ResourceNotFoundException',ddb.describe_contributor_insights,TableName='records',IndexName='bygroup')
    enable(ddb);assert len(cw.describe_insight_rules()['InsightRules'])==2
    ddb.delete_table(TableName='records');assert cw.describe_insight_rules()['InsightRules']==[]
    table(ddb);assert ddb.describe_contributor_insights(TableName='records')['ContributorInsightsStatus']=='DISABLED'


def test_transactions_batch_partiql_and_rule_mutation_protection(emulator):
    _,endpoint,_=emulator();ddb=client(endpoint);cw=cloudwatch(endpoint);table(ddb);enable(ddb);owned=rules(ddb)
    ddb.batch_write_item(RequestItems={'records':[{'PutRequest':{'Item':{'pk':{'S':'a'}}}}]})
    ddb.transact_write_items(TransactItems=[{'Put':{'TableName':'records','Item':{'pk':{'S':'a'},'body':{'S':'txn'}}}}],ClientRequestToken='txn')
    ddb.transact_get_items(TransactItems=[{'Get':{'TableName':'records','Key':{'pk':{'S':'a'}}}}])
    ddb.execute_statement(Statement="UPDATE records SET body='sql' WHERE pk='a'")
    assert report(cw,owned['PKC'])['Contributors'][0]['ApproximateAggregateValue']==14
    before=report(cw,owned['PKC'])['AggregateValue']
    error('TransactionCanceledException',ddb.transact_write_items,TransactItems=[{'Put':{'TableName':'records','Item':{'pk':{'S':'a'}},'ConditionExpression':'attribute_not_exists(pk)'}}])
    assert report(cw,owned['PKC'])['AggregateValue']==before
    for action in [cw.delete_insight_rules,cw.disable_insight_rules]:assert action(RuleNames=[owned['PKC']])['Failures']
    definition=json.dumps({'Schema':{'Name':'CloudWatchLogRule','Version':1},'LogGroupNames':['app'],'LogFormat':'JSON','Contribution':{'Keys':['$.key']},'AggregateOn':'Count'})
    error('InvalidParameterValue',cw.put_insight_rule,RuleName=owned['PKC'],RuleDefinition=definition)
    assert report(cw,owned['PKC'])['AggregateValue']==before


def test_gsi_key_changes_sparse_items_and_capacity_projection(emulator):
    _,endpoint,_=emulator();ddb=client(endpoint);cw=cloudwatch(endpoint)
    ddb.create_table(TableName='records',KeySchema=[{'AttributeName':'pk','KeyType':'HASH'}],AttributeDefinitions=[{'AttributeName':'pk','AttributeType':'S'},{'AttributeName':'group','AttributeType':'S'}],BillingMode='PAY_PER_REQUEST',GlobalSecondaryIndexes=[{'IndexName':'bygroup','KeySchema':[{'AttributeName':'group','KeyType':'HASH'}],'Projection':{'ProjectionType':'ALL'}}])
    enable(ddb,IndexName='bygroup');owned=rules(ddb,IndexName='bygroup')
    ddb.put_item(TableName='records',Item={'pk':{'S':'sparse'}})
    assert report(cw,owned['PKC'])['Contributors']==[]
    ddb.put_item(TableName='records',Item={'pk':{'S':'one'},'group':{'S':'old'}})
    ddb.update_item(TableName='records',Key={'pk':{'S':'one'}},UpdateExpression='SET #g=:g',ExpressionAttributeNames={'#g':'group'},ExpressionAttributeValues={':g':{'S':'new'}})
    assert {r['Keys'][0]:r['ApproximateAggregateValue'] for r in report(cw,owned['PKC'])['Contributors']}=={'old':6,'new':3}
    ddb.update_item(TableName='records',Key={'pk':{'S':'one'}},UpdateExpression='SET #g=:g',ExpressionAttributeNames={'#g':'group'},ExpressionAttributeValues={':g':{'S':'new'}})
    assert report(cw,owned['PKC'])['AggregateValue']==9
    ddb.delete_item(TableName='records',Key={'pk':{'S':'one'}})
    assert report(cw,owned['PKC'])['AggregateValue']==12


def test_provider_rules_ignore_log_ingestion_and_support_metric_math(emulator):
    import requests
    _,endpoint,_=emulator();ddb=client(endpoint);cw=cloudwatch(endpoint);table(ddb);enable(ddb);owned=rules(ddb)
    if 'logs' not in requests.get(endpoint+'/health',timeout=5).json()['services']:pytest.skip('Requires Logs feature')
    logs=boto3.client('logs',endpoint_url=endpoint,aws_access_key_id='test',aws_secret_access_key='test',region_name='us-east-1')
    logs.create_log_group(logGroupName='app');logs.create_log_stream(logGroupName='app',logStreamName='events')
    logs.put_log_events(logGroupName='app',logStreamName='events',logEvents=[{'timestamp':int(datetime.now(timezone.utc).timestamp()*1000),'message':json.dumps({'pk':'log-only','ConsumedThroughputUnits':999})}])
    assert report(cw,owned['PKC'])['Contributors']==[]
    ddb.put_item(TableName='records',Item={'pk':{'S':'real'}})
    now=datetime.now(timezone.utc)
    result=cw.get_metric_data(StartTime=now-timedelta(minutes=5),EndTime=now+timedelta(minutes=1),MetricDataQueries=[{'Id':'hot','Expression':f'INSIGHT_RULE_METRIC("{owned["PKC"]}", "MaxContributorValue")','Period':60}])
    assert result['MetricDataResults'][0]['Values']==[3]
    before=report(cw,owned['PKC'])['AggregateValue']
    error('TransactionCanceledException',ddb.transact_write_items,TransactItems=[{'Put':{'TableName':'records','Item':{'pk':{'S':'rolled-back'}}}},{'Put':{'TableName':'records','Item':{'pk':{'S':'real'}},'ConditionExpression':'attribute_not_exists(pk)'}}])
    assert report(cw,owned['PKC'])['AggregateValue']==before


def test_insight_validation_long_names_and_atomic_rule_quota(emulator):
    _,endpoint,state=emulator();ddb=client(endpoint);cw=cloudwatch(endpoint);table(ddb)
    error('ValidationException',enable,ddb=ddb,ContributorInsightsMode='UNKNOWN')
    error('ResourceNotFoundException',enable,ddb=ddb,IndexName='absent')
    long='t'*255;table(ddb,name=long)
    ddb.update_contributor_insights(TableName=long,ContributorInsightsAction='ENABLE')
    names=ddb.describe_contributor_insights(TableName=long)['ContributorInsightsRuleList']
    assert len(names)==2 and all(len(v)<=128 for v in names)
    ddb.delete_table(TableName=long)
    # Admission must roll back partial provider-rule creation when quota is hit.
    definition=json.dumps({'Schema':{'Name':'CloudWatchLogRule','Version':1},'LogGroupNames':['app'],'LogFormat':'JSON','Contribution':{'Keys':['$.key']},'AggregateOn':'Count'})
    for i in range(99):cw.put_insight_rule(RuleName=f'occupied-{i}',RuleDefinition=definition)
    error('LimitExceededException',enable,ddb=ddb)
    assert len(cw.describe_insight_rules()['InsightRules'])==99
    assert ddb.describe_contributor_insights(TableName='records')['ContributorInsightsStatus']=='DISABLED'
