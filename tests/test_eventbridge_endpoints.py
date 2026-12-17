"""Native endpoint routing, metric health failover, and durable replication."""
import json
import os
import datetime as dt
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_eventbridge import client, rule, event, pending
from test_sns import client as service, queue, messages


def setup(emulator):
    process,url,db=emulator()
    east=client(url);west=client(url,region='us-west-2')
    buses=[{'EventBusArn':api.create_event_bus(Name='global')['EventBusArn']} for api in [east,west]]
    config=dict(Name='global',EventBuses=buses,RoutingConfig={'FailoverConfig':{'Primary':{'HealthCheck':'arn:aws:route53:::healthcheck/local-fixture'},'Secondary':{'Route':'us-west-2'}}},RoleArn='arn:aws:iam::000000000000:role/replication')
    return process,url,db,east,west,config


def test_endpoint_crud_pagination_scope_validation_and_restart(emulator):
    process,url,db,api,other,config=setup(emulator)
    created=api.create_endpoint(**config);assert created['State']=='ACTIVE'
    doc=api.describe_endpoint(Name='global');assert doc['ReplicationConfig']=={'State':'ENABLED'}
    assert doc['CreationTime'].tzinfo and doc['LastModifiedTime']>=doc['CreationTime']
    assert other.describe_endpoint(Name='global',HomeRegion='us-east-1')['EndpointId']==doc['EndpointId']
    with pytest.raises(ClientError,match='ResourceNotFound'):other.describe_endpoint(Name='global')
    with pytest.raises(ClientError,match='ResourceAlreadyExists'):api.create_endpoint(**config)
    with pytest.raises(ClientError):client(url,account='111111111111').describe_endpoint(Name='global')
    for api_region in [api,other]:
        managed=api_region.list_rules(EventBusName='global')['Rules'];assert len(managed)==1 and managed[0]['ManagedBy']=='events.amazonaws.com'
        with pytest.raises(ClientError,match='ManagedRule'):api_region.disable_rule(EventBusName='global',Name=managed[0]['Name'])
    for n in ['other','third']:api.create_endpoint(**dict(config,Name=n,ReplicationConfig={'State':'DISABLED'}))
    page=api.list_endpoints(MaxResults=1);assert len(page['Endpoints'])==1 and page['NextToken']
    assert len(api.list_endpoints(MaxResults=1,NextToken=page['NextToken'])['Endpoints'])==1
    with pytest.raises(ClientError):api.list_endpoints(NamePrefix='other',NextToken=page['NextToken'])
    assert [v['Name'] for v in other.list_endpoints(HomeRegion='us-east-1',NamePrefix='oth')['Endpoints']]==['other']
    before=api.describe_endpoint(Name='global');before.pop('ResponseMetadata')
    for update in [{'ReplicationConfig':{'State':'INVALID'}},{'EventBuses':[config['EventBuses'][0]]},{'RoutingConfig':{'FailoverConfig':{'Primary':{'HealthCheck':'invalid'},'Secondary':{'Route':'us-west-2'}}}},{'Description':'x'*513}]:
        with pytest.raises(ClientError):api.update_endpoint(Name='global',**update)
        after=api.describe_endpoint(Name='global');after.pop('ResponseMetadata');assert after==before
    updated=api.update_endpoint(Name='global',Description='updated',ReplicationConfig={'State':'DISABLED'})
    assert updated['EndpointId']==doc['EndpointId']
    for api_region in [api,other]:assert api_region.list_rules(EventBusName='global')['Rules']==[]
    process.kill();process.wait(timeout=10);emulator()
    assert api.describe_endpoint(Name='global')['Description']=='updated'
    api.delete_endpoint(Name='global')
    with pytest.raises(ClientError):api.describe_endpoint(Name='global')
    with pytest.raises(ClientError):api.delete_endpoint(Name='global')


def sinks(url,apis):
    result=[]
    for api,region in zip(apis,['us-east-1','us-west-2']):
        sqs=service(url,'sqs',region=region);q,arn=queue(sqs,'destination')
        rule(api,'receiver','global');api.put_targets(Rule='receiver',EventBusName='global',Targets=[{'Id':'queue','Arn':arn}])
        result.append((sqs,q))
    return result


def take(sink):
    values=messages(*sink);assert len(values)==1,values
    return json.loads(values[0]['Body'])


def test_endpoint_sdk_routing_replication_direct_publish_and_restart(emulator):
    if os.environ.get('AWS_MOCK_ENDPOINT_HEALTHCHECKS')!='1':pytest.skip('Set AWS_MOCK_ENDPOINT_HEALTHCHECKS=1 for native Route53/CloudWatch')
    process,url,db,east,west,config=setup(emulator)
    configure_health(url,config);east.create_endpoint(**config)
    endpoint=east.describe_endpoint(Name='global')['EndpointId'];destinations=sinks(url,[east,west])
    result=west.put_events(EndpointId=endpoint,Entries=[{'Source':'application','DetailType':'test','Detail':'{"value":1}','EventBusName':config['EventBuses'][1]['EventBusArn']}])
    assert result['FailedEntryCount']==0,result
    first,replica=[take(sink) for sink in destinations]
    assert replica.pop('resources')==[east.describe_endpoint(Name='global')['Arn']]
    assert first.pop('resources')==[]
    assert first==replica and first['id']==result['Entries'][0]['EventId'] and first['region']=='us-east-1'
    # Replication rules apply to regional PutEvents too, in both directions.
    direct=event(west,'global')
    first,replica=[take(sink) for sink in destinations]
    assert first.pop('resources')==[east.describe_endpoint(Name='global')['Arn']] and replica.pop('resources')==[]
    assert first==replica and first['id']==direct and first['region']=='us-west-2'
    # Fail actual local handoffs, then restart with durable events pending.
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TRIGGER endpoint_outage BEFORE INSERT ON messages BEGIN SELECT RAISE(ABORT,'temporary handoff failure'); END")
    result=east.put_events(EndpointId=endpoint,Entries=[{'Source':'application','DetailType':'test','Detail':'{}','EventBusName':'global','Resources':['original-resource']}])
    assert result['FailedEntryCount']==0
    pending(db,lambda rows:len(rows)>=2 and all(r[1]>0 for r in rows))
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(db) as conn:
        conn.execute('DROP TRIGGER endpoint_outage');conn.execute('UPDATE eventbridge_deliveries SET available=0')
    emulator()
    assert east.describe_endpoint(Name='global')['EndpointId']==endpoint
    first,replica=[take(sink) for sink in destinations]
    assert first.pop('resources')==['original-resource']
    assert replica.pop('resources')==['original-resource',east.describe_endpoint(Name='global')['Arn']]
    assert first==replica and first['id']==result['Entries'][0]['EventId']
    east.update_endpoint(Name='global',ReplicationConfig={'State':'DISABLED'})
    event(west,'global');assert take(destinations[1])['region']=='us-west-2'
    assert messages(*destinations[0],wait=1)==[]
    for entry in [{'Source':'application','DetailType':'test','Detail':'{}','EventBusName':'other'}]:
        with pytest.raises(ClientError):east.put_events(EndpointId=endpoint,Entries=[entry])
    east.delete_endpoint(Name='global')
    with pytest.raises(ClientError):east.put_events(EndpointId=endpoint,Entries=[{'Source':'application','DetailType':'test','Detail':'{}','EventBusName':'global'}])


def test_replication_ownership_collisions_and_bus_dependencies(emulator):
    _,url,db,east,west,config=setup(emulator);east.create_endpoint(**config)
    with pytest.raises(ClientError,match='sharing a bus'):east.create_endpoint(**dict(config,Name='overlap'))
    doc=east.describe_endpoint(Name='global')
    n=east.list_rules(EventBusName='global')['Rules'][0]['Name']
    east.remove_targets(Rule=n,EventBusName='global',Ids=['replication'],Force=True)
    east.delete_rule(Name=n,EventBusName='global',Force=True)
    rule(east,n,'global')
    with pytest.raises(ClientError,match='user rule'):east.update_endpoint(Name='global',Description='collision')
    assert 'Description' not in east.describe_endpoint(Name='global')
    east.update_endpoint(Name='global',ReplicationConfig={'State':'DISABLED'})
    assert east.describe_rule(Name=n,EventBusName='global')['Name']==n
    east.delete_rule(Name=n,EventBusName='global')
    with pytest.raises(ClientError,match='endpoints referencing'):east.delete_event_bus(Name='global')
    east.delete_endpoint(Name='global');east.delete_event_bus(Name='global')


def configure_health(url,config):
    cloudwatch=service(url,'cloudwatch')
    cloudwatch.put_metric_alarm(AlarmName='endpoint-health',Namespace='EndpointTest',MetricName='Failure',Statistic='Sum',Period=60,EvaluationPeriods=1,Threshold=1,ComparisonOperator='GreaterThanThreshold',TreatMissingData='notBreaching')
    health=service(url,'route53').create_health_check(CallerReference='endpoint-health',HealthCheckConfig={'Type':'CLOUDWATCH_METRIC','AlarmIdentifier':{'Region':'us-east-1','Name':'endpoint-health'},'InsufficientDataHealthStatus':'Healthy'})['HealthCheck']['Id']
    config['RoutingConfig']['FailoverConfig']['Primary']['HealthCheck']='arn:aws:route53:::healthcheck/'+health
    return cloudwatch


def test_native_metric_health_switches_secondary_and_recovers_primary(emulator):
    if os.environ.get('AWS_MOCK_ENDPOINT_HEALTHCHECKS')!='1':pytest.skip('Set AWS_MOCK_ENDPOINT_HEALTHCHECKS=1 for native Route53/CloudWatch')
    _,url,_,east,west,config=setup(emulator)
    cloudwatch=configure_health(url,config)
    config['ReplicationConfig']={'State':'DISABLED'}
    east.create_endpoint(**config);endpoint=east.describe_endpoint(Name='global')['EndpointId']
    destinations=sinks(url,[east,west])
    def publish(expected):
        result=west.put_events(EndpointId=endpoint,Entries=[{'Source':'application','DetailType':'test','Detail':'{}','EventBusName':'global'}]);assert result['FailedEntryCount']==0
        assert take(destinations[expected])['region']==['us-east-1','us-west-2'][expected]
        assert messages(*destinations[1-expected],wait=1)==[]
    publish(0)
    at=dt.datetime.fromtimestamp((int(time.time())//60-1)*60,dt.timezone.utc)
    cloudwatch.put_metric_data(Namespace='EndpointTest',MetricData=[{'MetricName':'Failure','Timestamp':at,'Value':2}])
    publish(1)
    cloudwatch.put_metric_data(Namespace='EndpointTest',MetricData=[{'MetricName':'Failure','Timestamp':at,'Value':-2}])
    publish(0)


def test_endpoint_publish_without_native_route53_is_explicit(emulator):
    standalone=os.environ.get('AWS_MOCK_EVENTBRIDGE_ONLY_BINARY')
    if not standalone:pytest.skip('Set AWS_MOCK_EVENTBRIDGE_ONLY_BINARY')
    process,url,db,east,west,config=setup(emulator);east.create_endpoint(**config)
    endpoint=east.describe_endpoint(Name='global')['EndpointId']
    process.kill();process.wait(timeout=10);emulator(executable=standalone)
    with pytest.raises(ClientError,match='Route 53'):
        east.put_events(EndpointId=endpoint,Entries=[{'Source':'application','DetailType':'test','Detail':'{}','EventBusName':'global'}])
