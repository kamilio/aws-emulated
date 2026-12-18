"""Scheduled query lookup destinations replace table data atomically and independently."""
import csv
import io
import json
import time

from test_logs import client, setup
from test_logs_insights import put, execute
from test_logs_scheduled_delivery import create, destination, history, query_role, service, trigger

ROLE = 'arn:aws:iam::000000000000:role/delivery'


def config(table, **kwargs):
    return {'lookupTableConfiguration': {'tableName': table, 'roleArn': ROLE, **kwargs}}


def rows(api, arn):
    return list(csv.DictReader(io.StringIO(api.get_lookup_table(lookupTableArn=arn)['tableBody'])))


def update(api, arn, name, destinations, query='fields text | sort text asc'):
    api.update_scheduled_query(identifier=arn, queryLanguage='CWLI', queryString=query,
        scheduleExpression='cron(0 0 1 1 ? 2199)', executionRoleArn=query_role(api),
        logGroupIdentifiers=[name], destinationConfiguration=destinations)


def next_history(api, arn, previous):
    deadline=time.monotonic()+20
    while time.monotonic()<deadline:
        result=history(api,arn)
        if result['queryId'] != previous:
            return result
        time.sleep(.05)
    raise AssertionError(result)


def test_scheduled_lookup_creates_replaces_and_tags_only_once(emulator,name):
    process,endpoint,database=emulator();api=client(endpoint)
    setup(api,name);put(api,name,[{'text':'beta'},{'text':'alpha'}])
    table=name.replace('-','_')
    destinations=config(table,description='scheduled reference',tags={'owner':'initial'})
    arn=create(api,name,destinations);trigger(database)
    run=history(api,arn)
    assert run['executionStatus']=='Complete'
    delivered=run['destinations'][0]
    assert delivered['destinationType']=='LOOKUP_TABLE' and delivered['status']=='COMPLETE',run
    assert delivered['destinationIdentifier']==table
    table_arn=delivered['processedIdentifier']
    assert rows(api,table_arn)==[{'text':'alpha'},{'text':'beta'}]
    assert api.get_lookup_table(lookupTableArn=table_arn)['description']=='scheduled reference'
    assert api.list_tags_for_resource(resourceArn=table_arn)['tags']=={'owner':'initial'}
    # Enrichment uses the same stored table, with standard query execution.
    assert [row['text'] for row in execute(api,name,f'fields text | lookup {table} text OUTPUT text | sort text asc')]==['alpha','beta']
    destinations['lookupTableConfiguration']['tags']={'owner':'replacement'}
    destinations['lookupTableConfiguration']['description']='refreshed reference'
    update(api,arn,name,destinations,"fields text | filter text = 'beta'")
    trigger(database);second=next_history(api,arn,run['queryId'])
    assert second['destinations'][0]['status']=='COMPLETE'
    assert rows(api,table_arn)==[{'text':'beta'}]
    assert api.get_lookup_table(lookupTableArn=table_arn)['description']=='refreshed reference'
    assert api.list_tags_for_resource(resourceArn=table_arn)['tags']=={'owner':'initial'}
    # Completed delivery does not overwrite subsequent manual edits after restart.
    api.update_lookup_table(lookupTableArn=table_arn,tableBody='text\nmanual\n')
    api.update_scheduled_query(identifier=arn,queryLanguage='CWLI',queryString='fields text',
        scheduleExpression='cron(* * * * ? *)',executionRoleArn=query_role(api),state='DISABLED')
    process.kill();process.wait(timeout=10);emulator()
    assert rows(api,table_arn)==[{'text':'manual'}]


def test_scheduled_lookup_s3_destinations_isolate_failure(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint);s3=service(endpoint,'s3')
    setup(api,name);put(api,name,[{'text':'current'}])
    table=name.replace('-','_')
    destinations={**destination(name),**config(table)}
    arn=create(api,name,destinations);trigger(database)
    run=history(api,arn)
    assert run['executionStatus']=='Complete'
    results={item['destinationType']:item for item in run['destinations']}
    assert results['S3']['status']=='FAILED'
    assert results['LOOKUP_TABLE']['status']=='COMPLETE'
    table_arn=results['LOOKUP_TABLE']['processedIdentifier']
    assert rows(api,table_arn)==[{'text':'current'}]
    s3.create_bucket(Bucket=name)
    trigger(database);both=next_history(api,arn,run['queryId'])
    assert {item['destinationType']:item['status'] for item in both['destinations']}=={'S3':'COMPLETE','LOOKUP_TABLE':'COMPLETE'}
    # Empty query results have no CSV headers, so lookup replacement fails while S3 writes [].
    query="fields text | filter text = 'absent'"
    update(api,arn,name,destinations,query);trigger(database)
    second=next_history(api,arn,both['queryId'])
    results={item['destinationType']:item for item in second['destinations']}
    assert results['S3']['status']=='COMPLETE',second
    assert results['LOOKUP_TABLE']['status']=='FAILED',second
    assert rows(api,table_arn)==[{'text':'current'}]
    objects=s3.list_objects_v2(Bucket=name)['Contents']
    assert len(objects)==2
    bodies=[json.loads(s3.get_object(Bucket=name,Key=obj['Key'])['Body'].read()) for obj in objects]
    assert [] in bodies and [{'text':'current'}] in bodies
