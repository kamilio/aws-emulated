"""Snapshot-backed CWLI exact and IPv4/IPv6 CIDR enrichment."""
import json
import sqlite3

import pytest

from test_logs import client, setup
from test_logs_insights import put, start, wait, rows


def table(api, name, csv):
    return api.create_lookup_table(lookupTableName=name, tableBody=csv)['lookupTableArn']


def execute(api, group, query):
    return rows(wait(api, start(api, group, query)))


def test_lookup_composite_alias_output_modes_and_pipeline_order(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    table(api,'services','ip,port,owner,zone\n10.0.0.1,80,A,one\n10.0.0.1,443,B,two\n10.0.0.1,80,duplicate,ignored\n')
    put(api,name,[{'seq':1,'src':'10.0.0.1','port':80,'owner':'original'},
                  {'seq':2,'src':'10.0.0.1','port':443,'owner':''},
                  {'seq':3,'src':'missing','port':80,'owner':'unmatched'}])
    query='fields seq, owner|lookup services ip as src, port OUTPUT owner, zone | sort seq asc'
    result=execute(api,name,query)
    assert [(v['owner'],v['zone']) for v in result]==[('A','one'),('B','two'),('','')]
    result=execute(api,name,query.replace('OUTPUT','OUTPUTNEW'))
    assert [v['owner'] for v in result]==['original','B','unmatched']
    before=execute(api,name,'fields seq | filter owner = "original" | lookup services ip as src, port OUTPUT owner')
    after=execute(api,name,'fields seq | lookup services ip as src, port OUTPUT owner | filter owner = "original"')
    assert len(before)==1 and before[0]['owner']=='A' and after==[]
    assert execute(api,name,'lookup services ip as src, port OUTPUT zone | filter ispresent(zone) | stats count(*) by zone')==[{'count(*)':'1','zone':'one'},{'count(*)':'1','zone':'two'}]


def test_cidrlookup_ipv4_ipv6_longest_prefix_alias_and_invalid_ip(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    table(api,'networks','network,owner\n0.0.0.0/0,default\n10.0.0.0/8,broad\n10.1.0.0/16,narrow\n2001:db8::/32,v6\n2001:db8:1::/48,v6narrow\n')
    put(api,name,[{'seq':i,'ip':ip} for i,ip in enumerate(['10.1.2.3','10.2.3.4','8.8.8.8','2001:db8:1::1','2001:db8:2::1','bad'])])
    result=execute(api,name,'fields seq | cidrlookup networks ip AS network OUTPUT owner AS networkOwner | sort seq asc')
    assert [r['networkOwner'] for r in result]==['narrow','broad','default','v6narrow','v6','']
    table(api,'same_name','ip,owner\n192.0.2.0/24,exact\n')
    put(api,name,[{'ip':'192.0.2.4'}])
    assert len(execute(api,name,'cidrlookup same_name ip OUTPUT owner | filter owner = "exact"'))==1


def test_lookup_snapshot_restart_update_delete_and_cleanup(emulator,name):
    process,endpoint,database=emulator();api=client(endpoint);setup(api,name)
    arn=table(api,'users','id,label\n1,original\n');put(api,name,[{'id':'1'}])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER pause_lookup BEFORE UPDATE OF status ON logs_queries WHEN NEW.status='Running' BEGIN SELECT RAISE(ABORT,'pause'); END")
    query=start(api,name,'lookup users id OUTPUT label')
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM logs_query_lookups WHERE query_id=?',(query,)).fetchone()[0]==1
    api.update_lookup_table(lookupTableArn=arn,tableBody='id,label\n1,new\n')
    api.delete_lookup_table(lookupTableArn=arn)
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER pause_lookup')
    emulator()
    assert rows(wait(api,query))[0]['label']=='original'
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM logs_query_lookups').fetchone()[0]==0
    table(api,'users','id,label\n1,new\n')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER pause_lookup BEFORE UPDATE OF status ON logs_queries WHEN NEW.status='Running' BEGIN SELECT RAISE(ABORT,'pause'); END")
    query=start(api,name,'lookup users id OUTPUT label');api.stop_query(queryId=query)
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM logs_query_lookups').fetchone()[0]==0


def test_lookup_large_table_indexes_and_shared_snapshot(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint);setup(api,name)
    table(api,'large','id,value\n'+''.join(f'{i},value{i}\n' for i in range(100001)))
    put(api,name,[{'id':str(i)} for i in [0,50000,100000]])
    result=execute(api,name,'fields id | lookup large id OUTPUT value | lookup large id OUTPUT value AS second | sort id asc')
    assert {v['id']:v['value'] for v in result}=={str(i):f'value{i}' for i in [0,50000,100000]}
    assert all(v['second']==v['value'] for v in result)
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM logs_query_lookups').fetchone()[0]==0


def test_lookup_nested_alias_preserves_generated_fields(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    table(api,'users','id,label\n1,new\n')
    message={'id':'1','profile':{'label':'old'},'@message':'forged','@ptr':'forged','@timestamp':'forged'}
    put(api,name,[message])
    result=execute(api,name,'fields @message, @timestamp, profile.label | lookup users id OUTPUT label AS profile.label')[0]
    assert json.loads(result['@message'])==message and result['@ptr']!='forged' and result['@timestamp']!='forged'
    assert result['profile.label']=='new'


@pytest.mark.parametrize('query', ['lookup users absent OUTPUT label','lookup users id OUTPUT absent', 'lookup users id OUTPUT label | stats count(*) | lookup users id OUTPUT label', 'limit 1 | lookup users id OUTPUT label', 'lookup users id OUTPUT label AS @message', 'cidrlookup users id OUTPUT label'])
def test_lookup_errors_are_failed_queries_and_release_snapshot(emulator,name,query):
    _,endpoint,database=emulator();api=client(endpoint);setup(api,name)
    table(api,'users','id,label\n1,one\n');put(api,name,[{'id':'1'}])
    identifier=start(api,name,query)
    wait(api,identifier,'Failed')
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM logs_query_lookups').fetchone()[0]==0
