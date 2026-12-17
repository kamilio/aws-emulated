import json
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError

from test_sns import client as service
from test_xray import client, error, put, segment, summaries, window
from test_xray_indexing import update


def test_destination_logs_retrieval_graph_scope_and_restart(emulator):
    process, endpoint, database = emulator()
    api, logs = client(endpoint), service(endpoint, 'logs')
    assert api.get_trace_segment_destination()['Destination'] == 'XRay'
    changed = api.update_trace_segment_destination(Destination='CloudWatchLogs')
    assert changed['Destination'] == 'CloudWatchLogs' and changed['Status'] == 'ACTIVE'
    update(api, 0)
    docs = [segment('orders') for _ in range(7)]
    child = segment('inventory', trace_id=docs[0]['trace_id'], parent_id=docs[0]['id'])
    assert put(api, *docs, child) == []
    ids = [doc['trace_id'] for doc in docs]
    assert summaries(api, **window()) == []
    assert api.batch_get_traces(TraceIds=ids[:5])['Traces'] == []
    events = logs.filter_log_events(logGroupName='aws/spans')['events']
    assert {json.loads(e['message'])['id'] for e in events} == {d['id'] for d in docs + [child]}
    job = api.start_trace_retrieval(TraceIds=ids, **window())['RetrievalToken']
    other = client(endpoint, region='eu-west-1')
    assert other.get_trace_segment_destination()['Destination'] == 'XRay'
    error('ResourceNotFoundException', other.list_retrieved_traces, RetrievalToken=job)
    error('ResourceNotFoundException', client(endpoint, '111111111111').get_retrieved_traces_graph,
          RetrievalToken=job)
    process.kill()
    process.wait(timeout=15)
    emulator()
    assert api.get_trace_segment_destination()['Destination'] == 'CloudWatchLogs'
    first = api.list_retrieved_traces(RetrievalToken=job, TraceFormat='XRAY')
    assert first['RetrievalStatus'] == 'COMPLETE' and len(first['Traces']) == 5
    second = api.list_retrieved_traces(RetrievalToken=job, NextToken=first['NextToken'])
    assert 'NextToken' not in second
    found = {t['Id']: t for t in first['Traces'] + second['Traces']}
    assert set(found) == set(ids)
    assert {json.loads(s['Document'])['name'] for s in found[ids[0]]['Spans']} == {'orders', 'inventory'}
    graph = api.get_retrieved_traces_graph(RetrievalToken=job)
    assert {s['Service']['Name'] for s in graph['Services']} == {'orders', 'inventory'}
    update(api, 100)
    indexed = segment('indexed')
    assert put(api, indexed) == []
    assert [t['Id'] for t in summaries(api, **window())] == [indexed['trace_id']]
    api.update_trace_segment_destination(Destination='XRay')
    assert put(api, segment('direct')) == []
    assert len(logs.filter_log_events(logGroupName='aws/spans')['events']) == 9


def test_retrieval_cancel_snapshot_replacement_and_atomic_ingestion(emulator):
    _, endpoint, database = emulator()
    api, logs = client(endpoint), service(endpoint, 'logs')
    api.update_trace_segment_destination(Destination='CloudWatchLogs')
    update(api, 100)
    doc = segment('original')
    args = dict(TraceIds=[doc['trace_id']], **window())
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_span BEFORE INSERT ON logs_events BEGIN SELECT RAISE(ABORT,'fail'); END")
    with pytest.raises(ClientError):
        put(api, doc)
    assert not summaries(api, **window())
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_span')
    assert len(put(api, doc, 'bad-json')) == 1
    token = api.start_trace_retrieval(**args)['RetrievalToken']
    assert put(api, dict(doc, name='updated')) == []
    def names(job):
        traces = api.list_retrieved_traces(RetrievalToken=job)['Traces']
        return [json.loads(span['Document'])['name'] for trace in traces for span in trace['Spans']]
    assert names(token) == ['original']
    assert names(api.start_trace_retrieval(**args)['RetrievalToken']) == ['updated']
    assert names(api.start_trace_retrieval(TraceIds=args['TraceIds'], StartTime=time.time()-60,
                                          EndTime=time.time()-30)['RetrievalToken']) == []
    cancelled = api.start_trace_retrieval(**args)['RetrievalToken']
    api.cancel_trace_retrieval(RetrievalToken=cancelled)
    assert api.list_retrieved_traces(RetrievalToken=cancelled)['RetrievalStatus'] == 'CANCELLED'
    assert api.get_retrieved_traces_graph(RetrievalToken=cancelled)['RetrievalStatus'] == 'CANCELLED'
    error('InvalidRequestException', api.start_trace_retrieval, TraceIds=['invalid'], **window())
    assert len(logs.filter_log_events(logGroupName='aws/spans')['events']) == 2


def test_unindexed_large_batch_retains_exact_trace_membership_until_stream_deletion(emulator):
    _, endpoint, database = emulator()
    api, logs = client(endpoint), service(endpoint, 'logs')
    api.update_trace_segment_destination(Destination='CloudWatchLogs')
    update(api, 0)
    docs = [segment('jobs', metadata={'custom': {'payload': 'a' * 60000}}) for _ in range(20)]
    assert put(api, *docs) == []
    trace = docs[-1]['trace_id']
    token = api.start_trace_retrieval(TraceIds=[trace], **window())['RetrievalToken']
    results = api.list_retrieved_traces(RetrievalToken=token)['Traces']
    assert len(results) == 1 and json.loads(results[0]['Spans'][0]['Document']) == docs[-1]
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM xray_span_events').fetchone() == (20,)
    logs.delete_log_stream(logGroupName='aws/spans', logStreamName='xray')
    assert api.list_retrieved_traces(RetrievalToken=token)['Traces'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM xray_span_events').fetchone() == (0,)
    assert put(api, docs[-1]) == []
    assert api.list_retrieved_traces(RetrievalToken=token)['Traces'] == []
    fresh = api.start_trace_retrieval(TraceIds=[trace], **window())['RetrievalToken']
    assert api.list_retrieved_traces(RetrievalToken=fresh)['Traces'][0]['Id'] == trace
