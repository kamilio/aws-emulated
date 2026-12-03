"""Bound shared native log delivery by AWS batch limits, not by viewer request rate."""
import json
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests

from test_discovered_logs import services, until, events, pending
from test_service_discovery import publish
from test_sns import client


@pytest.fixture
def delivery(services, tmp_path):
    _, target, _ = services('logs')
    source, _, database = services('cloudfront', discovery=False)
    source.kill(); source.wait(timeout=10)
    seen = []; pause = threading.Event(); arrived = threading.Event(); release = threading.Event()
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            data = self.rfile.read(int(self.headers['Content-Length']))
            action = self.headers['X-Amz-Target']
            response = requests.post(target,headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length']},data=data,timeout=5)
            if action.endswith('.PutLogEvents'):
                seen.append((json.loads(data), response.status_code))
                if pause.is_set():
                    pause.clear(); arrived.set(); release.wait(timeout=4)
            self.send_response(response.status_code)
            for key,value in response.headers.items():
                if key.lower() not in ['transfer-encoding','content-length','connection']: self.send_header(key,value)
            self.send_header('Content-Length',str(len(response.content))); self.end_headers()
            self.wfile.write(response.content)
        def log_message(self, *args): pass
    server = ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread = threading.Thread(target=server.serve_forever,daemon=True); thread.start()
    def seed(batches, *, group='batched', flags=(1,0), available=0):
        with sqlite3.connect(database) as db:
            for batch in batches:
                db.execute('INSERT INTO native_log_deliveries(account,region,log_group,log_stream,events,recreate_destination,create_stream,available) VALUES(?,?,?,?,?,?,?,?)',
                    ['000000000000','us-east-1',group,'access',json.dumps(batch),*flags,available])
    def start():
        services.endpoints['logs'] = f'http://127.0.0.1:{server.server_port}'
        publish(tmp_path,services.endpoints)
        services('cloudfront')
    try: yield seed,start,seen,database,client(target,'logs'),pause,arrived,release
    finally:
        release.set(); services.stop(); server.shutdown(); server.server_close(); thread.join(timeout=5)


def event(message, timestamp=None):
    return {'message':message,'timestamp':timestamp if timestamp is not None else int(time.time()*1000)-1000}


def test_many_small_batches_use_bounded_bulk_delivery(delivery):
    seed,start,seen,database,logs,*_ = delivery
    timestamp = int(time.time()*1000)-1000
    seed([[event(str(n),timestamp)] for n in range(300)])
    start(); until(lambda: pending(database) == 0)
    assert [len(body['logEvents']) for body,status in seen] == [300]
    assert all(status == 200 for _,status in seen)
    assert [row['message'] for row in events(logs,'batched')] == [str(n) for n in range(300)]


@pytest.mark.parametrize('limit', ['count','bytes','time','flags'])
def test_batch_limits_and_destination_flags(delivery, limit):
    seed,start,seen,database,logs,*_ = delivery
    now = int(time.time()*1000)-1000
    if limit == 'count':
        seed([[event(str(n),now) for n in range(6000)], [event(str(n+6000),now) for n in range(6000)]])
    elif limit == 'bytes': seed([[event('🦀'*150000,now)], [event('b'*600000,now)]])
    elif limit == 'time': seed([[event('older',now-2*86400000)], [event('newer',now)]])
    else:
        seed([[event('automatic',now)]]); seed([[event('explicit',now)]],flags=(0,0))
    start(); until(lambda: pending(database) == 0)
    assert len(seen) == 2 and all(status == 200 for _,status in seen)
    for body,_ in seen:
        batch = body['logEvents']
        assert len(batch) <= 10000
        assert sum(len(e['message'].encode())+26 for e in batch) <= 1048576
        assert max(e['timestamp'] for e in batch)-min(e['timestamp'] for e in batch) <= 86400000
    assert len(events(logs,'batched')) == (12000 if limit == 'count' else 2)


def test_sort_and_future_batch_do_not_poison_prior_capture(delivery):
    seed,start,seen,database,logs,*_ = delivery
    now = int(time.time()*1000)-1000
    seed([[event('second',now)], [event('first',now-1)], [event('future',now+3*3600000)]])
    start(); until(lambda: len(seen) >= 2)
    assert [e['message'] for e in seen[0][0]['logEvents']] == ['first','second']
    assert [e['message'] for e in events(logs,'batched')] == ['first','second']
    def retried():
        with sqlite3.connect(database) as db:
            row = db.execute('SELECT events,attempts FROM native_log_deliveries').fetchone()
            return row and json.loads(row[0])[0]['message'] == 'future' and row[1] >= 1
    until(retried)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE native_log_deliveries SET events=?,available=0',[json.dumps([event('future',now)])])
    until(lambda: pending(database) == 0)
    assert len(events(logs,'batched')) == 3


def test_delayed_batch_preserves_stream_order_without_blocking_other_streams(delivery):
    seed,start,seen,database,logs,*_ = delivery
    seed([[event('first')]])
    seed([[event('delayed')]],available=int(time.time()*1000)+60000)
    seed([[event('last')]])
    seed([[event('independent')]],group='another')
    start(); until(lambda: len(seen) == 2)
    assert [e['message'] for e in events(logs,'batched')] == ['first']
    assert [e['message'] for e in events(logs,'another')] == ['independent']
    with sqlite3.connect(database) as db: db.execute('UPDATE native_log_deliveries SET available=0')
    until(lambda: pending(database) == 0)
    assert [e['message'] for e in events(logs,'batched')] == ['first','delayed','last']


def test_append_retarget_and_atomic_acknowledgements(delivery):
    seed,start,seen,database,logs,pause,arrived,release = delivery
    seed([[event('first')], [event('second')]])
    pause.set(); start(); assert arrived.wait(timeout=5)
    # The downstream accepted both. Neither an appended row nor a retargeted row
    # may be removed by acknowledgement of that earlier snapshot.
    seed([[event('appended')]])
    with sqlite3.connect(database) as db:
        db.execute("UPDATE native_log_deliveries SET log_group='retargeted' WHERE id=2")
        db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON native_log_deliveries WHEN OLD.id=1 BEGIN SELECT RAISE(FAIL,'failed ack'); END")
    release.set(); until(lambda: len(seen) >= 2)
    assert pending(database) >= 2
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_ack')
    until(lambda: pending(database) == 0)
    assert [e['message'] for e in events(logs,'retargeted')] == ['second']
    assert [e['message'] for e in events(logs,'batched')].count('appended') >= 1
    assert all(status == 200 for _,status in seen)


def test_ack_failure_rolls_back_every_row_in_coalesced_batch(delivery):
    seed,start,seen,database,logs,*_ = delivery
    seed([[event('first')],[event('second')]])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON native_log_deliveries WHEN OLD.id=2 BEGIN SELECT RAISE(FAIL,'failed second ack'); END")
    start(); until(lambda: len(seen) >= 2)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT id FROM native_log_deliveries ORDER BY id').fetchall() == [(1,),(2,)]
        db.execute('DROP TRIGGER fail_ack')
    until(lambda: pending(database) == 0)
    messages = [e['message'] for e in events(logs,'batched')]
    assert messages.count('first') == messages.count('second') >= 2
