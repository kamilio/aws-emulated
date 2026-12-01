import base64
import os
import sqlite3
import sys

import pytest

from test_lambda_native import native,native_create,directories
from test_lambda_runtime import invoke
from test_logs import client as logs_client

pytestmark=pytest.mark.skipif(sys.platform!='linux',reason='Linux sparse-file reclamation')
SOURCE='''import os
def handler(event,context):
 if event.get('emit',True): print('~'*(2*1024*1024+123),end='\\n' if event.get('newline',True) else '',flush=True)
 return {'pid':os.getpid()}
'''


def test_warm_log_file_reclaims_disk_blocks_and_preserves_invocation_tails(native,name):
    _,api,database=native
    native_create(api,name,SOURCE)
    pid=None
    for _ in range(4):
        response,value=invoke(api,name,LogType='Tail')
        assert 'FunctionError' not in response,value
        tail=base64.b64decode(response['LogResult'])
        assert b'~'*32 in tail and b'REPORT RequestId:' in tail and len(tail)<=4096
        assert pid in [None,value['pid']]
        pid=value['pid']
    output=directories(database)[0]/'output.log'
    status=output.stat()
    assert status.st_size>=8*1024*1024
    assert status.st_blocks*512<=1024*1024+8192,status
    # No output in the next invocation must not return bytes from the previous one.
    response,_=invoke(api,name,{'emit':False},LogType='Tail')
    assert b'~' not in base64.b64decode(response['LogResult'])


@pytest.mark.parametrize("newline",[True,False])
def test_log_reclamation_waits_for_committed_delivery_and_survives_restart(native,emulator,name,newline):
    process,api,database=native
    logs=logs_client(api.meta.endpoint_url)
    native_create(api,name,SOURCE)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_log_checkpoint BEFORE UPDATE ON lambda_native_log_sources BEGIN SELECT RAISE(FAIL,'injected checkpoint failure'); END")
    response,_=invoke(api,name,{'newline':newline},LogType='Tail')
    assert b'~'*32 in base64.b64decode(response['LogResult'])
    output=directories(database)[0]/'output.log'
    assert output.stat().st_blocks*512>=2*1024*1024
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_log_checkpoint')
    invoke(api,name,{'emit':False})
    assert output.stat().st_blocks*512<=1024*1024+8192
    # New uncommitted output must survive even after earlier bytes were reclaimed.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_log_checkpoint BEFORE UPDATE ON lambda_native_log_sources BEGIN SELECT RAISE(FAIL,'injected checkpoint failure'); END")
    invoke(api,name,{'newline':newline})
    assert output.stat().st_blocks*512>=2*1024*1024
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_log_checkpoint')
    emulator(executable=os.environ.get('AWS_MOCK_NATIVE_LAMBDA_BINARY'))
    records=[record for page in logs.get_paginator('filter_log_events').paginate(logGroupName='/aws/lambda/'+name) for record in page['events']]
    text=''.join(record['message'] for record in records)
    assert text.count('~')==2*(2*1024*1024+123)
    assert '\x00' not in text
    assert directories(database)==[]
