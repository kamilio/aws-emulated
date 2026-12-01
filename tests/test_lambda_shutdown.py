import concurrent.futures
import json
import sqlite3

import pytest

from test_lambda_concurrency import ready, until
from test_lambda_native import native, native_create, directories, gone
from test_lambda_runtime import invoke


@pytest.mark.parametrize('phase',['init','invoke','provisioned'])
def test_shutdown_interrupts_active_runtime_and_reaps_children(native,name,tmp_path,phase):
    process,api,database=native
    entered=tmp_path/'entered'
    release=tmp_path/'release'
    source='''import json,os,subprocess,time
child=subprocess.Popen(['sleep','60'])
def wait():
 print('shutdown-in-progress-'+os.environ['PHASE'],flush=True)
 with open(os.environ['ENTERED'],'w') as output: json.dump([os.getpid(),child.pid],output)
 while not os.path.exists(os.environ['RELEASE']): time.sleep(.01)
if os.environ['PHASE']=='init': wait()
def handler(event,context):
 if os.environ['PHASE']!='init': wait()
 return 1
'''
    native_create(api,name,source,Environment={'Variables':{'ENTERED':str(entered),'RELEASE':str(release),'PHASE':phase}})
    api.update_function_configuration(FunctionName=name,Timeout=30)
    options={}
    if phase=='provisioned':
        version=api.publish_version(FunctionName=name)['Version']
        api.put_provisioned_concurrency_config(FunctionName=name,Qualifier=version,ProvisionedConcurrentExecutions=1)
        ready(api,name,version)
        options={'Qualifier':version}
    with concurrent.futures.ThreadPoolExecutor() as pool:
        call=pool.submit(invoke,api,name,**options)
        try:
            until(lambda:entered.exists() and entered.stat().st_size>0)
            pids=json.loads(entered.read_text())
            process.terminate()
            process.wait(timeout=9)
        finally:
            release.touch()
            # Closing the server can either deliver a service error or close HTTP.
            try:call.result(timeout=10)
            except Exception:pass
    assert process.returncode==0
    for pid in pids:gone(pid)
    assert directories(database)==[]
    with sqlite3.connect(database) as db:
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='logs_events'").fetchone():
            messages=''.join(row[0] for row in db.execute('SELECT message FROM logs_events'))
            assert 'shutdown-in-progress-'+phase in messages
