import concurrent.futures
import os
from pathlib import Path

from test_lambda_concurrency import ready, until
from test_lambda_native import native, native_create, directories, gone
from test_lambda_runtime import invoke


def test_idle_limit_is_shared_by_function_versions_and_excludes_busy_runtimes(native,name,tmp_path):
    process,api,database=native
    # Floci's per-function default is max(4, available CPUs). Give this isolated
    # emulator one CPU so the real six-process test exercises the four-slot cap.
    cpu=min(os.sched_getaffinity(process.pid))
    for task in Path(f'/proc/{process.pid}/task').iterdir():
        os.sched_setaffinity(int(task.name),{cpu})
    release=tmp_path/'release'
    entered=tmp_path/'entered';entered.mkdir()
    source='''import os,time
def handler(event,context):
 if event.get('hold'):
  open(os.path.join(os.environ['ENTERED'],str(os.getpid())),'w').close()
  while not os.path.exists(os.environ['RELEASE']): time.sleep(.01)
 return os.getpid()
'''
    native_create(api,name,source,Environment={'Variables':{'ENTERED':str(entered),'RELEASE':str(release)}})
    api.update_function_configuration(FunctionName=name,Timeout=30)
    version=api.publish_version(FunctionName=name)['Version']
    warm=name+'-initializing'
    warm_release=tmp_path/'warm-release'
    warm_entered=tmp_path/'warm-entered'
    native_create(api,warm,"import os,time\nopen(os.environ['ENTERED'],'w').close()\nwhile not os.path.exists(os.environ['RELEASE']): time.sleep(.01)\ndef handler(event,context): return 1",Publish=True,Environment={'Variables':{'ENTERED':str(warm_entered),'RELEASE':str(warm_release)}})
    api.put_provisioned_concurrency_config(FunctionName=warm,Qualifier='1',ProvisionedConcurrentExecutions=1)
    until(warm_entered.exists)
    with concurrent.futures.ThreadPoolExecutor() as pool:
        calls=[pool.submit(invoke,api,name,{'hold':True},Qualifier=version if i%2 else '$LATEST') for i in range(6)]
        try:
            until(lambda:len(list(entered.iterdir()))==6)
            assert len(directories(database))==7
            assert not any(call.done() for call in calls)
        finally:
            release.touch()
        pids=[call.result(timeout=10)[1] for call in calls]
    try:
        until(lambda:len(directories(database))==5)
        assert api.get_provisioned_concurrency_config(FunctionName=warm,Qualifier='1')['Status']=='IN_PROGRESS'
    finally:
        warm_release.touch()
    ready(api,warm,'1')
    assert len(set(pids))==6
    assert invoke(api,name)[1] in pids
    api.delete_function(FunctionName=name)
    for pid in pids:gone(pid)
    api.delete_function(FunctionName=warm)
    assert directories(database)==[]


def test_global_idle_limit_evicts_least_recently_used_and_keeps_provisioned(native,name):
    _,api,database=native
    source='import os\ndef handler(event,context): return os.getpid()'
    warm=name+'-warm'
    native_create(api,warm,source,Publish=True)
    api.put_provisioned_concurrency_config(FunctionName=warm,Qualifier='1',ProvisionedConcurrentExecutions=2)
    ready(api,warm,'1',2)
    warm_pid=invoke(api,warm,Qualifier='1')[1]
    pids=[]
    for index in range(128):
        function=name+f'-{index}'
        native_create(api,function,source)
        pids.append(invoke(api,function)[1])
    assert len(directories(database))==130
    assert invoke(api,name+'-0')[1]==pids[0]
    native_create(api,name+'-128',source)
    pids.append(invoke(api,name+'-128')[1])
    until(lambda:len(directories(database))==130)
    gone(pids[1])
    assert invoke(api,name+'-0')[1]==pids[0]
    assert invoke(api,warm,Qualifier='1')[1]==warm_pid
    assert ready(api,warm,'1',2)['AvailableProvisionedConcurrentExecutions']==2
    for index in range(129):api.delete_function(FunctionName=name+f'-{index}')
    api.delete_function(FunctionName=warm)
    assert directories(database)==[]
