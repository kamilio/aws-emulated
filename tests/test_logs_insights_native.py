"""Query output captured from an actual Docker-free Lambda invocation."""
import json
import time

from test_lambda_native import native, native_create
from test_lambda_runtime import invoke
from test_logs import client
from test_logs_insights import start, wait, rows


def test_native_lambda_output_is_queryable_after_function_deletion_and_restart(native,emulator,name):
    process,api,_=native
    native_create(api,name,'''import json
def handler(event,context):
 print(json.dumps({'job':event['job'],'level':'INFO','message':'captured native output'}))
 return {'ok':True}
''')
    assert invoke(api,name,{'job':'query-42'})[1]=={'ok':True}
    logs=client(api.meta.endpoint_url);group='/aws/lambda/'+name
    deadline=time.monotonic()+10
    while True:
        groups=logs.describe_log_groups(logGroupNamePrefix=group)['logGroups']
        if groups and logs.filter_log_events(logGroupName=group,filterPattern='{ $.job = "query-42" }')['events']:break
        assert time.monotonic()<deadline;time.sleep(.05)
    identifier=start(logs,group,"fields @message, job, @logStream | filter job='query-42'")
    result=rows(wait(logs,identifier));assert len(result)==1
    assert result[0]['job']=='query-42' and result[0]['@logStream']
    assert json.loads(result[0]['@message'])['message']=='captured native output'
    aggregate=start(logs,group,"filter ispresent(job) | filter message like /captured|missing/ | stats count(*) as total, latest(message) as last by job")
    response=wait(logs,aggregate)
    assert rows(response)==[{'total':'1','last':'captured native output','job':'query-42'}]
    assert response['statistics']['recordsMatched']==1
    api.delete_function(FunctionName=name)
    process.kill();process.wait(timeout=15);emulator()
    assert rows(wait(logs,identifier))==result
    assert rows(wait(logs,aggregate))==rows(response)
    assert wait(logs,aggregate)['statistics']==response['statistics']
    assert logs.get_log_record(logRecordPointer=result[0]['@ptr'])['logRecord']['job']=='query-42'
