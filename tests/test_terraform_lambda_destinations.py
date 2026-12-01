import json
import os
import shutil
import subprocess
import zipfile
from pathlib import Path

import pytest

from test_lambda_async import event
from test_lambda_concurrency import until
from test_lambda_native import native, directories
from test_sns import client,messages


def test_terraform_lambda_destinations_dead_letter_and_recursion_lifecycle(native,emulator,tmp_path):
    process,api,database=native
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/lambda-destinations',work)
    with zipfile.ZipFile(work/'function.zip','w') as archive:
        archive.writestr('app.py',"import os\ndef handler(event,context):\n if event.get('fail'): raise ValueError('requested failure')\n return {'generation':os.environ['GENERATION'],'event':event,'version':context.function_version}\n")
    def run(command,*args):
        result=subprocess.run([terraform,command,'-input=false','-no-color',*args],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():return {key:value['value'] for key,value in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    variables=['-var=endpoint='+api.meta.endpoint_url]
    run('init','-lockfile=readonly')
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    initial=outputs();name=initial['function_name']
    assert api.get_function_configuration(FunctionName=name)['EphemeralStorage']=={'Size':1024}
    sqs=client(api.meta.endpoint_url,'sqs')
    def receive():
        result=messages(sqs,initial['results'],wait=10)
        assert len(result)==1
        return json.loads(result[0]['Body'])
    event(api,name,{'input':'first'},Qualifier='live')
    forwarded=receive()
    assert forwarded['responsePayload']['generation']=='receiver'
    original=forwarded['requestPayload']
    assert original['requestPayload']=={'input':'first'}
    assert original['responsePayload']['generation']=='first'
    assert original['responseContext']['executedVersion']==initial['version']
    event(api,name,{'fail':True},Qualifier='live')
    assert receive()['requestContext']['condition']=='RetriesExhausted'
    for address,key in [('aws_lambda_function_event_invoke_config.source','configuration_id'),('aws_lambda_function_recursion_config.source','function_name')]:
        subprocess.run([terraform,'state','rm',address],cwd=work,check=True,capture_output=True)
        run('import',*variables,address,initial[key])
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=failure_to_bus=true','-var=generation=second','-var=recursive_loop=Allow','-var=temporary_storage=2048']
    run('apply','-auto-approve',*variables)
    assert api.get_function_recursion_config(FunctionName=name)['RecursiveLoop']=='Allow'
    assert api.get_function_configuration(FunctionName=name)['EphemeralStorage']=={'Size':2048}
    assert api.get_function_configuration(FunctionName=name,Qualifier=initial['version'])['EphemeralStorage']=={'Size':1024}
    event(api,name,{'fail':True},Qualifier='live')
    failed=receive()
    assert failed['source']=='lambda' and failed['detail-type']=='Lambda Function Invocation Result - Failure'
    assert failed['detail']['responseContext']['executedVersion']!=initial['version']
    event(api,name,{'input':'second'},Qualifier='live')
    assert receive()['requestPayload']['responsePayload']['generation']=='second'
    # The unqualified function has no OnFailure destination; its legacy DLQ
    # receives the original event, while the alias uses its explicit destination.
    api.put_function_event_invoke_config(FunctionName=name,MaximumRetryAttempts=0)
    event(api,name,{'fail':True,'dead-letter':True})
    dead=messages(sqs,initial['dead'],wait=10);assert len(dead)==1
    assert json.loads(dead[0]['Body'])=={'fail':True,'dead-letter':True}
    assert dead[0]['MessageAttributes']['ErrorMessage']['StringValue']=='requested failure'
    process.kill();process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_NATIVE_LAMBDA_BINARY'))
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    event(api,name,{'fail':True},Qualifier='live')
    assert receive()['detail']['requestPayload']=={'fail':True}
    run('destroy','-auto-approve',*variables)
    assert api.list_functions()['Functions']==[]
    until(lambda:directories(database)==[])
