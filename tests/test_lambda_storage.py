import os
from pathlib import Path

import requests

from test_lambda_native import native, native_create, directories
from test_lambda_runtime import invoke


SOURCE='''import os,tempfile
from pathlib import Path
def handler(event,context):
 path=Path(tempfile.gettempdir())/'payload'
 previous=path.exists()
 if event.get('write'):
  with path.open('wb') as output:
   chunk=b'x'*(1024*1024)
   for _ in range(600): output.write(chunk)
  with path.open('rb') as source:
   source.seek(599*1024*1024)
   assert source.read(1024*1024)==chunk
 return {'previous':previous,'size':path.stat().st_size if path.exists() else 0,'path':str(path),'version':context.function_version}
'''


def test_custom_storage_versioning_warm_files_update_and_restart(native,emulator,name):
    process,api,database=native
    created=native_create(api,name,SOURCE,EphemeralStorage={'Size':1024},Publish=True)
    assert created['EphemeralStorage']=={'Size':1024}
    response,first=invoke(api,name,{'write':True})
    assert 'FunctionError' not in response,first
    assert first['size']==600*1024*1024 and not first['previous']
    assert Path(first['path']).is_file()
    assert invoke(api,name)[1]['previous']
    # Published versions use their own temporary directory.
    assert not invoke(api,name,Qualifier='1')[1]['previous']
    assert api.update_function_configuration(FunctionName=name,EphemeralStorage={'Size':10240})['EphemeralStorage']=={'Size':10240}
    assert not Path(first['path']).exists()
    assert not invoke(api,name)[1]['previous']
    assert api.get_function_configuration(FunctionName=name,Qualifier='1')['EphemeralStorage']=={'Size':1024}
    second=api.publish_version(FunctionName=name)
    assert second['EphemeralStorage']=={'Size':10240}
    process.kill();process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_NATIVE_LAMBDA_BINARY'))
    assert api.get_function_configuration(FunctionName=name)['EphemeralStorage']=={'Size':10240}
    assert api.get_function_configuration(FunctionName=name,Qualifier='1')['EphemeralStorage']=={'Size':1024}
    assert not invoke(api,name,Qualifier=second['Version'])[1]['previous']
    api.delete_function(FunctionName=name)
    assert directories(database)==[]


def test_storage_validation_is_atomic(native,name):
    _,api,_=native
    native_create(api,name,SOURCE)
    before=api.get_function_configuration(FunctionName=name)
    for storage in [None,[],{}, {'Size':511},{'Size':10241},{'Size':512.5},{'Size':'1024'},{'Size':True}]:
        response=requests.put(api.meta.endpoint_url+'/2015-03-31/functions/'+name+'/configuration',json={'EphemeralStorage':storage,'Description':'must not persist'},timeout=5)
        assert response.status_code==400,response.text
        assert 'InvalidParameterValueException' in response.text
        after=api.get_function_configuration(FunctionName=name)
        assert after['RevisionId']==before['RevisionId']
        assert after['EphemeralStorage']=={'Size':512} and after['Description']==before['Description']
    assert api.update_function_configuration(FunctionName=name,EphemeralStorage={'Size':512})['EphemeralStorage']=={'Size':512}
