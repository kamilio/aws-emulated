"""Java and other streaming ZIP writers leave sizes in data descriptors."""
import io
import struct
import zipfile

import pytest
from botocore.exceptions import ClientError
from test_lambda_native import native
from test_lambda_runtime import invoke


def streaming_zip(path, contents):
    class Stream(io.BytesIO):
        def seek(self, *args): raise io.UnsupportedOperation('streaming writer')
    output=Stream()
    with zipfile.ZipFile(output,'w',zipfile.ZIP_DEFLATED) as archive:archive.writestr(path,contents)
    data=output.getvalue()
    assert struct.unpack_from('<H',data,6)[0]&8
    return data


def test_streaming_function_and_layer_archives_invoke_and_restart(native,emulator,name):
    process,api,_=native
    layer=api.publish_layer_version(LayerName=name,Content={'ZipFile':streaming_zip('python/shared.py','VALUE="streamed-layer"')})
    code=streaming_zip('app.py','import shared\ndef handler(event, context): return shared.VALUE\n')
    api.create_function(FunctionName=name,Runtime='python3.12',Handler='app.handler',Role='arn:aws:iam::000000000000:role/test',Code={'ZipFile':code},Layers=[layer['LayerVersionArn']])
    response,value=invoke(api,name)
    assert 'FunctionError' not in response and value=='streamed-layer'
    process.kill();process.wait(timeout=10);emulator()
    api.update_function_configuration(FunctionName=name,Description='recount retained archives')
    response,value=invoke(api,name)
    assert 'FunctionError' not in response and value=='streamed-layer'
    api.delete_function(FunctionName=name);api.delete_layer_version(LayerName=name,VersionNumber=layer['Version'])


def test_streaming_archives_still_reject_oversized_and_corrupt_entries(native,name):
    _,api,_=native
    code=bytearray(streaming_zip('app.py','def handler(event, context): return "valid"\n'))
    central=code.index(b'PK\x01\x02')
    oversized=code.copy();struct.pack_into('<I',oversized,central+24,251*1024*1024)
    with pytest.raises(ClientError,match='InvalidParameterValueException'):
        api.publish_layer_version(LayerName=name,Content={'ZipFile':bytes(oversized)})
    corrupted=code.copy();struct.pack_into('<I',corrupted,central+16,0)
    with pytest.raises(ClientError,match='InvalidParameterValueException'):
        api.publish_layer_version(LayerName=name,Content={'ZipFile':bytes(corrupted)})
    assert api.list_layer_versions(LayerName=name)['LayerVersions']==[]
