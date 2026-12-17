import gzip
import json

import pytest
from test_sns import client as service
from test_stepfunctions import client, finished, start
from test_stepfunctions_map_runs import workflow, wait_run


def compress(codec, data):
    if codec == 'gzip':
        return gzip.compress(data, mtime=0)
    try:
        from compression import zstd
        return zstd.compress(data, options={zstd.CompressionParameter.checksum_flag: 1})
    except ImportError:
        return pytest.importorskip('zstandard').ZstdCompressor(write_checksum=True).compress(data)


def setup(emulator, name, data, kind='JSON', **config):
    process, endpoint, state = emulator()
    api, s3 = client(endpoint), service(endpoint, 's3')
    s3.create_bucket(Bucket=name)
    s3.put_object(Bucket=name, Key='dataset', Body=data)
    reader = {'Resource':'arn:aws:states:::s3:getObject', 'Parameters':{'Bucket':name,'Key':'dataset'}, 'ReaderConfig':{'InputType':kind, **config}}
    return process, api, s3, reader


@pytest.mark.parametrize('codec', ['gzip','zstd'])
@pytest.mark.parametrize('kind', ['JSON','JSONL','CSV'])
def test_compressed_datasets_use_existing_parsers(emulator, name, codec, kind):
    values = [{'id':'1','value':'héllo, world'}, {'id':'2','value':'line\nbreak'}]
    if kind == 'JSON':
        raw = json.dumps({'dataset':values}, ensure_ascii=False).encode()
        config = {'ItemsPointer':'/dataset'}
    elif kind == 'JSONL':
        raw = ('\n'.join(json.dumps(value,ensure_ascii=False) for value in values)+'\n').encode()
        config = {}
    else:
        raw = 'id,value\n1,"héllo, world"\n2,"line\nbreak"\n'.encode()
        config = {'CSVHeaderLocation':'FIRST_ROW'}
    _,api,_,reader = setup(emulator,name,compress(codec,raw),kind,**config)
    arn = workflow(api,ItemReader=reader)
    assert json.loads(finished(api,start(api,arn))['output']) == values


@pytest.mark.parametrize('codec', ['gzip','zstd'])
def test_concatenated_compressed_frames(emulator, name, codec):
    data = compress(codec,b'[1,')+compress(codec,b'2]')
    if codec == 'zstd':
        # A valid skippable frame before the first data frame.
        data = b'\x50\x2a\x4d\x18\x03\x00\x00\x00abc'+data
    _,api,_,reader = setup(emulator,name,data)
    assert json.loads(finished(api,start(api,workflow(api,ItemReader=reader)))['output']) == [1,2]


@pytest.mark.parametrize('codec', ['gzip','zstd'])
@pytest.mark.parametrize('damage', ['truncated','checksum','trailing'])
def test_invalid_compressed_input_creates_no_children(emulator,name,codec,damage):
    data = compress(codec,b'[1,2]')
    if damage == 'truncated':data = data[:-3]
    elif damage == 'checksum':data = data[:-1]+bytes([data[-1]^255])
    else:data += b'invalid trailing bytes'
    _,api,_,reader=setup(emulator,name,data)
    arn=workflow(api,ItemReader=reader)
    execution=start(api,arn)
    result=finished(api,execution,status='FAILED')
    assert result['error']=='States.ItemReaderFailed'
    assert 'ItemReader input' in result['cause']
    assert api.list_map_runs(executionArn=execution)['mapRuns']==[]


@pytest.mark.parametrize('codec', ['gzip','zstd'])
def test_expanded_size_limit_applies_before_max_items(emulator,name,codec):
    # MaxItems limits parsed rows, not the amount of decompression permitted.
    raw=b'[]'+b' '*(16*1024*1024)
    _,api,_,reader=setup(emulator,name,compress(codec,raw),MaxItems=1)
    result=finished(api,start(api,workflow(api,ItemReader=reader)),status='FAILED')
    assert result['error']=='States.ItemReaderFailed' and 'exceeds 16 MiB' in result['cause']


@pytest.mark.parametrize('codec', ['gzip','zstd'])
def test_compressed_version_snapshot_survives_process_restart(emulator,name,codec):
    process,api,s3,reader=setup(emulator,name,compress(codec,b'[0]'))
    s3.put_bucket_versioning(Bucket=name,VersioningConfiguration={'Status':'Enabled'})
    version=s3.put_object(Bucket=name,Key='dataset',Body=compress(codec,b'[1,2,3]'))['VersionId']
    reader['Parameters']['VersionId']=version
    arn=workflow(api,{'Pause':{'Type':'Wait','Seconds':1,'End':True}},ItemReader=reader,MaxConcurrency=1)
    execution=start(api,arn)
    wait_run(api,execution,lambda run:run['executionCounts']['running']==1)
    s3.delete_object(Bucket=name,Key='dataset',VersionId=version)
    s3.put_object(Bucket=name,Key='dataset',Body=b'corrupt replacement')
    process.kill();process.wait(timeout=15);emulator()
    assert json.loads(finished(api,execution)['output'])==[1,2,3]


def test_zstd_declared_window_is_bounded_even_for_small_output(emulator,name):
    # Valid raw-block frame containing [], with a declared 32 MiB window.
    data=bytes.fromhex('28b52ffd00781100005b5d')
    _,api,_,reader=setup(emulator,name,data)
    result=finished(api,start(api,workflow(api,ItemReader=reader)),status='FAILED')
    assert result['error']=='States.ItemReaderFailed' and 'ZSTD' in result['cause']
