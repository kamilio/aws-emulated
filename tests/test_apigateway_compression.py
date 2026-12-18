import base64
import gzip
import http.client
import json
import os
import sqlite3
import threading
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import pytest

from test_apigateway import deploy, start, setup as proxy
from test_apigateway_mock import setup
from test_apigatewayv2 import error
from test_lambda_runtime import create
from test_sns import client


def wire(url, encoding=None, body=b'', method='POST', headers=()):
    target = urlsplit(url); conn = http.client.HTTPConnection(target.hostname, target.port, timeout=20)
    conn.putrequest(method, target.path, skip_accept_encoding=True)
    if encoding is not None: conn.putheader('Accept-Encoding', encoding)
    for key, value in headers: conn.putheader(key, value)
    conn.putheader('Content-Length', str(len(body))); conn.endheaders(body)
    result = conn.getresponse(); status = result.status; fields = result.getheaders(); payload = result.read(); conn.close()
    return status, fields, payload


def setting(api, aid, value):
    op = {'op':'replace','path':'/minimumCompressionSize'}
    if value is not None: op['value'] = str(value)
    return api.update_rest_api(restApiId=aid, patchOperations=[op])


def unpack(result, expected, payload):
    status, fields, body = result; headers = {k.lower():v for k,v in fields}
    assert status == 200, result
    assert headers.get('content-encoding') == expected, result
    if expected == 'gzip': assert gzip.decompress(body) == payload
    elif expected == 'deflate': assert zlib.decompress(body) == payload
    else: assert body == payload
    assert int(headers['content-length']) == len(body)
    return headers


def test_response_compression_negotiation_threshold_snapshots_and_restart(emulator):
    process, endpoint, _ = start(emulator); api = client(endpoint, 'apigateway')
    payload = ('é' * 500).encode(); aid, _ = setup(api, response_template=payload.decode())
    deploy(api, aid); url = endpoint + f'/_aws/apigateway-rest/{aid}/prod/'
    unpack(wire(url, 'gzip'), None, payload)
    setting(api, aid, len(payload)); unpack(wire(url, 'gzip'), None, payload)
    deploy(api, aid)
    cases = [(None,None), ('',None), ('*',None), ('identity',None), ('gzip','gzip'), ('deflate','deflate'),
             ('gzip, deflate','gzip'), ('deflate, gzip','deflate'), ('GZip','gzip'),
             ('gzip;q=0.2, deflate;q=0.8','deflate'), ('deflate;q=0.2, gzip;q=0.8','gzip'),
             ('br, gzip;q=0.5',None), ('gzip;q=0.5, identity',None), ('gzip;q=0, deflate','deflate'),
             ('gzip;q=0, deflate;q=0',None), ('gzip;q=NaN',None), ('gzip;q=1.5',None), ('gzip;q=bad',None)]
    for accept, coding in cases:
        headers = unpack(wire(url, accept), coding, payload)
        assert 'accept-encoding' in headers['vary'].lower()
    unpack(wire(url, headers=[('Accept-Encoding','deflate;q=0.2'),('Accept-Encoding','gzip;q=0.8')]), 'gzip', payload)
    setting(api, aid, len(payload) + 1); deploy(api, aid); unpack(wire(url, 'gzip'), None, payload)
    setting(api, aid, 0); deploy(api, aid); unpack(wire(url, 'gzip'), 'gzip', payload)
    process.kill(); process.wait(timeout=10); start(emulator)
    unpack(wire(url, 'gzip'), 'gzip', payload)
    setting(api, aid, ''); unpack(wire(url, 'gzip'), 'gzip', payload)
    deploy(api, aid); unpack(wire(url, 'gzip'), None, payload)


def test_compression_settings_openapi_atomicity_scope_and_module_removal(emulator):
    process, endpoint, database = start(emulator); api = client(endpoint, 'apigateway')
    # Send an explicit JSON null after SDK validation while retaining SDK routing.
    def explicit_null(params, **kwargs):
        params['body'] = b'{"name":"null","minimumCompressionSize":null}'

    raw = client(endpoint, 'apigateway')
    raw.meta.events.register('before-call.api-gateway.CreateRestApi', explicit_null)
    explicit = raw.create_rest_api(name='before-hook')
    assert explicit['name'] == 'null'
    assert explicit['ResponseMetadata']['HTTPStatusCode'] == 201 and 'minimumCompressionSize' not in explicit
    aid, _ = setup(api); setting(api, aid, 0); deploy(api, aid)
    for kind in ['swagger','oas30']:
        doc = json.loads(api.get_export(restApiId=aid,stageName='prod',exportType=kind,parameters={'extensions':'integrations'})['body'].read())
        assert doc['x-amazon-apigateway-minimum-compression-size'] == 0
        cloned = api.import_rest_api(body=json.dumps(doc),failOnWarnings=True)['id']; deploy(api,cloned)
        unpack(wire(endpoint+f'/_aws/apigateway-rest/{cloned}/prod/','gzip'),'gzip',b'{"ok":true}')
        doc['x-amazon-apigateway-minimum-compression-size'] = 10485761
        error('BadRequestException',api.put_rest_api,restApiId=cloned,body=json.dumps(doc),mode='overwrite')
        assert api.get_rest_api(restApiId=cloned)['minimumCompressionSize'] == 0
        doc['x-amazon-apigateway-minimum-compression-size'] = None
        updated = api.put_rest_api(restApiId=cloned,body=json.dumps(doc),mode='merge')
        assert 'minimumCompressionSize' not in updated
        deploy(api,cloned)
        unpack(wire(endpoint+f'/_aws/apigateway-rest/{cloned}/prod/','gzip'),None,b'{"ok":true}')
        api.delete_rest_api(restApiId=cloned)
    for value in ['-1','10485761','1.5','text']:
        error('BadRequestException',api.update_rest_api,restApiId=aid,patchOperations=[{'op':'replace','path':'/name','value':'lost'},{'op':'replace','path':'/minimumCompressionSize','value':value}])
        assert api.get_rest_api(restApiId=aid)['name'] == 'mock'
    for value in [-1,10485761]: error('BadRequestException',api.create_rest_api,name='invalid',minimumCompressionSize=value)
    for other in [client(endpoint,'apigateway',region='eu-west-1'),client(endpoint,'apigateway',account='111111111111')]:
        error('NotFoundException',other.update_rest_api,restApiId=aid,patchOperations=[{'op':'replace','path':'/minimumCompressionSize','value':'10'}])
    with sqlite3.connect(database) as db: db.execute("CREATE TRIGGER fail_compression BEFORE UPDATE ON rest_gateway_apis BEGIN SELECT RAISE(ABORT,'setting fault'); END")
    error('InternalError',api.update_rest_api,restApiId=aid,patchOperations=[{'op':'replace','path':'/minimumCompressionSize','value':'10'}])
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_compression')
    assert api.get_rest_api(restApiId=aid)['minimumCompressionSize'] == 0
    minimal = os.environ.get('AWS_MOCK_NO_APIGATEWAY_BINARY')
    if minimal:
        process.kill(); process.wait(timeout=10); process,_,_ = emulator(executable=minimal)
        error('404',api.get_rest_api,restApiId=aid)
    process.kill(); process.wait(timeout=10); start(emulator)
    unpack(wire(endpoint+f'/_aws/apigateway-rest/{aid}/prod/','gzip'),'gzip',b'{"ok":true}')
    for value in [None,'']:
        setting(api,aid,10485760); assert api.get_rest_api(restApiId=aid)['minimumCompressionSize'] == 10485760
        assert 'minimumCompressionSize' not in setting(api,aid,value)
    setting(api,aid,0)
    api.update_rest_api(restApiId=aid,patchOperations=[{'op':'remove','path':'/minimumCompressionSize'}])
    assert 'minimumCompressionSize' not in api.get_rest_api(restApiId=aid)


@pytest.fixture
def compression_backend():
    received = []
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args): pass
        def do_POST(self):
            body = self.rfile.read(int(self.headers.get('content-length','0')))
            received.append((self.path,dict(self.headers),body))
            status = int(self.path[1:]) if self.path[1:].isdigit() else 200
            self.send_response(status)
            payload = body
            if self.path == '/encoded':
                payload = gzip.compress(body); self.send_header('Content-Encoding','gzip')
            if self.path == '/identity': self.send_header('Content-Encoding','identity')
            if self.path == '/empty-encoding': self.send_header('Content-Encoding','')
            if self.path == '/206': self.send_header('Content-Range','bytes 0-2/5')
            self.send_header('Content-Type','application/octet-stream')
            self.send_header('Vary','*' if self.path=='/vary-star' else 'Origin, Accept-Encoding' if self.path=='/vary-existing' else 'Origin')
            self.send_header('ETag','"opaque-ÿ"' if self.path=='/etag-opaque' else '"original"'); self.send_header('Content-MD5','original')
            self.send_header('Set-Cookie','one=1'); self.send_header('Set-Cookie','two=2')
            self.send_header('Content-Length',str(len(payload))); self.end_headers()
            if self.command != 'HEAD': self.wfile.write(payload)
        do_HEAD = do_POST
    server = ThreadingHTTPServer(('127.0.0.1',0),Handler); thread = threading.Thread(target=server.serve_forever,daemon=True); thread.start()
    yield f'http://127.0.0.1:{server.server_port}',received
    server.shutdown(); server.server_close(); thread.join(timeout=5)


def test_http_proxy_compression_encoded_responses_binary_headers_and_bodyless_statuses(emulator,compression_backend):
    _,endpoint,_ = start(emulator); api = client(endpoint,'apigateway'); backend,received = compression_backend
    aid,_,_ = proxy(api,backend+'/{proxy}'); setting(api,aid,0); deploy(api,aid)
    url = endpoint+f'/_aws/apigateway-rest/{aid}/prod'; payload = bytes(range(256))*5
    response = wire(url+'/echo','gzip',payload); fields = unpack(response,'gzip',payload)
    assert fields['etag'] == 'W/"original"' and 'content-md5' not in fields
    assert [v for k,v in response[1] if k.lower()=='set-cookie'] == ['one=1','two=2']
    assert [v for k,v in response[1] if k.lower()=='vary'] == ['Origin','Accept-Encoding']
    for path,expected in [('vary-star','*'),('vary-existing','Origin, Accept-Encoding')]:
        varied=wire(url+'/'+path,'gzip',payload); unpack(varied,'gzip',payload)
        assert [v for k,v in varied[1] if k.lower()=='vary'] == [expected]
    opaque=unpack(wire(url+'/etag-opaque','gzip',payload),'gzip',payload)
    assert opaque['etag'] == 'W/"opaque-ÿ"'
    unpack(wire(url+'/encoded','deflate',payload),'gzip',payload)
    for path,encoding in [('identity','identity'),('empty-encoding','')]:
        result=wire(url+'/'+path,'gzip',payload); headers=dict((k.lower(),v) for k,v in result[1])
        assert result[2] == payload and headers['content-encoding'] == encoding and headers['etag'] == '"original"'
    for status in [204,205,206,304]:
        result=wire(url+'/'+str(status),'gzip',b'' if status!=206 else b'abc')
        assert result[0] == status and 'content-encoding' not in {k.lower() for k,v in result[1]}
    result=wire(url+'/echo','gzip',method='HEAD'); assert result[0] == 200 and result[2] == b''
    assert 'content-encoding' not in {k.lower() for k,v in result[1]}
    unpack(wire(url+'/echo','gzip',b''),'gzip',b'')


def test_request_decompression_default_limits_validation_and_proxy_headers(emulator,compression_backend):
    _,endpoint,_ = start(emulator); api = client(endpoint,'apigateway'); backend,received = compression_backend
    aid,_,_ = proxy(api,backend+'/{proxy}'); deploy(api,aid); url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/echo'
    payload = b'{"message":"decoded"}'
    for encoding,compress in [('gzip',gzip.compress),('deflate',zlib.compress)]:
        packed=compress(payload)
        unpack(wire(url,body=packed,headers=[('Content-Encoding',encoding),('Content-MD5','compressed-digest')]),None,payload)
        _,fields,body=received[-1]
        assert body == payload and not any(k.lower() in ['content-encoding','content-md5'] for k in fields)
        assert next(v for k,v in fields.items() if k.lower()=='content-length') == str(len(payload))
        unpack(wire(url,body=compress(b''),headers=[('Content-Encoding',encoding)]),None,b'')
        boundary=b'x'*(10*1024*1024)
        unpack(wire(url,body=compress(boundary),headers=[('Content-Encoding',encoding)]),None,boundary)
        count=len(received)
        for bad in [b'',b'plain',packed[:-1],packed+b'junk',packed[:-1]+bytes([packed[-1]^255])]:
            assert wire(url,body=bad,headers=[('Content-Encoding',encoding)])[0] == 415
        assert wire(url,body=compress(b'x'*(10*1024*1024+1)),headers=[('Content-Encoding',encoding)])[0] == 413
        assert len(received) == count
    for encoding in ['br','gzip, deflate','']:
        assert wire(url,body=payload,headers=[('Content-Encoding',encoding)])[0] == 415
    assert wire(url,body=gzip.compress(payload),headers=[('Content-Encoding','gzip'),('Content-Encoding','gzip')])[0] == 415
    unpack(wire(url,body=payload,headers=[('Content-Encoding','identity')]),None,payload)
    unpack(wire(url,body=gzip.compress(payload[:5])+gzip.compress(payload[5:]),headers=[('Content-Encoding','gzip')]),None,payload)
    # Validation and VTL operate on decompressed bytes, independent of the response threshold.
    aid,rid=setup(api,request_template='$input.body',response_template='$input.json("$.message")');setting(api,aid,10485760)
    model=api.create_model(restApiId=aid,name='Input',contentType='application/json',schema=json.dumps({'type':'object','required':['message'],'properties':{'message':{'type':'string'}}}))
    validator=api.create_request_validator(restApiId=aid,name='body',validateRequestBody=True)
    api.update_method(restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'add','path':'/requestModels/application~1json','value':model['name']},{'op':'replace','path':'/requestValidatorId','value':validator['id']}])
    deploy(api,aid);url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/'
    unpack(wire(url,'gzip',gzip.compress(b'{"statusCode":200,"message":"ok"}'),headers=[('Content-Type','application/json'),('Content-Encoding','gzip')]),None,b'"ok"')
    assert wire(url,body=gzip.compress(b'{"statusCode":200}'),headers=[('Content-Type','application/json'),('Content-Encoding','gzip')])[0] == 400


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA')!='1',reason='Requires native Lambda runtime')
def test_native_lambda_proxy_receives_decoded_body_and_returns_compressed_binary(emulator):
    _,endpoint,_ = start(emulator); api=client(endpoint,'apigateway'); functions=client(endpoint,'lambda')
    function=create(functions,'compression',source='''import base64, json
def handler(event, context):
 data=base64.b64decode(event['body']) if event['isBase64Encoded'] else event['body'].encode()
 assert not any(k.lower()=='content-encoding' for k in event['headers'])
 return {'statusCode':200,'isBase64Encoded':True,'body':base64.b64encode(data).decode(),'headers':{'Content-Type':'application/octet-stream'}}
''')
    aid=api.create_rest_api(name='lambda-compression',binaryMediaTypes=['application/octet-stream'],minimumCompressionSize=0)['id']
    rid=api.get_resources(restApiId=aid)['items'][0]['id']
    api.put_method(restApiId=aid,resourceId=rid,httpMethod='POST',authorizationType='NONE')
    api.put_integration(restApiId=aid,resourceId=rid,httpMethod='POST',type='AWS_PROXY',integrationHttpMethod='POST',uri=f'arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/{function["FunctionArn"]}/invocations')
    deploy(api,aid)
    payload=bytes(range(256))*8
    try:
        unpack(wire(endpoint+f'/_aws/apigateway-rest/{aid}/prod/','deflate',gzip.compress(payload),headers=[('Content-Type','application/octet-stream'),('Accept','application/octet-stream'),('Content-Encoding','gzip')]),'deflate',payload)
    finally: functions.delete_function(FunctionName='compression')


def test_custom_http_mapping_preserves_backend_encoding_decision(emulator,compression_backend):
    _,endpoint,_=start(emulator); api=client(endpoint,'apigateway'); backend,_=compression_backend
    aid,rid=setup(api,response_template='$input.body'); setting(api,aid,0)
    for path,expected in [('echo','gzip'),('identity',None),('empty-encoding',None)]:
        api.put_integration(restApiId=aid,resourceId=rid,httpMethod='ANY',type='HTTP',integrationHttpMethod='POST',uri=backend+'/'+path)
        # Replacing the integration also replaces its response definitions.
        api.put_integration_response(restApiId=aid,resourceId=rid,httpMethod='ANY',statusCode='200',responseTemplates={'application/json':'$input.body'})
        deploy(api,aid)
        unpack(wire(endpoint+f'/_aws/apigateway-rest/{aid}/prod/','gzip',b'plain backend body'),expected,b'plain backend body')
