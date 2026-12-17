import json
import time

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError, EventStreamError
from test_logs import setup


def client(endpoint,account='test',region='us-east-1'):
    return boto3.client('logs',endpoint_url=endpoint,region_name=region,aws_access_key_id=account,aws_secret_access_key='test',
        config=Config(inject_host_prefix=False,retries={'max_attempts':0},read_timeout=5,max_pool_connections=30,parameter_validation=False))


def arn(api,name):
    return api.describe_log_groups(logGroupNamePrefix=name)['logGroups'][0]['logGroupArn']


def open_tail(api,groups,**kw):
    response=api.start_live_tail(logGroupIdentifiers=groups,**kw)
    stream=response['responseStream'];events=iter(stream)
    start=next(events)['sessionStart']
    assert start['logGroupIdentifiers']==groups
    assert start['requestId']==response['ResponseMetadata']['RequestId']
    assert start['sessionId']
    return stream,events,start


def put(api,name,stream,messages):
    api.put_log_events(logGroupName=name,logStreamName=stream,
        logEvents=[{'timestamp':int(time.time()*1000)-10000,'message':m} for m in messages])


def update(events):
    value=next(events)
    assert list(value)==['sessionUpdate'],value
    return value['sessionUpdate']


def test_live_tail_only_new_ingestions_multiple_groups_and_idle(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint)
    setup(api,name);setup(api,name+'-other')
    put(api,name,'app',['{"level":"error","value":"history"}'])
    groups=[arn(api,name),arn(api,name+'-other')]
    stream,events,start=open_tail(api,groups,logEventFilterPattern='{ $.level = "error" }')
    try:
        assert update(events)=={'sessionMetadata':{'sampled':False},'sessionResults':[]}
        put(api,name,'app',['{"level":"info"}','{"level":"error","value":"new ☃"}'])
        put(api,name+'-other','app',['{"level":"error","value":"other"}'])
        received=[]
        for _ in range(3):
            value=update(events);assert not value['sessionMetadata']['sampled'];received+=value['sessionResults']
            if len(received)==2:break
        assert sorted(json.loads(v['message'])['value'] for v in received)==['new ☃','other']
        assert {v['logGroupIdentifier'] for v in received}==set(groups)
        assert all(v['logStreamName']=='app' and v['ingestionTime']>v['timestamp'] for v in received)
    finally:stream.close()
    stream,events,_=open_tail(api,groups)
    try:assert update(events)['sessionResults']==[]
    finally:stream.close()


@pytest.mark.parametrize('filters',[{'logStreamNames':['app-one']},{'logStreamNamePrefixes':['app-']}])
def test_stream_filters_and_future_streams(emulator,name,filters):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name,('ignored',))
    stream,events,start=open_tail(api,[arn(api,name)],**filters)
    try:
        assert all(start[k]==v for k,v in filters.items())
        api.create_log_stream(logGroupName=name,logStreamName='app-one')
        put(api,name,'ignored',['wrong']);put(api,name,'app-one',['right'])
        assert [e['message'] for e in update(events)['sessionResults']]==['right']
    finally:stream.close()


def test_more_than_500_matches_are_sampled_once(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    stream,events,_=open_tail(api,[arn(api,name)])
    try:
        put(api,name,'app',[str(i) for i in range(900)])
        value=update(events)
        assert value['sessionMetadata']['sampled']
        assert len(value['sessionResults'])==500
        assert len({e['message'] for e in value['sessionResults']})==500
        assert update(events)=={'sessionMetadata':{'sampled':False},'sessionResults':[]}
    finally:stream.close()


def test_large_nonmatching_scan_never_drops_or_samples_the_match(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    stream,events,_=open_tail(api,[arn(api,name)],logEventFilterPattern='needle')
    try:
        for _ in range(4):put(api,name,'app',['x'*700000])
        put(api,name,'app',['needle'])
        received=[]
        for _ in range(4):
            value=update(events);assert not value['sessionMetadata']['sampled'];received+=value['sessionResults']
            if received:break
        assert [v['message'] for v in received]==['needle']
    finally:stream.close()


def test_disconnect_releases_session_limit_and_stream_errors(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name);group=arn(api,name)
    streams=[]
    try:
        for _ in range(15):streams.append(open_tail(api,[group])[0])
        with pytest.raises(ClientError,match='LimitExceededException'):api.start_live_tail(logGroupIdentifiers=[group])
        other=client(endpoint,account='111111111111')
        setup(other,name)
        other_stream,_,_=open_tail(other,[arn(other,name)])
        other_stream.close()
        streams.pop().close()
        deadline=time.monotonic()+4
        while True:
            try:stream,events,_=open_tail(api,[group]);break
            except ClientError as error:
                assert error.response['Error']['Code']=='LimitExceededException'
                assert time.monotonic()<deadline
                time.sleep(.05)
        streams.append(stream)
        api.delete_log_group(logGroupName=name)
        with pytest.raises(EventStreamError,match='SessionStreamingException'):
            for _ in range(3):next(events)
    finally:
        for stream in streams:stream.close()


def test_live_tail_validation_and_scope(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name);group=arn(api,name)
    for overrides in [{'logGroupIdentifiers':[]},{'logGroupIdentifiers':[group+':*']},
        {'logGroupIdentifiers':[name]},{'logGroupIdentifiers':[group]*11},
        {'logStreamNames':['app'],'logStreamNamePrefixes':['app']},
        {'logGroupIdentifiers':[group,group],'logStreamNames':['app']},
        {'logEventFilterPattern':'x'*1025}]:
        with pytest.raises(ClientError,match='InvalidParameterException'):
            api.start_live_tail(**({'logGroupIdentifiers':[group]}|overrides))
    with pytest.raises(ClientError,match='ResourceNotFoundException'):
        client(endpoint,account='111111111111').start_live_tail(logGroupIdentifiers=[group])
    api.create_log_group(logGroupName=name+'-ia',logGroupClass='INFREQUENT_ACCESS')
    with pytest.raises(ClientError,match='InvalidParameterException'):
        api.start_live_tail(logGroupIdentifiers=[arn(api,name+'-ia')])


def test_slow_reader_drops_oldest_windows_without_false_sampling(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    stream,events,_=open_tail(api,[arn(api,name)])
    try:
        padding='x'*500000
        began=time.monotonic()
        # Fill the actual HTTP receive window while the SDK consumer is paused.
        # Fewer than 500 matching events arrive in each second, so sampling is false.
        for window in range(16):
            for index in range(8):put(api,name,'app',[f'{window}:{index} {padding}'])
            time.sleep(max(0,began+(window+1)*1.05-time.monotonic()))
        observed=[]
        for _ in range(25):
            value=update(events)
            assert not value['sessionMetadata']['sampled']
            observed.extend(v['message'].split(' ',1)[0] for v in value['sessionResults'])
            if any(v.startswith('15:') for v in observed):break
        windows={int(v.split(':')[0]) for v in observed}
        assert 15 in windows
        assert len(windows)<16,windows
        assert len(observed)==len(set(observed))
    finally:stream.close()


def test_oversized_update_errors_instead_of_silent_sampling(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name);group=arn(api,name)
    stream,events,_=open_tail(api,[group])
    try:
        for _ in range(10):put(api,name,'app',['x'*900000])
        with pytest.raises(EventStreamError,match='SessionStreamingException'):
            for _ in range(4):next(events)
    finally:stream.close()
    stream,events,_=open_tail(api,[group])
    try:assert update(events)['sessionResults']==[]
    finally:stream.close()


def test_logs_only_http2_eventstream_and_reset(emulator,name):
    import socket
    from urllib.parse import urlsplit
    import h2.connection
    import h2.events
    from botocore.eventstream import EventStreamBuffer

    _,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    url=urlsplit(endpoint);connection=h2.connection.H2Connection();connection.initiate_connection()
    body=json.dumps({'logGroupIdentifiers':[arn(api,name)]}).encode()
    connection.send_headers(1,[(':method','POST'),(':scheme','http'),(':authority',url.netloc),(':path','/'),
        ('content-type','application/x-amz-json-1.1'),('x-amz-target','Logs_20140328.StartLiveTail')])
    connection.send_data(1,body,end_stream=True)
    frames=[];headers=[];buffer=EventStreamBuffer()
    with socket.create_connection((url.hostname,url.port),timeout=5) as transport:
        transport.sendall(connection.data_to_send())
        def receive(count):
            while len(frames)<count:
                chunk=transport.recv(65536);assert chunk
                for event in connection.receive_data(chunk):
                    if isinstance(event,h2.events.ResponseReceived):headers.extend(event.headers)
                    if isinstance(event,h2.events.DataReceived):
                        buffer.add_data(event.data);frames.extend(buffer)
                        connection.acknowledge_received_data(event.flow_controlled_length,event.stream_id)
                transport.sendall(connection.data_to_send())
        receive(2)
        assert (b'content-type',b'application/vnd.amazon.eventstream') in headers
        assert [f.headers[':event-type'] for f in frames[:2]]==['initial-response','sessionStart']
        put(api,name,'app',['HTTP/2 live event'])
        receive(3)
        assert json.loads(frames[2].payload)['sessionResults'][0]['message']=='HTTP/2 live event'
        connection.reset_stream(1);transport.sendall(connection.data_to_send())
