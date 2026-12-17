"""Native PNG rendering validates metric locations, not just the image signature."""
import base64
import datetime as dt
import io
import json
import xml.etree.ElementTree as ET

import botocore.model
import pytest
import requests
from botocore.exceptions import ClientError
from PIL import Image
from test_cloudwatch_metrics import client, timestamp


def widget(anchor, **options):
    result=dict(width=400,height=240,start=anchor.isoformat(),end=(anchor+dt.timedelta(minutes=5)).isoformat(),period=60,title='Native metrics',metrics=[['Local','Requests','Service','api',{'color':'#ee1122','id':'requests'}]],yAxis={'left':{'min':0,'max':10}},legend={'position':'hidden'})
    result.update(options)
    return result


def picture(raw):
    assert raw.startswith(b'\x89PNG\r\n\x1a\n')
    image=Image.open(io.BytesIO(raw));image.load()
    assert image.format=='PNG' and image.mode=='RGB'
    return image


def pixels(image,color,box=None):
    if box:image=image.crop(box)
    return sum(value==color for value in image.get_flattened_data())


def upload(api,start):
    api.put_metric_data(Namespace='Local',MetricData=[{'MetricName':'Requests','Dimensions':[{'Name':'Service','Value':'api'}],'Timestamp':start+dt.timedelta(minutes=n),'Value':v} for n,v in enumerate([2,4,8,4,2])])


def test_widget_metric_pixels_math_shorthand_annotations_and_restart(emulator):
    process,address,_=emulator();api=client(address);start=timestamp();upload(api,start)
    definition=widget(start)
    raw=api.get_metric_widget_image(MetricWidget=json.dumps(definition))['MetricWidgetImage'];image=picture(raw)
    assert image.size==(400,240) and image.getpixel((399,239))==(255,255,255)
    assert pixels(image,(238,17,34),(50,30,350,208))>150
    # Peak at 2 minutes: x=170, y=65 for requested fixed [0,10] range.
    assert pixels(image,(238,17,34),(168,62,173,69))>0
    assert pixels(image,(238,17,34),(168,180,173,190))==0
    math=widget(start,metrics=[['Local','Requests','Service','api',{'id':'m1','visible':False}],['.','.','.','.',{'id':'m2','visible':False}],[{'expression':'(m1+m2)/4','id':'half','color':'#1122ee','label':'Half requests'}]])
    math_image=picture(api.get_metric_widget_image(MetricWidget=json.dumps(math))['MetricWidgetImage'])
    assert pixels(math_image,(17,34,238),(168,120,173,141))>0
    assert pixels(math_image,(238,17,34))==0
    annotations=widget(start,annotations={'horizontal':[{'value':5,'color':'#00bb00','label':'threshold'}],'vertical':[{'value':(start+dt.timedelta(minutes=3)).isoformat(),'color':'#cc00cc'}]})
    annotated=picture(api.get_metric_widget_image(MetricWidget=json.dumps(annotations))['MetricWidgetImage'])
    assert pixels(annotated,(0,187,0),(50,100,350,125))>=295
    assert pixels(annotated,(204,0,204),(228,30,232,208))>=150
    process.kill();process.wait(timeout=10);emulator()
    assert api.get_metric_widget_image(MetricWidget=json.dumps(definition))['MetricWidgetImage']==raw


def test_widget_dimensions_stats_missing_data_themes_and_region(emulator):
    _,address,_=emulator();api=client(address);start=timestamp();upload(api,start)
    first=widget(start,theme='dark',width=640,height=360)
    image=picture(api.get_metric_widget_image(MetricWidget=json.dumps(first))['MetricWidgetImage'])
    assert image.size==(640,360) and image.getpixel((639,359))==(24,28,32)
    missing=widget(start,metrics=[['Local','Requests','Service','missing',{'color':'#ee1122'}]])
    assert pixels(picture(api.get_metric_widget_image(MetricWidget=json.dumps(missing))['MetricWidgetImage']),(238,17,34))==0
    assert pixels(picture(client(address,account='111111111111').get_metric_widget_image(MetricWidget=json.dumps(widget(start)))['MetricWidgetImage']),(238,17,34))==0
    assert pixels(picture(api.get_metric_widget_image(MetricWidget=json.dumps(widget(start,region='us-west-2')))['MetricWidgetImage']),(238,17,34))==0
    client(address,region='us-west-2').put_metric_data(Namespace='Local',MetricData=[{'MetricName':'Requests','Dimensions':[{'Name':'Service','Value':'api'}],'Timestamp':start,'Values':[2,4],'Counts':[2,1]}])
    summed=widget(start,region='us-west-2',stat='Sum')
    sum_image=picture(api.get_metric_widget_image(MetricWidget=json.dumps(summed))['MetricWidgetImage'])
    assert pixels(sum_image,(238,17,34),(49,62,54,69))>0
    right=widget(start,metrics=[['Local','Requests','Service','api',{'id':'source','visible':False}],[{'expression':'source*10','id':'scaled','color':'#0088ff','yAxis':'right'}]],yAxis={'left':{'min':0,'max':10},'right':{'min':0,'max':100,'label':'Right'}})
    right_image=picture(api.get_metric_widget_image(MetricWidget=json.dumps(right))['MetricWidgetImage'])
    assert pixels(right_image,(0,136,255),(168,62,173,69))>0
    large=picture(api.get_metric_widget_image(MetricWidget=json.dumps(widget(start,width=2000,height=2000)))['MetricWidgetImage'])
    assert large.size==(2000,2000)
    tiny=picture(api.get_metric_widget_image(MetricWidget=json.dumps(widget(start,width=1,height=1)))['MetricWidgetImage'])
    assert tiny.size==(1,1)
    assert picture(api.get_metric_widget_image(MetricWidget=json.dumps(widget(start,start='-PT1H',end='PT0S')))['MetricWidgetImage']).size==(400,240)


@pytest.mark.parametrize('protocol',['query','smithy-rpc-v2-cbor'])
def test_widget_sdk_image_blob_protocols_and_raw_query(emulator,monkeypatch,protocol):
    monkeypatch.setattr(botocore.model,'PRIORITY_ORDERED_SUPPORTED_PROTOCOLS',[protocol])
    _,address,_=emulator();api=client(address);start=timestamp();upload(api,start)
    request=json.dumps(widget(start));raw=api.get_metric_widget_image(MetricWidget=request,OutputFormat='png')['MetricWidgetImage']
    assert isinstance(raw,bytes) and picture(raw).size==(400,240)
    params={'Action':'GetMetricWidgetImage','Version':'2010-08-01','MetricWidget':request,'OutputFormat':'image/png'}
    for method in ['get','post']:
        response=getattr(requests,method)(address,**({'params':params} if method=='get' else {'data':params}),timeout=10)
        assert response.status_code==200,response.text[:200] if response.status_code!=200 else ''
        assert response.headers['Content-Type']=='image/png'
        assert response.content==raw
        assert response.headers.get('x-amzn-requestid')
    xml=requests.post(address,data=dict(params,OutputFormat='png'),timeout=10)
    assert xml.status_code==200 and xml.headers['Content-Type'].startswith('text/xml')
    blob=ET.fromstring(xml.content).find('.//{*}MetricWidgetImage').text
    assert base64.b64decode(blob)==raw


def test_widget_invalid_and_unsupported_options_are_explicit(emulator):
    _,address,_=emulator();api=client(address);start=timestamp()
    for patch in [{'width':0},{'height':2001},{'metrics':[]},{'period':3},{'start':'nonsense'},{'timezone':'bad'},{'theme':'invalid'},{'yAxis':{'left':{'min':10,'max':0}}},{'metrics':[['.','Requests']]},{'metrics':[['Local','Requests',{'color':'bad'}]]}]:
        with pytest.raises(ClientError,match='InvalidParameterValue'):api.get_metric_widget_image(MetricWidget=json.dumps(widget(start,**patch)))
    for patch in [{'view':'pie'},{'yAxis':{'left':{'showUnits':True}}},{'stacked':True},{'liveData':True},{'annotations':{'horizontal':[{'value':1,'fill':'above'}]}},{'metrics':[['Local','Requests',{'region':'us-west-2'}]]}]:
        with pytest.raises(ClientError,match='NotImplemented'):api.get_metric_widget_image(MetricWidget=json.dumps(widget(start,**patch)))
    with pytest.raises(ClientError,match='InvalidParameterValue'):api.get_metric_widget_image(MetricWidget='{')
    with pytest.raises(ClientError,match='InvalidParameterValue'):api.get_metric_widget_image(MetricWidget=json.dumps(widget(start)),OutputFormat='jpeg')
