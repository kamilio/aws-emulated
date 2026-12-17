"""Real Logs writes feed enabled Contributor Insights rules in the same transaction."""
import datetime
import json

from test_logs import client, setup
from test_logs_insights import put
from test_logs_scheduled_delivery import service


def definition(group, keys=('$.client',), aggregate='Count', value=None, filters=(), **extra):
    contribution={'Keys':list(keys),'Filters':list(filters)}
    if value is not None:contribution['ValueOf']=value
    return {'Schema':{'Name':'CloudWatchLogRule','Version':1},'LogGroupNames':[group],
        'LogFormat':'JSON','Contribution':contribution,'AggregateOn':aggregate,**extra}


def rule(cw,name,definition,state='ENABLED'):
    cw.put_insight_rule(RuleName=name,RuleState=state,RuleDefinition=json.dumps(definition))


def report(cw,name):
    now=datetime.datetime.now(datetime.timezone.utc)
    return cw.get_insight_rule_report(RuleName=name,StartTime=now-datetime.timedelta(hours=1),
        EndTime=now+datetime.timedelta(minutes=1),Period=60)


def contributions(cw,name):
    return {tuple(row['Keys']):row['ApproximateAggregateValue'] for row in report(cw,name)['Contributors']}


def test_json_contributors_live_enable_scope_and_restart(emulator,name):
    process,endpoint,_=emulator();logs=client(endpoint);cw=service(endpoint,'cloudwatch')
    setup(logs,name);setup(logs,name+'-other')
    put(logs,name,[{'client':'historical','action':'PUT'}])
    config=definition(name,filters=[{'Match':'$.action','In':['PUT','PATCH']}])
    rule(cw,name,config,state='DISABLED')
    put(logs,name,[{'client':'disabled','action':'PUT'}])
    assert not contributions(cw,name)
    cw.enable_insight_rules(RuleNames=[name])
    put(logs,name,[{'client':'a','action':'PUT'},{'client':'a','action':'PATCH'},
        {'client':'b','action':'GET'},{'action':'PUT'},'not-json',{'client':{},'action':'PUT'}])
    put(logs,name+'-other',[{'client':'wrong-group','action':'PUT'}])
    other=client(endpoint,account='111111111111');setup(other,name)
    put(other,name,[{'client':'wrong-account','action':'PUT'}])
    assert contributions(cw,name)=={('a',):2}
    cw.disable_insight_rules(RuleNames=[name])
    put(logs,name,[{'client':'disabled-again','action':'PUT'}])
    process.kill();process.wait(timeout=10);emulator()
    assert contributions(cw,name)=={('a',):2}
    cw.enable_insight_rules(RuleNames=[name])
    put(logs,name,[{'client':'b','action':'PUT'}])
    assert contributions(cw,name)=={('a',):2,('b',):1}
    assert report(cw,name)['AggregateValue']==3


def test_json_contributors_nested_arrays_filters_and_sum(emulator,name):
    _,endpoint,_=emulator();logs=client(endpoint);cw=service(endpoint,'cloudwatch');setup(logs,name)
    entries=[{'client':{'name':'alice'},'groups':['blue'],'bytes':10,'status':200,'verb':'PUT'},
        {'client':{'name':'alice'},'groups':['blue'],'bytes':15.5,'status':201,'verb':'PATCH'},
        {'client':{'name':'bob'},'groups':['red'],'bytes':30,'status':500,'verb':'GET'},
        {'client':{'name':'skip'},'groups':['red'],'bytes':'20','status':200,'verb':'PUT'},
        {'client':{'name':'skip'},'groups':['red'],'bytes':None,'status':200,'verb':'PUT'}]
    config=definition(name+'*',keys=('$.client.name','$.groups[0]'),aggregate='Sum',value='$.bytes',filters=[
        {'Match':'$.verb','StartsWith':['P']},{'Match':'$.status','GreaterThan':199},
        {'Match':'$.status','LessThan':300},{'Match':'$.missing','IsPresent':False}])
    rule(cw,name,config)
    variants={
        'equal':({'Match':'$.status','EqualTo':200},3),
        'not-equal':({'Match':'$.status','NotEqualTo':200},2),
        'not-in':({'Match':'$.verb','NotIn':['PUT']},2),
        'present':({'Match':'$.client','IsPresent':True},0),
        'leaf':({'Match':'$.client.name','IsPresent':True},5),
    }
    for suffix,(filter_,_) in variants.items():
        rule(cw,name+'-'+suffix,definition(name,keys=('$.client.name',),filters=[filter_]))
    put(logs,name,entries)
    setup(logs,name+'-suffix')
    put(logs,name+'-suffix',[{'client':{'name':'sibling'},'groups':['blue'],'bytes':5,'status':200,'verb':'PUT'}])
    assert contributions(cw,name)=={('alice','blue'):25.5,('sibling','blue'):5}
    assert report(cw,name)['AggregationStatistic']=='SUM'
    for suffix,(_,expected) in variants.items():
        assert report(cw,name+'-'+suffix)['AggregateValue']==expected


def test_clf_contributors_aliases_quotes_numeric_values_and_arn_scope(emulator,name):
    _,endpoint,_=emulator();logs=client(endpoint);cw=service(endpoint,'cloudwatch');setup(logs,name)
    config=definition(name,keys=('Ip',),aggregate='Sum',value='Bytes',filters=[
        {'Match':'Status','EqualTo':200},{'Match':'Request','StartsWith':['GET ']}])
    config.update(LogFormat='CLF',Fields={'1':'Ip','5':'Request','6':'Status','7':'Bytes'})
    config.pop('LogGroupNames');config['LogGroupARNs']=[f'arn:aws:logs:us-east-1:*:log-group/{name}*']
    rule(cw,name,config)
    count=definition(name,keys=('1',),filters=[{'Match':'6','In':['200']}],LogFormat='CLF')
    rule(cw,name+'-count',count)
    put(logs,name,[
        '127.0.0.1 - user [10/Oct/2000:13:55:36 -0700] "GET /index HTTP/1.0" 200 100',
        '127.0.0.1 - user [10/Oct/2000:13:55:36 -0700] "GET /path HTTP/1.0" 200 250',
        '127.0.0.1 - user [10/Oct/2000:13:55:36 -0700] "GET /path HTTP/1.0" 500 999',
        '127.0.0.1 - user [10/Oct/2000:13:55:36 -0700] "GET /path HTTP/1.0" 200 -',
        r'127.0.0.1 - user [10/Oct/2000:13:55:36 -0700] "GET /say\"hello HTTP/1.0" 200 50',
        '127.0.0.1 - user [10/Oct/2000:13:55:36 -0700] "GET /unterminated 200 999'])
    assert contributions(cw,name)=={('127.0.0.1',):400}
    assert contributions(cw,name+'-count')=={('127.0.0.1',):4}


def test_contributors_choose_transformed_or_original_ingestion_and_restart(emulator,name):
    process,endpoint,_=emulator();logs=client(endpoint);cw=service(endpoint,'cloudwatch');setup(logs,name)
    logs.put_transformer(logGroupIdentifier=name,transformerConfig=[{'parseJSON':{}},{'upperCaseString':{'withKeys':['client']}}])
    for transformed in [False,True]:
        cw.put_insight_rule(RuleName=name+str(transformed),RuleDefinition=json.dumps(definition(name)),ApplyOnTransformedLogs=transformed)
    put(logs,name,[{'client':'mixed'}])
    assert contributions(cw,name+'False')=={('mixed',):1}
    assert contributions(cw,name+'True')=={('MIXED',):1}
    process.kill();process.wait(timeout=10);emulator()
    put(logs,name,[{'client':'mixed'}])
    assert contributions(cw,name+'False')=={('mixed',):2}
    assert contributions(cw,name+'True')=={('MIXED',):2}
    logs.delete_transformer(logGroupIdentifier=name)
    put(logs,name,[{'client':'fallback'}])
    assert contributions(cw,name+'False')=={('mixed',):2,('fallback',):1}
    assert contributions(cw,name+'True')=={('MIXED',):2,('fallback',):1}
