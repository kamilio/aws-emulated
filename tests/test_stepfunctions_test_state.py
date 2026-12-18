import json
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_stepfunctions import client
from test_stepfunctions_jsonata import choice


def call(api, state, value=None, **kwargs):
    return api.test_state(definition=json.dumps(state), input=json.dumps({} if value is None else value), **kwargs)


def test_state_dataflow_wait_failure_variables_and_no_persistent_execution(emulator):
    _, endpoint, database=emulator();api=client(endpoint)
    with sqlite3.connect(database) as db:
        tables=[r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'stepfunctions_%'")]
        before={table:db.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0] for table in tables}
    state={'Type':'Pass','InputPath':'$.batch','Parameters':{'count.$':'States.ArrayLength($.ids)'},'ResultPath':'$.work','OutputPath':'$.work','End':True}
    response=call(api,state,{'batch':{'ids':['a','b']}},inspectionLevel='DEBUG')
    assert response['status']=='SUCCEEDED' and json.loads(response['output'])=={'count':2}
    stages={k:json.loads(v) for k,v in response['inspectionData'].items()}
    assert stages['afterInputPath']=={'ids':['a','b']}
    assert stages['afterParameters']==stages['result']=={'count':2}
    assert stages['afterResultPath']['work']=={'count':2}
    started=time.monotonic()
    assert call(api,{'Type':'Wait','Seconds':99999999,'Next':'Next'})['nextState']=='Next'
    assert time.monotonic()-started<2
    failure=call(api,{'Type':'Fail','ErrorPath':'$.error','CausePath':'$.cause'},{'error':'CleanupFailed','cause':'nonzero exit'})
    assert failure['status']=='FAILED' and failure['error']=='CleanupFailed' and failure['cause']=='nonzero exit'
    runtime=call(api,{'Type':'Pass','InputPath':'$.missing','End':True})
    assert runtime['status']=='FAILED' and runtime['error']=='States.Runtime'
    assigned=call(api,{'Type':'Pass','Assign':{'next.$':'States.MathAdd($attempt, 1)'},'End':True},variables='{"attempt":2}',inspectionLevel='DEBUG')
    assert json.loads(assigned['inspectionData']['variables'])=={'attempt':2,'next':3}
    assert 'inspectionData' not in call(api,{'Type':'Succeed'})
    with sqlite3.connect(database) as db:
        assert {table:db.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0] for table in tables}==before


def test_state_real_cleanup_choice_handles_container_order_missing_and_nonzero(emulator):
    _,endpoint,_=emulator();api=client(endpoint)
    definition={'StartAt':'Check','States':choice("{% $count($states.input.Containers[Name = 'runtime' and ExitCode = 0]) = 1 %}")}
    init={'Name':'configuration','ExitCode':0};runtime={'Name':'runtime','ExitCode':0}
    for containers,next_state in [([init,runtime],'Succeeded'),([runtime,init],'Succeeded'),([init],'Failed'),
                                  ([{'Name':'runtime','ExitCode':1}],'Failed'),([{'Name':'runtime'}],'Failed'),([runtime,runtime],'Failed')]:
        value={'Containers':containers}
        result=call(api,definition,value,stateName='Check')
        assert result['status']=='SUCCEEDED' and result['nextState']==next_state
        assert json.loads(result['output'])==value
    result=call(api,{'Type':'Choice','Choices':[{'Variable':'$.ready','BooleanEquals':True,'Next':'Done'}]},{'ready':False})
    assert result['status']=='FAILED' and result['error']=='States.NoChoiceMatched'


def test_state_mocked_cleanup_task_success_retry_catch_and_context(emulator):
    _,endpoint,database=emulator();api=client(endpoint)
    task={'Type':'Task','Resource':'arn:aws:states:::ecs:runTask.sync',
          'Parameters':{'Cluster':'local','TaskDefinition':'cleanup','StartedBy.$':'$$.Execution.Name'},
          'ResultSelector':{'exit.$':'$.Containers[0].ExitCode'},'ResultPath':'$.task','OutputPath':'$.task','Next':'Check'}
    response=call(api,task,mock={'result':'{"Containers":[{"ExitCode":0}]}','fieldValidationMode':'NONE'},
                  context='{"Execution":{"Name":"cleanup-debug"}}',inspectionLevel='TRACE')
    assert response['status']=='SUCCEEDED' and response['nextState']=='Check' and json.loads(response['output'])=={'exit':0}
    assert json.loads(response['inspectionData']['afterParameters'])['StartedBy']=='cleanup-debug'
    assert json.loads(response['inspectionData']['afterResultSelector'])=={'exit':0}
    failing={'Type':'Task','Resource':'arn:aws:states:::ecs:runTask.sync','End':True,
             'Retry':[{'ErrorEquals':['CleanupBusy'],'MaxAttempts':2,'IntervalSeconds':2,'BackoffRate':2}],
             'Catch':[{'ErrorEquals':['States.ALL'],'ResultPath':'$.failure','Next':'Alert'}]}
    error={'errorOutput':{'error':'CleanupBusy','cause':'try later'}}
    retried=call(api,failing,mock=error,stateConfiguration={'retrierRetryCount':1},inspectionLevel='DEBUG')
    assert retried['status']=='RETRIABLE' and retried['inspectionData']['errorDetails']=={'retryIndex':0,'retryBackoffIntervalSeconds':4}
    caught=call(api,failing,{'job':'one'},mock=error,stateConfiguration={'retrierRetryCount':2},inspectionLevel='DEBUG')
    assert caught['status']=='CAUGHT_ERROR' and caught['nextState']=='Alert'
    assert json.loads(caught['output'])=={'job':'one','failure':{'Error':'CleanupBusy','Cause':'try later'}}
    assert caught['inspectionData']['errorDetails']['catchIndex']==0
    failed=call(api,failing,mock={'errorOutput':{'error':'States.Runtime'}})
    assert failed['status']=='FAILED'
    with sqlite3.connect(database) as db:
        for table in ['stepfunctions_executions','stepfunctions_history','stepfunctions_tasks','stepfunctions_ecs']:
            assert db.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0]==0


@pytest.mark.parametrize('state',[
    {'Type':'Parallel','Branches':[{'StartAt':'Done','States':{'Done':{'Type':'Succeed'}}}]*2,'End':True},
    {'Type':'Map','Iterator':{'StartAt':'Done','States':{'Done':{'Type':'Succeed'}}},'End':True},
    {'Type':'Task','Resource':'arn:aws:states:us-east-1:000000000000:activity:absent','End':True},
])
def test_state_mocked_advanced_states_do_not_run_children_or_activities(emulator,state):
    _,endpoint,_=emulator()
    result=call(client(endpoint),state,[],mock={'result':'[1,2]','fieldValidationMode':'NONE'})
    assert result['status']=='SUCCEEDED' and json.loads(result['output'])==[1,2]


def test_state_validation_and_explicit_unsupported_options(emulator):
    _,endpoint,_=emulator();api=client(endpoint)
    task={'Type':'Task','Resource':'arn:aws:states:::ecs:runTask.sync','End':True}
    for state,options in [(task,{}),(task,{'mock':{'result':'{}'}}),
                          (task,{'mock':{'result':'{}','fieldValidationMode':'PRESENT'}}),
                          (task,{'mock':{'result':'{}','fieldValidationMode':'NONE'},'stateConfiguration':{'mapItemReaderData':'[]'}})]:
        with pytest.raises(ClientError,match='NotImplemented'):call(api,state,**options)
    for state,options in [({'Type':'Pass','End':True},{'mock':{'result':'{}'}}),
                          ({'Type':'Pass','End':True},{'context':'{}'}),
                          (task,{'mock':{'result':'{}','errorOutput':{'error':'bad'}}}),
                          ({'Type':'Pass','End':True},{'variables':'[]'}),
                          ({'Type':'Pass','End':True},{'inspectionLevel':'OTHER'}),
                          ({'Type':'Pass','End':True},{'stateName':'missing'})]:
        with pytest.raises(ClientError):call(api,state,**options)


def test_state_actual_query_evaluation_failure_uses_normal_retry_and_catch(emulator):
    _,endpoint,_=emulator();api=client(endpoint)
    state={'Type':'Task','QueryLanguage':'JSONata','Resource':'arn:aws:states:::ecs:runTask.sync',
           'Output':'{% $error("actual evaluation failure") %}','End':True,
           'Retry':[{'ErrorEquals':['States.QueryEvaluationError'],'MaxAttempts':1}],
           'Catch':[{'ErrorEquals':['States.QueryEvaluationError'],'Next':'Alert'}]}
    mock={'result':'{}','fieldValidationMode':'NONE'}
    response=call(api,state,mock=mock,inspectionLevel='DEBUG')
    assert response['status']=='RETRIABLE' and response['error']=='States.QueryEvaluationError'
    assert response['inspectionData']['errorDetails']['retryIndex']==0
    response=call(api,state,mock=mock,stateConfiguration={'retrierRetryCount':1},inspectionLevel='DEBUG')
    assert response['status']=='CAUGHT_ERROR' and response['nextState']=='Alert'
    assert json.loads(response['output'])['Error']=='States.QueryEvaluationError'
    assert response['inspectionData']['errorDetails']['catchIndex']==0


def test_state_mock_result_selector_data_limit_uses_normal_catcher(emulator):
    _,endpoint,_=emulator();api=client(endpoint)
    state={'Type':'Task','Resource':'arn:aws:states:::ecs:runTask.sync','End':True,
           'ResultSelector':{'first.$':'$.value','second.$':'$.value'},
           'Catch':[{'ErrorEquals':['States.DataLimitExceeded'],'Next':'Alert'}]}
    response=call(api,state,mock={'result':json.dumps({'value':'x'*150000}),'fieldValidationMode':'NONE'},inspectionLevel='DEBUG')
    assert response['status']=='CAUGHT_ERROR' and response['nextState']=='Alert'
    assert json.loads(response['output'])['Error']=='States.DataLimitExceeded'
    assert response['inspectionData']['errorDetails']['catchIndex']==0
