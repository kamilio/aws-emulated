import json
import os

import pytest
from botocore.exceptions import ClientError
from test_stepfunctions import client, machine, start, finished, ROLE


def test_payload_templates_reject_multiple_expressions_and_literal_fragments(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY'))
    api=client(endpoint)
    arn=machine(api)['stateMachineArn']
    original=api.describe_state_machine(stateMachineArn=arn)['definition']
    for expression in ["States.Array('one' + 'two')", "States.Array('one' 'two')", "States.Array('one') States.Array('two')", "'literal'", '123', 'true']:
        definition=json.dumps({'StartAt':'Parse','States':{'Parse':{'Type':'Pass','Parameters':{'nested':[{'value.$':expression}]},'End':True}}})
        assert api.validate_state_machine_definition(definition=definition)['result']=='FAIL',expression
        with pytest.raises(ClientError,match='InvalidDefinition'):
            api.create_state_machine(name='invalid',definition=definition,roleArn=ROLE)
        with pytest.raises(ClientError,match='InvalidDefinition'):
            api.update_state_machine(stateMachineArn=arn,definition=definition)
        assert api.describe_state_machine(stateMachineArn=arn)['definition']==original
    assert len(api.list_state_machines()['stateMachines'])==1


def test_intrinsic_quoted_literals_preserve_escaped_quotes_slashes_and_nested_calls(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY'))
    api=client(endpoint)
    arn=machine(api,{'Parse':{'Type':'Pass','Parameters':{
        'quotes.$':r"States.Array('one\'two', 'one\\two', States.Format('hello {}', $.name))",
        'empty.$':"States.Array('')",
    },'End':True}})['stateMachineArn']
    assert json.loads(finished(api,start(api,arn,{'name':'developer'}))['output'])=={
        'quotes':["one'two",r'one\two','hello developer'],'empty':['']}
