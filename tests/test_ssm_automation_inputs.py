import json
import time

from test_launch_templates import error
from test_ssm import client


def book(default='PT1S'):
    return {
        'schemaVersion': '0.3',
        'parameters': {'Delay': {'type': 'String', 'default': default,
                                 'allowedPattern': 'PT[0-9]+S'}},
        'mainSteps': [{'name': 'pause', 'action': 'aws:sleep',
                       'inputs': {'Duration': '{{ Delay }}'}}],
    }


def execution(api, **kwargs):
    started = api.start_automation_execution(**kwargs)
    for _ in range(100):
        run = api.get_automation_execution(
            AutomationExecutionId=started['AutomationExecutionId'])['AutomationExecution']
        if run.get('StepExecutions'):
            return run
        time.sleep(0.05)
    raise AssertionError('Automation did not start its first step')


def test_automation_parameter_defaults_overrides_and_document_versions(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    api.create_document(Name='sleep-inputs', DocumentType='Automation', Content=json.dumps(book()))
    api.update_document(Name='sleep-inputs', DocumentVersion='$LATEST', Content=json.dumps(book('PT2S')))
    for version, expected in [('$DEFAULT', 'PT1S'), ('$LATEST', 'PT2S'), ('1', 'PT1S')]:
        run = execution(api, DocumentName='sleep-inputs', DocumentVersion=version)
        assert run['Parameters'] == {'Delay': [expected]}
        assert run['DocumentVersion'] == ('2' if version == '$LATEST' else '1')
        assert run['StepExecutions'][0]['Inputs']['Duration'] == expected
    run = execution(api, DocumentName='sleep-inputs', Parameters={'Delay': ['PT1S']}, DocumentVersion='2')
    assert run['StepExecutions'][0]['Inputs']['Duration'] == 'PT1S'
    error('InvalidDocumentVersion', api.start_automation_execution,
          DocumentName='sleep-inputs', DocumentVersion='999')
    error('InvalidDocument', api.start_automation_execution, DocumentName='missing-runbook')


def test_automation_rejects_unknown_missing_and_invalid_parameters(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    content = book()
    del content['parameters']['Delay']['default']
    api.create_document(Name='required-inputs', DocumentType='Automation', Content=json.dumps(content))
    for parameters in [{}, {'Unknown': ['PT1S']}, {'Delay': ['bad']}, {'Delay': ['PT1S', 'PT2S']}]:
        error('InvalidAutomationExecutionParametersException', api.start_automation_execution,
              DocumentName='required-inputs', Parameters=parameters)
    run = execution(api, DocumentName='required-inputs', Parameters={'Delay': ['PT1S']})
    assert run['StepExecutions'][0]['Inputs']['Duration'] == 'PT1S'


def test_automation_rejects_wrong_type_schema_and_duplicate_steps(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    api.create_document(Name='command-inputs', DocumentType='Command', Content=json.dumps(book()))
    error('InvalidDocument', api.start_automation_execution, DocumentName='command-inputs')
    wrong_schema = book()
    wrong_schema['schemaVersion'] = '2.2'
    duplicate = book()
    duplicate['mainSteps'] *= 2
    for name, content in [('wrong-schema', wrong_schema), ('duplicate-steps', duplicate)]:
        api.create_document(Name=name, DocumentType='Automation', Content=json.dumps(content))
        error('InvalidDocumentContent', api.start_automation_execution, DocumentName=name)


def test_automation_variable_interpolation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    content = book()
    content['variables'] = {'DelaySeconds': {'type': 'Integer', 'default': 1}}
    content['mainSteps'][0]['inputs']['Duration'] = 'PT{{ variable:DelaySeconds }}S'
    api.create_document(Name='variable-inputs', DocumentType='Automation', Content=json.dumps(content))
    run = execution(api, DocumentName='variable-inputs')
    assert run['StepExecutions'][0]['Inputs']['Duration'] == 'PT1S'
