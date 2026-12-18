import json
import time

import pytest

from test_ssm import client
from test_ssm_automation_actions import complete, execution, start
from test_stepfunctions import client as workflow_client, machine


def workflow_step(arn, **options):
    return dict(name='workflow', action='aws:executeStateMachine',
                inputs={'stateMachineArn': arn, 'input': '{"hello":"world"}',
                        'name': 'automation-child'}, **options)


def child_started(api, run):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        result = execution(api, run)
        steps = result.get('StepExecutions', [])
        if steps and steps[0].get('Outputs', {}).get('executionArn'):
            return steps[0]['Outputs']['executionArn'][0]
        time.sleep(0.05)
    raise AssertionError('Automation did not start its workflow')


def test_automation_executes_state_machine_and_exposes_outputs(emulator):
    _, endpoint, _ = emulator()
    api, workflows = client(endpoint), workflow_client(endpoint)
    arn = machine(workflows)['stateMachineArn']
    run = start(api, 'execute-workflow', [workflow_step(arn)])
    result = complete(api, run)
    assert result['AutomationExecutionStatus'] == 'Success'
    outputs = result['StepExecutions'][0]['Outputs']
    assert outputs['status'] == ['SUCCEEDED']
    assert json.loads(outputs['output'][0]) == {'hello': 'world'}
    child = workflows.describe_execution(executionArn=outputs['executionArn'][0])
    assert child['name'] == 'automation-child'
    assert json.loads(child['input']) == {'hello': 'world'}
    assert len(workflows.list_executions(stateMachineArn=arn)['executions']) == 1


def test_automation_reports_child_failure(emulator):
    _, endpoint, _ = emulator()
    api, workflows = client(endpoint), workflow_client(endpoint)
    arn = machine(workflows, {'Fail': {'Type': 'Fail', 'Error': 'ExpectedFailure',
                                     'Cause': 'workflow failure fixture'}})['stateMachineArn']
    run = start(api, 'failed-workflow', [workflow_step(arn)])
    result = complete(api, run)
    assert result['AutomationExecutionStatus'] == 'Failed'
    step = result['StepExecutions'][0]
    assert step['Outputs']['status'] == ['FAILED']
    assert 'ExpectedFailure' in step['FailureMessage']


@pytest.mark.parametrize('cancel', [True, False])
def test_automation_stop_and_timeout_cancel_state_machine(emulator, cancel):
    _, endpoint, _ = emulator()
    api, workflows = client(endpoint), workflow_client(endpoint)
    arn = machine(workflows, {'Wait': {'Type': 'Wait', 'Seconds': 60, 'End': True}})['stateMachineArn']
    step = workflow_step(arn, timeoutSeconds=30 if cancel else 2)
    run = start(api, 'cancel-workflow', [step])
    child = child_started(api, run)
    assert workflows.describe_execution(executionArn=child)['status'] == 'RUNNING'
    if cancel:
        api.stop_automation_execution(AutomationExecutionId=run)
    result = complete(api, run)
    assert result['AutomationExecutionStatus'] == ('Cancelled' if cancel else 'TimedOut')
    assert workflows.describe_execution(executionArn=child)['status'] == 'ABORTED'


def test_runbook_exports_and_reuses_child_outputs(emulator):
    _, endpoint, _ = emulator()
    api, workflows = client(endpoint), workflow_client(endpoint)
    arn = machine(workflows)['stateMachineArn']
    api.create_document(Name='reuse-output', DocumentType='Automation', Content=json.dumps({
        'schemaVersion': '0.3', 'outputs': ['workflow.output', 'workflow.name'],
        'variables': {'child': {'type': 'String', 'default': 'pending'}},
        'mainSteps': [workflow_step(arn), {
            'name': 'remember', 'action': 'aws:updateVariable',
            'inputs': {'Name': 'variable:child', 'Value': '{{ workflow.name }}'},
        }],
    }))
    preview = api.start_execution_preview(DocumentName='reuse-output')
    result = api.get_execution_preview(ExecutionPreviewId=preview['ExecutionPreviewId'])
    assert result['ExecutionPreview']['Automation']['StepPreviews'] == {'Undetermined': 1, 'NonMutating': 1}
    assert workflows.list_executions(stateMachineArn=arn)['executions'] == []
    run = api.start_automation_execution(DocumentName='reuse-output')['AutomationExecutionId']
    result = complete(api, run)
    assert result['AutomationExecutionStatus'] == 'Success'
    assert result['Outputs']['workflow.name'] == result['Variables']['child'] == ['automation-child']
    assert json.loads(result['Outputs']['workflow.output'][0]) == {'hello': 'world'}


def test_express_fails_before_launch(emulator):
    _, endpoint, _ = emulator()
    api, workflows = client(endpoint), workflow_client(endpoint)
    arn = machine(workflows, type='EXPRESS')['stateMachineArn']
    result = complete(api, start(api, 'unsupported-express', [workflow_step(arn)]))
    assert result['AutomationExecutionStatus'] == 'Failed'
    assert 'Express' in result['FailureMessage']


def test_state_manager_association_tracks_child_workflow(emulator):
    _, endpoint, _ = emulator()
    api, workflows = client(endpoint), workflow_client(endpoint)
    arn = machine(workflows)['stateMachineArn']
    api.create_document(Name='association-workflow', DocumentType='Automation', Content=json.dumps({
        'schemaVersion': '0.3', 'mainSteps': [workflow_step(arn)],
    }))
    association = api.create_association(Name='association-workflow')['AssociationDescription']['AssociationId']
    run = api.describe_association_executions(AssociationId=association)['AssociationExecutions'][0]
    target = api.describe_association_execution_targets(
        AssociationId=association, ExecutionId=run['ExecutionId'])['AssociationExecutionTargets'][0]
    automation = complete(api, target['OutputSource']['OutputSourceId'])
    assert automation['AutomationExecutionStatus'] == 'Success'
    child = workflows.describe_execution(executionArn=automation['StepExecutions'][0]['Outputs']['executionArn'][0])
    assert json.loads(child['output']) == {'hello': 'world'}
    assert api.describe_association(AssociationId=association)['AssociationDescription']['Overview']['Status'] == 'Success'
