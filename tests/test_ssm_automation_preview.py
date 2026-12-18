import json

from test_launch_templates import error
from test_ssm import client


def runbook():
    return {
        'schemaVersion': '0.3',
        'parameters': {'Name': {'type': 'String', 'default': '/preview/value'}},
        'mainSteps': [
            {'name': 'read', 'action': 'aws:executeAwsApi',
             'inputs': {'Service': 'ssm', 'Api': 'GetParameter', 'Name': '{{ Name }}'}},
            {'name': 'write', 'action': 'aws:executeAwsApi',
             'inputs': {'Service': 'ssm', 'Api': 'PutParameter', 'Name': '{{ Name }}',
                        'Type': 'String', 'Value': 'changed', 'Overwrite': True}},
            {'name': 'invoke', 'action': 'aws:invokeLambdaFunction',
             'inputs': {'FunctionName': 'preview-function-does-not-exist'}},
        ],
    }


def test_preview_classifies_without_execution_and_survives_restart(emulator):
    process, endpoint, _ = emulator()
    ssm = client(endpoint)
    ssm.put_parameter(Name='/preview/value', Type='String', Value='original')
    ssm.create_document(Name='preview-actions', DocumentType='Automation',
                        Content=json.dumps(runbook()))
    preview_id = ssm.start_execution_preview(DocumentName='preview-actions')['ExecutionPreviewId']
    result = ssm.get_execution_preview(ExecutionPreviewId=preview_id)
    assert result['ExecutionPreviewId'] == preview_id
    assert result['Status'] == 'Success'
    assert result['EndedAt'] is not None
    assert result['ExecutionPreview']['Automation']['StepPreviews'] == {
        'NonMutating': 1, 'Mutating': 1, 'Undetermined': 1,
    }
    parameter = ssm.get_parameter(Name='/preview/value')['Parameter']
    assert parameter['Value'] == 'original'
    assert parameter['Version'] == 1
    assert ssm.describe_automation_executions()['AutomationExecutionMetadataList'] == []
    for other in (client(endpoint, account='111222333444'),
                  client(endpoint, region='us-west-2')):
        error('ResourceNotFoundException', other.get_execution_preview,
              ExecutionPreviewId=preview_id)
    process.kill()
    process.wait(timeout=10)
    emulator()
    restored = ssm.get_execution_preview(ExecutionPreviewId=preview_id)
    for field in ('ExecutionPreviewId', 'Status', 'EndedAt', 'ExecutionPreview'):
        assert restored[field] == result[field]
    assert ssm.get_parameter(Name='/preview/value')['Parameter']['Version'] == 1
    assert ssm.describe_automation_executions()['AutomationExecutionMetadataList'] == []


def test_preview_selects_default_latest_and_numbered_versions(emulator):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    content = runbook()
    content['mainSteps'] = content['mainSteps'][:1]
    ssm.create_document(Name='preview-versions', DocumentType='Automation',
                        Content=json.dumps(content))
    ssm.update_document(Name='preview-versions', DocumentVersion='$LATEST',
                        Content=json.dumps(runbook()))
    for version, expected in [(None, 0), ('$DEFAULT', 0), ('$LATEST', 1), ('1', 0), ('2', 1)]:
        arguments = {'DocumentName': 'preview-versions'}
        if version is not None:
            arguments['DocumentVersion'] = version
        preview_id = ssm.start_execution_preview(**arguments)['ExecutionPreviewId']
        result = ssm.get_execution_preview(ExecutionPreviewId=preview_id)
        assert result['Status'] == 'Success'
        counts = result['ExecutionPreview']['Automation']['StepPreviews']
        assert counts['NonMutating'] == 1
        assert counts.get('Mutating', 0) == expected
        assert counts.get('Undetermined', 0) == expected
    error('ParameterNotFound', ssm.get_parameter, Name='/preview/value')
    assert ssm.describe_automation_executions()['AutomationExecutionMetadataList'] == []


def test_preview_validates_document_and_required_parameters(emulator):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    error('ValidationException', ssm.start_execution_preview, DocumentName='missing-runbook')
    content = runbook()
    del content['parameters']['Name']['default']
    ssm.create_document(Name='preview-required', DocumentType='Automation',
                        Content=json.dumps(content))
    error('ValidationException', ssm.start_execution_preview, DocumentName='preview-required')
    preview_id = ssm.start_execution_preview(
        DocumentName='preview-required',
        ExecutionInputs={'Automation': {'Parameters': {'Name': ['/preview/required']}}},
    )['ExecutionPreviewId']
    assert ssm.get_execution_preview(ExecutionPreviewId=preview_id)['Status'] == 'Success'
    error('ParameterNotFound', ssm.get_parameter, Name='/preview/required')
    error('ResourceNotFoundException', ssm.get_execution_preview,
          ExecutionPreviewId='00000000-0000-0000-0000-000000000000')


def test_preview_targets_validate_every_row_and_count_distinct_locations(emulator):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    content = runbook()
    content['parameters']['Operation'] = {'type': 'String', 'allowedValues': ['GetParameter', 'PutParameter']}
    content['mainSteps'] = content['mainSteps'][:1]
    content['mainSteps'][0]['inputs']['Api'] = '{{ Operation }}'
    ssm.create_document(Name='preview-targets', DocumentType='Automation',
                        TargetType='/AWS::SSM::Parameter', Content=json.dumps(content))

    def start(**fields):
        return ssm.start_execution_preview(DocumentName='preview-targets',
                                           ExecutionInputs={'Automation': fields})['ExecutionPreviewId']

    locations = [{'Accounts': ['111111111111', '222222222222'], 'Regions': ['us-east-1']},
                 {'Accounts': ['222222222222'], 'Regions': ['us-west-2', 'us-east-1']}]
    targets = [{'Key': 'ParameterValues', 'Values': ['/one', '/two']}]
    first = start(Parameters={'Operation': ['GetParameter']}, TargetParameterName='Name',
                  Targets=targets, TargetLocations=locations)
    details = ssm.get_execution_preview(ExecutionPreviewId=first)['ExecutionPreview']['Automation']
    assert details['Regions'] == ['us-east-1', 'us-west-2']
    assert details['TotalAccounts'] == 2
    assert details['TargetPreviews'] == [{'Count': 2, 'TargetType': '/AWS::SSM::Parameter'}]
    assert details['StepPreviews'] == {'NonMutating': 1}
    maps = [{'Name': ['/one', '/two'], 'Operation': ['GetParameter', 'PutParameter']}]
    second = start(TargetMaps=maps)
    mixed = ssm.get_execution_preview(ExecutionPreviewId=second)['ExecutionPreview']['Automation']
    assert mixed['TargetPreviews'] == details['TargetPreviews']
    assert mixed['StepPreviews'] == {'Undetermined': 1}
    error('ValidationException', start, TargetMaps=maps, Targets=targets, TargetParameterName='Name')
    error('ValidationException', start, Targets=targets)
    error('ValidationException', start, TargetMaps=[{'Name': ['/one'], 'Operation': ['GetParameter', 'PutParameter']}])
    error('ValidationException', start, TargetMaps=[{'Operation': ['GetParameter', 'Unknown']}])
    assert ssm.describe_automation_executions()['AutomationExecutionMetadataList'] == []
