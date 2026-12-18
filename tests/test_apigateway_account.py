from test_apigateway import start
from test_apigatewayv2 import error
from test_sns import client


def test_account_settings(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway', account='111111111111')
    patch = {'op': 'replace', 'path': '/cloudwatchRoleArn'}
    arn = 'arn:aws:iam::111111111111:role/service-role/gateway'
    feature = {'op': 'add', 'path': '/features', 'value': 'UsagePlans'}
    result = api.update_account(patchOperations=[dict(patch, value=arn), feature])
    assert result['features'] == ['UsagePlans']
    assert result['cloudwatchRoleArn'] == arn
    process.kill()
    process.wait(timeout=10)
    start(emulator)
    assert api.get_account()['cloudwatchRoleArn'] == arn
    for other in [client(endpoint, 'apigateway', account='222222222222'),
                  client(endpoint, 'apigateway', account='111111111111', region='eu-west-1')]:
        assert 'cloudwatchRoleArn' not in other.get_account()
    for invalid in [dict(patch, value='invalid'), dict(patch, value=arn.replace('1', '2')),
                    dict(feature, op='remove'), dict(patch, path='/throttleSettings')]:
        error('BadRequestException', api.update_account,
              patchOperations=[dict(patch, value=arn + '2'), invalid])
        assert api.get_account()['cloudwatchRoleArn'] == arn
    for clear in [patch, dict(patch, value='')]:
        api.update_account(patchOperations=[dict(patch, value=arn + '2')])
        assert api.get_account()['cloudwatchRoleArn'] == arn + '2'
        assert 'cloudwatchRoleArn' not in api.update_account(patchOperations=[clear])
        assert 'cloudwatchRoleArn' not in api.get_account()
