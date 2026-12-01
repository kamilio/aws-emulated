import base64
import concurrent.futures
import json
import os
import subprocess
import time

import pytest
from botocore.exceptions import BotoCoreError, ClientError

from test_lambda_runtime import client, containers, create, deployment, invoke
from test_logs import client as logs_client

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires official Lambda runtimes and Docker')


def events(api, group):
    return [event for page in api.get_paginator('filter_log_events').paginate(logGroupName=group) for event in page['events']]


def test_lambda_logs_text_background_unicode_restart_and_deletion(emulator, name):
    process, endpoint, database = emulator()
    api, logs = client(endpoint), logs_client(endpoint)
    source = '''import json, os, sys, threading, time
print("initialization-output", flush=True)
def handler(event, context):
 print("stdout-"+event["marker"], flush=True)
 print("stderr-"+event["marker"], file=sys.stderr, flush=True)
 if event.get("large"): print("界" * 100000, flush=True)
 if event.get("after_crash"):
  data = json.dumps({"message":"界" * 10000}, ensure_ascii=False)
  sys.stdout.write(data[:10000]); sys.stdout.flush()
  time.sleep(2)
  sys.stdout.write(data[10000:]+"\\n"); sys.stdout.flush()
  print("recovered-after-crash", flush=True)
 if event.get("background"):
  def background():
   time.sleep(1)
   print("background-output", flush=True)
  threading.Thread(target=background, daemon=True).start()
 return {"group":os.environ["AWS_LAMBDA_LOG_GROUP_NAME"],"stream":os.environ["AWS_LAMBDA_LOG_STREAM_NAME"]}
'''
    config = create(api, name, source)
    group = '/aws/lambda/' + name
    assert config['LoggingConfig'] == {'LogFormat':'Text','LogGroup':group}
    response, value = invoke(api, name, {'marker':'first','large':True,'background':True}, LogType='Tail')
    assert 'FunctionError' not in response
    assert value['group'] == group
    tail = base64.b64decode(response['LogResult'])
    assert len(tail) <= 4096 and b'REPORT RequestId:' in tail
    deadline = time.monotonic() + 10
    while True:
        before = events(logs, group)
        if any('background-output' in e['message'] for e in before):break
        assert time.monotonic() < deadline
        time.sleep(.2)
    text = ''.join(e['message'] for e in before)
    assert text.count('界') == 100000
    for message in ['initialization-output','stdout-first','stderr-first','background-output']:
        assert text.count(message) == 1
    assert all(e['logStreamName'] == value['stream'] for e in before)
    for prefix in ['START RequestId:', 'END RequestId:', 'REPORT RequestId:']:
        assert text.count(prefix) == 1
    invoke(api, name, {'marker':'second'})
    with concurrent.futures.ThreadPoolExecutor() as pool:
        invocation = pool.submit(invoke, api, name, {'marker':'crashing','after_crash':True})
        deadline = time.monotonic() + 10
        while True:
            before = events(logs, group)
            if any('stdout-crashing' in e['message'] for e in before):break
            assert time.monotonic() < deadline
            time.sleep(.05)
        assert not any('recovered-after-crash' in e['message'] for e in before)
        process.kill();process.wait(timeout=10)
        with pytest.raises(BotoCoreError):invocation.result(timeout=10)
    owned = containers(database)
    assert len(owned) == 1
    deadline = time.monotonic() + 10
    while b'recovered-after-crash' not in subprocess.check_output(['docker','logs',owned[0]],stderr=subprocess.STDOUT):
        assert time.monotonic() < deadline
        time.sleep(.1)
    emulator()
    after = events(logs, group)
    assert {e['eventId'] for e in before} <= {e['eventId'] for e in after}
    text = ''.join(e['message'] for e in after)
    for message in ['initialization-output','stdout-first','stderr-first','stdout-second','stderr-second','background-output','recovered-after-crash']:
        assert text.count(message) == 1
    assert any(e['message'].startswith('{') and json.loads(e['message']) == {'message':'界' * 10000} for e in after)
    assert containers(database) == []
    invoke(api, name, {'marker':'third'})
    api.delete_function(FunctionName=name)
    assert containers(database) == []
    assert len(logs.describe_log_streams(logGroupName=group)['logStreams']) == 2
    assert 'stdout-third' in ''.join(e['message'] for e in events(logs, group))


def test_lambda_json_logging_levels_versions_and_config_validation(emulator, name):
    _, endpoint, _ = emulator()
    api, logs = client(endpoint), logs_client(endpoint)
    group = '/custom/' + name
    source = '''import logging
logger = logging.getLogger()
def handler(event, context):
 logger.debug("debug-record")
 logger.info("info-record")
 logger.warning("warning-record")
 logger.error("error-record")
 if event.get("large"): logger.error("界" * 20000)
 return {"errorType":"Sandbox.Timedout","errorMessage":"successful application data"}
'''
    create(api, name, source, Publish=True, LoggingConfig={'LogFormat':'JSON','ApplicationLogLevel':'WARN','SystemLogLevel':'INFO','LogGroup':group})
    response, value = invoke(api, name, Qualifier='1', LogType='Tail')
    assert 'FunctionError' not in response
    assert value['errorType'] == 'Sandbox.Timedout'
    records = [json.loads(e['message']) for e in events(logs, group)]
    assert [r['message'] for r in records if 'message' in r] == ['warning-record','error-record']
    reports = [r for r in records if r.get('type') == 'platform.report']
    assert len(reports) == 1 and reports[0]['record']['status'] == 'success'
    assert reports[0]['record']['metrics']['memorySizeMB'] == 256
    filtered = logs.filter_log_events(logGroupName=group, filterPattern='{ $.type = "platform.report" && $.record.status = "success" && $.record.metrics.memorySizeMB = 256 }')
    assert [json.loads(e['message']) for e in filtered['events']] == reports
    assert reports[0]['record']['metrics']['billedDurationMs'] >= reports[0]['record']['metrics']['durationMs']
    invoke(api, name, {'large':True}, Qualifier='1')
    # Native stdout delivery is asynchronous, including after Invoke returns.
    deadline = time.monotonic() + 15
    while not any(json.loads(e['message']).get('message') == '界' * 20000 for e in events(logs, group)):
        assert time.monotonic() < deadline, events(logs, group)
        time.sleep(.1)
    stream = logs.describe_log_streams(logGroupName=group)['logStreams'][0]['logStreamName']
    assert '/' + name + '[1]' in stream
    api.update_function_configuration(FunctionName=name, LoggingConfig={'LogFormat':'JSON','ApplicationLogLevel':'ERROR','SystemLogLevel':'WARN','LogGroup':group})
    invoke(api, name)
    latest = [json.loads(e['message']) for e in events(logs, group) if '[$LATEST]' in e['logStreamName']]
    assert len(latest) == 1 and latest[0]['message'] == 'error-record'
    revision = api.get_function_configuration(FunctionName=name)['RevisionId']
    for invalid in [{'LogFormat':'Text','SystemLogLevel':'INFO'},{'LogFormat':'JSON','ApplicationLogLevel':'BOGUS'},{'LogGroup':'aws/invalid'}]:
        with pytest.raises(ClientError, match='InvalidParameterValueException'):
            api.update_function_configuration(FunctionName=name, LoggingConfig=invalid)
        assert api.get_function_configuration(FunctionName=name)['RevisionId'] == revision
    reset = api.update_function_configuration(FunctionName=name, LoggingConfig={'LogFormat':'Text'})
    assert reset['LoggingConfig'] == {'LogFormat':'Text','LogGroup':'/aws/lambda/'+name}
    assert api.get_function_configuration(FunctionName=name, Qualifier='1')['LoggingConfig']['LogGroup'] == group
    invoke(api, name)
    assert logs.describe_log_streams(logGroupName='/aws/lambda/'+name)['logStreams']
    api.delete_function(FunctionName=name)


def test_lambda_logs_init_error_timeout_exit_and_shutdown(emulator, name):
    process, endpoint, database = emulator()
    api, logs = client(endpoint), logs_client(endpoint)
    group = '/aws/lambda/' + name
    create(api, name, 'print("before-init-error", flush=True)\nraise ValueError("initialization-failed")\n')
    response, _ = invoke(api, name, LogType='Tail')
    assert response['FunctionError'] == 'Unhandled'
    assert b'INIT_REPORT' in base64.b64decode(response['LogResult'])
    text = ''.join(e['message'] for e in events(logs, group))
    assert 'before-init-error' in text and 'INIT_REPORT' in text and 'initialization-failed' in text
    api.update_function_code(FunctionName=name, ZipFile=deployment('import os,time\ndef handler(event,context):\n print("before-"+event["action"],flush=True)\n if event["action"]=="timeout":time.sleep(10)\n if event["action"]=="exit":os._exit(17)\n return "done"\n'))
    api.update_function_configuration(FunctionName=name, Timeout=1)
    for action in ['timeout','exit']:
        response, _ = invoke(api, name, {'action':action})
        assert response['FunctionError'] == 'Unhandled'
        assert containers(database) == []
    invoke(api, name, {'action':'shutdown'})
    process.terminate();process.wait(timeout=30)
    assert containers(database) == []
    emulator()
    text = ''.join(e['message'] for e in events(logs, group))
    assert 'Task timed out' in text and 'Runtime exited' in text
    for marker in ['before-timeout','before-exit','before-shutdown']:
        assert text.count(marker) == 1
    api.delete_function(FunctionName=name)


def test_lambda_terraform_logging_configuration_and_persistent_events(emulator, tmp_path):
    import shutil
    from pathlib import Path
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    process, endpoint, _ = emulator()
    api, logs = client(endpoint), logs_client(endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/lambda', work)
    main = work / 'main.tf'
    main.write_text(main.read_text().replace('lambda = var.endpoint','lambda = var.endpoint\n    cloudwatchlogs = var.endpoint').replace('  publish          = true', '''  publish          = true
  logging_config {
    log_format            = "JSON"
    log_group             = aws_cloudwatch_log_group.app.name
    application_log_level = var.application_level
    system_log_level      = "INFO"
  }''') + '''
variable "application_level" { default = "WARN" }
resource "aws_cloudwatch_log_group" "app" {
  name              = "/local/terraform-function"
  retention_in_days = 7
  tags              = { Team = var.value }
}
''')
    (work / 'function.zip').write_bytes(deployment('import logging\ndef handler(event, context):\n logging.warning("terraform-warning")\n logging.error("terraform-error")\n return "ok"\n'))
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    run('init', '-lockfile=readonly')
    variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    outputs = json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work))
    name = outputs['function_name']['value']
    version = outputs['version']['value']
    invoke(api,name,Qualifier=version)
    group = '/local/terraform-function'
    initial = events(logs,group)
    assert [json.loads(e['message'])['message'] for e in initial if '"message"' in e['message']] == ['terraform-warning','terraform-error']
    process.kill();process.wait(timeout=10);emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=application_level=ERROR','-var=value=staging']
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    invoke(api,name)
    latest = [json.loads(e['message']) for e in events(logs,group) if '[$LATEST]' in e['logStreamName']]
    assert [r['message'] for r in latest if 'message' in r] == ['terraform-error']
    assert api.get_function_configuration(FunctionName=name,Qualifier=version)['LoggingConfig']['ApplicationLogLevel'] == 'WARN'
    assert logs.describe_log_groups(logGroupNamePrefix=group)['logGroups'][0]['retentionInDays'] == 7
    assert logs.list_tags_log_group(logGroupName=group)['tags'] == {'Environment':'local','Team':'staging'}
    run('destroy','-auto-approve',*variables)
    assert logs.describe_log_groups(logGroupNamePrefix=group)['logGroups'] == []


def test_lambda_log_delivery_failure_retains_output_and_retries_recovery(emulator, name, tmp_path):
    import shlex
    block = tmp_path / 'block-log-read'
    wrapper = tmp_path / 'docker-with-log-failure'
    wrapper.write_text('#!/bin/sh\nif [ "$1" = system ] && [ -f ' + shlex.quote(str(block)) + ' ]; then exit 1; fi\nexec docker "$@"\n')
    wrapper.chmod(0o700)
    block.touch()
    process, endpoint, database = emulator('--lambda-docker','--docker', str(wrapper))
    api, logs = client(endpoint), logs_client(endpoint)
    group = '/aws/lambda/' + name
    create(api, name, 'def handler(event, context):\n print("retained-output",flush=True)\n return "ok"\n')
    assert invoke(api,name)[1] == 'ok'
    assert 'retained-output' not in ''.join(e['message'] for e in events(logs,group))
    process.terminate();process.wait(timeout=30)
    assert len(containers(database)) == 1
    emulator()
    assert len(containers(database)) == 1
    block.unlink()
    replacement = name + '-retry'
    create(api,replacement)
    invoke(api,replacement)
    assert ''.join(e['message'] for e in events(logs,group)).count('retained-output') == 1
    assert len(containers(database)) == 1
    api.delete_function(FunctionName=replacement)
    api.delete_function(FunctionName=name)
    assert containers(database) == []


def test_lambda_runtime_logs_publish_filtered_metrics_without_replaying(emulator, name):
    from test_cloudwatch_metrics import client as metrics_client
    from test_logs_metrics import definition, points
    process, endpoint, _ = emulator()
    api, logs, cw = client(endpoint), logs_client(endpoint), metrics_client(endpoint)
    group = '/aws/lambda/' + name
    logs.create_log_group(logGroupName=group)
    logs.put_metric_filter(**definition(group=group, pattern='"ERROR measured"'))
    create(api, name, 'def handler(event, context):\n print("ERROR measured", flush=True)\n return "ok"\n')
    assert invoke(api, name)[1] == 'ok'
    deadline = time.monotonic() + 10
    while not points(cw) and time.monotonic() < deadline: time.sleep(.1)
    assert sum(p['Sum'] for p in points(cw)) == 1
    process.kill(); process.wait(timeout=10); emulator()
    assert sum(p['Sum'] for p in points(cw)) == 1
    assert invoke(api, name)[1] == 'ok'
    deadline = time.monotonic() + 10
    while sum(p['Sum'] for p in points(cw)) < 2 and time.monotonic() < deadline: time.sleep(.1)
    assert sum(p['Sum'] for p in points(cw)) == 2
    api.delete_function(FunctionName=name)
