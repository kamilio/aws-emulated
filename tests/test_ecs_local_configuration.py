"""Installed Bun configuration handoff with local mock secret values; no containers."""
import json
import os
import shutil
import subprocess
import time

import pytest
from test_sns import client


def stopped(ecs, task):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        result = ecs.describe_tasks(cluster='local', tasks=[task])['tasks'][0]
        if result['lastStatus'] == 'STOPPED':
            return result
        time.sleep(0.05)
    raise AssertionError('Installed configuration task did not stop')


def test_bundled_bun_shared_configuration_and_mock_secret(emulator, tmp_path):
    bun = shutil.which('bun')
    if not bun:
        pytest.skip('Install Bun to run the installed-program configuration scenario')
    source = tmp_path / 'configuration.ts'
    source.write_text('''import {writeFileSync,readFileSync} from "node:fs";
if (process.env.MODE === "init") {
  writeFileSync(process.env.AGENT_DURABLE_CONFIG!, JSON.stringify({value:process.env.DUMMY_CONFIGURATION,uid:process.getuid!()}));
} else {
  const config=JSON.parse(readFileSync(process.env.AGENT_DURABLE_CONFIG!,"utf8"));
  writeFileSync(process.env.RESULT!,JSON.stringify({...config,runtimeUid:process.getuid!()}));
}
''')
    subprocess.run([bun, 'build', '--target=bun', str(source), '--outfile', str(tmp_path / 'configuration.js')], check=True, capture_output=True)
    bundle = tmp_path / 'configuration.js'
    manifest = tmp_path / 'images.json'
    manifest.write_text(json.dumps({'configuration:local': {'entryPoint': [bun, str(bundle)], 'workingDirectory': str(tmp_path)}}))
    _, endpoint, _ = emulator('--ecs-local', str(manifest), '--docker', '/nonexistent/docker')
    ecs, secrets = client(endpoint, 'ecs'), client(endpoint, 'secretsmanager')
    ecs.create_cluster(clusterName='local')
    secret = secrets.create_secret(Name='local-configuration', SecretString='dummy-local-value')['ARN']
    result = tmp_path / 'result.json'
    containers = [
        {'name':'configuration','essential':False,'image':'configuration:local','user':'0','readonlyRootFilesystem':True,
         'entryPoint':['bun','--no-env-file',str(bundle)],
         'mountPoints':[{'sourceVolume':'configuration','containerPath':'/run/agent','readOnly':False}],
         'environment':[{'name':'MODE','value':'init'},{'name':'AGENT_DURABLE_CONFIG','value':'/run/agent/config.json'}],
         'secrets':[{'name':'DUMMY_CONFIGURATION','valueFrom':secret}]},
        {'name':'runtime','essential':True,'image':'configuration:local','user':'1000:1000','readonlyRootFilesystem':True,
         'entryPoint':['bun','--no-env-file',str(bundle)],
         'dependsOn':[{'containerName':'configuration','condition':'SUCCESS'}],
         'mountPoints':[{'sourceVolume':'configuration','containerPath':'/run/agent','readOnly':True}],
         'environment':[{'name':'AGENT_DURABLE_CONFIG','value':'/run/agent/config.json'},{'name':'RESULT','value':str(result)}]},
    ]
    definition = ecs.register_task_definition(family='configuration', networkMode='host', volumes=[{'name':'configuration'}], containerDefinitions=containers)['taskDefinition']['taskDefinitionArn']
    task = ecs.run_task(cluster='local', taskDefinition=definition)['tasks'][0]['taskArn']
    final = stopped(ecs, task)
    assert all(container['exitCode'] == 0 for container in final['containers'])
    assert json.loads(result.read_text()) == {'value':'dummy-local-value','uid':os.getuid(),'runtimeUid':os.getuid()}
    # A missing local reference fails initialization and never starts the runtime.
    result.unlink()
    secrets.delete_secret(SecretId=secret, ForceDeleteWithoutRecovery=True)
    task = ecs.run_task(cluster='local', taskDefinition=definition)['tasks'][0]['taskArn']
    final = stopped(ecs, task)
    assert final['stopCode'] == 'TaskFailedToStart'
    assert 'ResourceInitializationError' in final['stoppedReason']
    assert not result.exists()
