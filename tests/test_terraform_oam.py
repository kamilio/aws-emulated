"""Cross-account OAM resources through ordinary Terraform AWS provider lifecycles."""
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from test_oam import client, SOURCE, METRIC


@pytest.mark.parametrize('version', ['5.100.0', '6.74.0'])
def test_sink_policy_link_import_update_restart_and_destroy(emulator, tmp_path, monkeypatch, version):
    binary = os.environ.get('AWS_MOCK_OAM_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    monitor = client(endpoint); source = client(endpoint, SOURCE)
    work = tmp_path/'terraform'; shutil.copytree('tests/terraform/oam', work)
    temporary = tmp_path.parent/'scratch'; temporary.mkdir(exist_ok=True); monkeypatch.setenv('TMPDIR', str(temporary))
    main = work/'main.tf'; main.write_text(main.read_text().replace('= 6.74.0', '= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    terraform = str(Path('.tools/terraform').resolve())
    variables = ['-var=endpoint='+endpoint]
    def run(*args):
        supplied = [] if args[0] == 'init' else variables
        result = subprocess.run([terraform,args[0],'-input=false','-no-color',*supplied,*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly'); run('apply','-auto-approve')
    outputs = json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work))
    sink = outputs['sink']['value']; link = outputs['link']['value']
    assert source.get_link(Identifier=link)['Label'] == SOURCE
    assert source.get_link(Identifier=link)['LinkConfiguration'] == {'MetricConfiguration':{'Filter':"Namespace LIKE 'App/%'"},'LogGroupConfiguration':{'Filter':"LogGroupName LIKE '/app/%'"}}
    assert monitor.list_attached_links(SinkIdentifier=sink)['Items'][0]['LinkArn'] == link
    assert 'No changes' in run('plan','-detailed-exitcode')
    for resource, identifier in [('aws_oam_sink.monitoring',sink),('aws_oam_sink_policy.source',sink),('aws_oam_link.application',link)]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        run('import',resource,identifier)
        assert 'No changes' in run('plan','-detailed-exitcode')
    variables += ['-var=revision=two','-var=filters=false','-var=resource_types=["AWS::CloudWatch::Metric"]']
    run('apply','-auto-approve')
    current = source.get_link(Identifier=link)
    assert current['ResourceTypes'] == [METRIC] and 'LinkConfiguration' not in current
    assert current['Tags'] == {'ManagedBy':'Terraform','Revision':'two'}
    assert monitor.get_sink(Identifier=sink)['Tags'] == current['Tags']
    assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=15);emulator(executable=binary)
    assert source.get_link(Identifier=link)['Id'] == current['Id']
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert monitor.list_sinks()['Items'] == source.list_links()['Items'] == []
