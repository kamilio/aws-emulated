import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_route53 import client


def test_terraform_route53_zone_records_import_update_restart_destroy(emulator,tmp_path):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    process,endpoint,_=emulator();api=client(endpoint)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/route53',work)
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,(result.stdout+result.stderr)[-10000:]
        return result.stdout+result.stderr
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    variables=['-var=endpoint='+endpoint]
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    first=output();assert first['zone']==first['selected']
    assert api.get_hosted_zone(Id=first['zone'])['HostedZone']['ResourceRecordSetCount']==6
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    for resource,identifier in [('aws_route53_zone.app',first['zone']),('aws_route53_record.app',first['zone']+'_'+first['address'].rstrip('.')+'_A')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,capture_output=True,check=True)
        run('import',*variables,resource,identifier)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=revision=two','-var=ttl=120'];run('apply','-auto-approve',*variables)
    assert output()==first
    records=api.list_resource_record_sets(HostedZoneId=first['zone'])['ResourceRecordSets']
    assert '"revision two"' in {v['Value'] for r in records if r['Type']=='TXT' for v in r['ResourceRecords']}
    assert next(r for r in records if r['Name'].rstrip('.')==first['address'].rstrip('.'))['TTL']==120
    process.kill();process.wait(timeout=10);emulator()
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    assert api.list_hosted_zones()['HostedZones']==[]
