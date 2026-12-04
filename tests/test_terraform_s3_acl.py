import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_s3_bucket_acl import acl, DELIVERY
from test_s3_object_acl import acl as object_acl
from test_sns import client


@pytest.mark.parametrize('version', ['6.74.0','5.100.0'])
def test_bucket_acl_import_update_restart_drift_and_destroy(emulator,tmp_path,version):
    process, endpoint, _ = emulator(); api = client(endpoint,'s3')
    work = tmp_path/'terraform'; shutil.copytree('tests/terraform/s3-acl',work)
    config = work/'main.tf'; config.write_text(config.read_text().replace('= 6.74.0','= '+version))
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    values = {'endpoint':endpoint}; variables = work/'terraform.tfvars.json'; variables.write_text(json.dumps(values))
    terraform = str(Path('.tools/terraform').resolve())
    def run(*args):
        result = subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,capture_output=True,text=True,timeout=180)
        assert result.returncode == 0, (result.stdout+result.stderr)[-18000:]
        return result.stdout
    run('init','-lockfile=readonly'); run('apply','-auto-approve')
    initial = {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    assert len(acl(api,'canned-log-acl')['Grants']) == 3
    assert any(g['Grantee'].get('ID') == DELIVERY and g['Permission'] == 'FULL_CONTROL' for g in acl(api,'explicit-log-acl')['Grants'])
    assert object_acl(api,'canned-log-acl','application.txt')['Grants'][-1]['Grantee']['URI'].endswith('/AllUsers')
    assert 'No changes' in run('plan','-detailed-exitcode')
    for resource,identifier in [('aws_s3_bucket.canned','canned-log-acl'),('aws_s3_bucket.explicit','explicit-log-acl'),
            ('aws_s3_bucket_ownership_controls.canned','canned-log-acl'),('aws_s3_bucket_ownership_controls.explicit','explicit-log-acl'),
            ('aws_s3_bucket_acl.canned',initial['canned_bucket']+',log-delivery-write'),('aws_s3_bucket_acl.explicit',initial['explicit_bucket']),
            ('aws_s3_object.application','canned-log-acl/application.txt')]:
        subprocess.check_call([terraform,'state','rm',resource],cwd=work,stdout=subprocess.DEVNULL)
        run('import',resource,identifier)
    # Import cannot recover the original content and canned ACL configuration.
    run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    values.update(canned='private',permission='READ',ownership='ObjectWriter',object_acl='authenticated-read'); variables.write_text(json.dumps(values))
    run('apply','-auto-approve')
    assert object_acl(api,'canned-log-acl','application.txt')['Grants'][-1]['Grantee']['URI'].endswith('/AuthenticatedUsers')
    assert api.get_object(Bucket='canned-log-acl',Key='application.txt')['Body'].read() == b'persistent application data'
    # The provider encodes canned ACL selection in its Terraform resource ID.
    state = json.loads(subprocess.check_output([terraform,'show','-json'],cwd=work))
    resource = next(r for r in state['values']['root_module']['resources'] if r['address'] == 'aws_s3_bucket_acl.canned')
    assert resource['values']['id'] == 'canned-log-acl,private'
    assert len(acl(api,'canned-log-acl')['Grants']) == 1
    assert any(g['Grantee'].get('ID') == DELIVERY and g['Permission'] == 'READ' for g in acl(api,'explicit-log-acl')['Grants'])
    process.kill(); process.wait(timeout=10); emulator()
    assert object_acl(api,'canned-log-acl','application.txt')['Grants'][-1]['Grantee']['URI'].endswith('/AuthenticatedUsers')
    assert 'No changes' in run('plan','-detailed-exitcode')
    api.put_bucket_acl(Bucket='explicit-log-acl',ACL='private')
    run('apply','-auto-approve')
    assert any(g['Grantee'].get('ID') == DELIVERY and g['Permission'] == 'READ' for g in acl(api,'explicit-log-acl')['Grants'])
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve'); assert not api.list_buckets()['Buckets']
