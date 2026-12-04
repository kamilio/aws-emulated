"""Terraform provisions archived objects and preserves class/version state through imports."""
import json
from pathlib import Path
import shutil
import subprocess

import pytest
from test_sns import client
from test_s3_bucket_acl import rejected


@pytest.mark.parametrize('version',['6.74.0','5.100.0'])
def test_storage_class_import_restore_update_restart_and_destroy(emulator,tmp_path,version):
    process,endpoint,_=emulator();api=client(endpoint,'s3')
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/s3-storage',work)
    config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+version))
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    terraform=str(Path('.tools/terraform').resolve());variables={'endpoint':endpoint}
    def run(*args):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        flags=[] if args[0]=='state' else ['-input=false','-no-color']
        result=subprocess.run([terraform,args[0],*flags,*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,(result.stdout+result.stderr)[-18000:]
        return result.stdout+result.stderr
    target=dict(Bucket='terraform-storage-class',Key='application.txt')
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    assert api.head_object(**target)['StorageClass']=='GLACIER'
    archived=api.head_object(**target)['VersionId']
    rejected('InvalidObjectState',api.get_object,**target)
    api.restore_object(**target,RestoreRequest={'Days':1})
    assert api.get_object(**target)['Body'].read()==b'persistent storage-class data'
    assert 'No changes' in run('plan','-detailed-exitcode')
    for address,identifier in [('aws_s3_bucket.app',target['Bucket']),('aws_s3_bucket_versioning.app',target['Bucket']),('aws_s3_object.app',target['Bucket']+'/'+target['Key'])]:
        run('state','rm',address);run('import',address,identifier)
    # The provider cannot read the original configured content after import.
    run('apply','-auto-approve')
    assert api.head_object(**target)['StorageClass']=='GLACIER'
    api.restore_object(**target,RestoreRequest={'Days':2})
    variables.update(storage_class='STANDARD_IA',revision='two');run('apply','-auto-approve')
    assert api.head_object(**target)['StorageClass']=='STANDARD_IA'
    assert 'Restore' not in api.head_object(**target)
    assert api.get_object(**target)['Body'].read()==b'persistent storage-class data'
    assert api.head_object(**target,VersionId=archived)['StorageClass']=='GLACIER'
    api.put_object_tagging(**target,Tagging={'TagSet':[{'Key':'Revision','Value':'drift'}]})
    run('apply','-auto-approve')
    assert api.get_object_tagging(**target)['TagSet']==[{'Key':'Revision','Value':'two'}]
    current=api.head_object(**target)['VersionId']
    process.kill();process.wait(timeout=10);emulator()
    assert api.head_object(**target)['VersionId']==current
    assert api.get_object(**target)['Body'].read()==b'persistent storage-class data'
    assert api.get_object(**target,VersionId=archived)['Body'].read()==b'persistent storage-class data'
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve');assert api.list_buckets()['Buckets']==[]
