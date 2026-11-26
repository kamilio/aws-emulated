import json
from pathlib import Path
import shutil
import subprocess

import pytest
from test_sts import client
from test_s3_object_lock import future,rejected


@pytest.mark.parametrize('version',['5.100.0','6.70.0'])
def test_terraform_object_lock_retention_hold_import_updates_restart_destroy(emulator,tmp_path,version):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    process,endpoint,_=emulator();s3=client('s3',endpoint)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/s3-object-lock',work)
    if version!='6.70.0':
        main=work/'main.tf';main.write_text(main.read_text().replace('6.70.0',version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    until=future(3).replace(microsecond=0).isoformat().replace('+00:00','Z')
    variables=['-var=endpoint='+endpoint,'-var=retain_until='+until]
    def run(*args):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if args[0]!='init' else [])],cwd=work,capture_output=True,text=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve');first=output();bucket=first['bucket']
    target={'Bucket':bucket,'Key':'document','VersionId':first['version']}
    assert s3.head_object(**target)['ObjectLockLegalHoldStatus']=='ON'
    assert s3.head_object(**target)['ObjectLockMode']=='GOVERNANCE'
    rejected(s3.delete_object,**target,BypassGovernanceRetention=True)
    assert 'No changes' in run('plan','-detailed-exitcode')
    for resource,identifier in [('aws_s3_bucket_object_lock_configuration.archive',bucket+',000000000000'),('aws_s3_object.document',bucket+'/document')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,capture_output=True,check=True)
        imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,resource,identifier],cwd=work,capture_output=True,text=True,timeout=120)
        assert imported.returncode==0,imported.stdout+imported.stderr
    # Restore Terraform's creation-only content and force-destroy settings after object import.
    run('apply','-auto-approve')
    imported=output();assert 'No changes' in run('plan','-detailed-exitcode')
    until=future(1).replace(microsecond=0).isoformat().replace('+00:00','Z')
    variables+=['-var=hold=OFF','-var=days=4','-var=retain_until='+until]
    run('apply','-auto-approve');current=output()
    assert current['version']==imported['version']
    metadata=s3.head_object(Bucket=bucket,Key='document');assert metadata['ObjectLockLegalHoldStatus']=='OFF'
    assert metadata['ObjectLockRetainUntilDate'].isoformat().replace('+00:00','Z')==until
    assert s3.get_object_lock_configuration(Bucket=bucket)['ObjectLockConfiguration']['Rule']['DefaultRetention']['Days']==4
    default=s3.put_object(Bucket=bucket,Key='default-retention',Body=b'default protected')['VersionId']
    assert abs((s3.head_object(Bucket=bucket,Key='default-retention',VersionId=default)['ObjectLockRetainUntilDate']-future(4)).total_seconds())<5
    process.kill();process.wait(timeout=10);emulator()
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=content=Updated protected object'];run('apply','-auto-approve');new=output()
    assert new['version']!=current['version']
    rejected(s3.delete_object,Bucket=bucket,Key='document',VersionId=current['version'])
    assert s3.get_object(Bucket=bucket,Key='document',VersionId=current['version'])['Body'].read()==b'Protected Terraform object'
    # Import may have created another version while legal hold was ON; release only this test's holds before deliberate destruction.
    for item in s3.list_object_versions(Bucket=bucket).get('Versions',[]):
        if s3.head_object(Bucket=bucket,Key=item['Key'],VersionId=item['VersionId']).get('ObjectLockLegalHoldStatus')=='ON':
            s3.put_object_legal_hold(Bucket=bucket,Key=item['Key'],VersionId=item['VersionId'],LegalHold={'Status':'OFF'})
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert s3.list_buckets()['Buckets']==[]


@pytest.mark.parametrize('version',['5.100.0','6.70.0'])
def test_terraform_bucket_defaults_are_visible_and_provider_retention_drift_has_an_explicit_workaround(emulator,tmp_path,version):
    from test_s3_object_lock import locked
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    process,endpoint,_=emulator();s3,bucket=locked(endpoint,'default-lock-probe',{'Mode':'GOVERNANCE','Days':1})
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/s3-object-lock-default',work)
    main=work/'main.tf'
    if version!='6.70.0':
        main.write_text(main.read_text().replace('6.70.0',version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    def run(*args,expected=0):
        variables=[] if args[0]=='init' else ['-var=endpoint='+endpoint]
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*variables],cwd=work,capture_output=True,text=True,timeout=180)
        assert result.returncode==expected,result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    metadata=s3.head_object(Bucket=bucket,Key='default')
    assert metadata['ObjectLockMode']=='GOVERNANCE'
    # These provider fields are optional, not computed: the next plan tries to clear inherited retention.
    plan=run('plan','-detailed-exitcode',expected=2)
    assert 'object_lock_mode' in plan and 'object_lock_retain_until_date' in plan and '-> null' in plan
    main.write_text(main.read_text().replace('  force_destroy = true','  force_destroy = true\n  lifecycle { ignore_changes = [object_lock_mode, object_lock_retain_until_date] }'))
    assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=10);emulator()
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert s3.head_object(Bucket=bucket,Key='default')['ObjectLockRetainUntilDate']==metadata['ObjectLockRetainUntilDate']
    run('destroy','-auto-approve');s3.delete_bucket(Bucket=bucket)
