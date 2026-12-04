import json
import os
import shutil
import sqlite3
import subprocess
import time
from pathlib import Path

import pytest
from test_sns import client


@pytest.mark.parametrize('version',['6.74.0','5.100.0'])
def test_terraform_s3_lifecycle_import_update_expire_restart_destroy(emulator,tmp_path,version):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    binary=os.environ.get('AWS_MOCK_S3_BINARY')
    process,endpoint,database=emulator(executable=binary);s3=client(endpoint,'s3')
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/s3-lifecycle',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+version))
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint]
    def run(*args,variable=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variable else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly',variable=False);run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    name=json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work))['bucket']['value']
    def exercise(prefix,storage):
        current=s3.put_object(Bucket=name,Key=prefix+'object',Body=b'expire me',Tagging='kind=temporary')['VersionId']
        versions=[s3.put_object(Bucket=name,Key='versions/object',Body=str(i).encode())['VersionId'] for i in range(3)]
        archived=[s3.put_object(Bucket=name,Key='archive/'+prefix+'data',Body=str(i).encode())['VersionId'] for i in range(3)]
        marker=s3.delete_object(Bucket=name,Key='markers/object')['VersionId']
        upload=s3.create_multipart_upload(Bucket=name,Key='uploads/object')['UploadId']
        s3.upload_part(Bucket=name,Key='uploads/object',UploadId=upload,PartNumber=1,Body=b'part')
        with sqlite3.connect(database) as db:
            db.execute("UPDATE s3_objects SET modified=modified-?,noncurrent_at=noncurrent_at-? WHERE bucket=? AND key<>'configuration/settings.json'",[7*86400,7*86400,name])
            db.execute('UPDATE s3_uploads SET created=created-? WHERE bucket=?',[7*86400,name])
        deadline=time.monotonic()+10
        while time.monotonic()<deadline:
            with sqlite3.connect(database) as db:
                uploads=db.execute('SELECT count(*) FROM s3_uploads WHERE bucket=?',[name]).fetchone()[0]
                remaining=db.execute("SELECT version,deleted FROM s3_objects WHERE bucket=? AND key='versions/object' ORDER BY id",[name]).fetchall()
                marked=db.execute('SELECT deleted FROM s3_objects WHERE bucket=? AND key=? ORDER BY id DESC LIMIT 1',[name,prefix+'object']).fetchone()[0]
                orphan=db.execute('SELECT count(*) FROM s3_objects WHERE version=?',[marker]).fetchone()[0]
            if uploads==0 and remaining==[(versions[1],0),(versions[2],0)] and marked==1 and orphan==0:break
            time.sleep(.05)
        assert uploads==0 and remaining==[(versions[1],0),(versions[2],0)] and marked==1 and orphan==0
        assert s3.get_object(Bucket=name,Key=prefix+'object',VersionId=current)['Body'].read()==b'expire me'
        archive_key='archive/'+prefix+'data'
        for index,version_id in enumerate(archived):
            request=dict(Bucket=name,Key=archive_key,VersionId=version_id)
            head=s3.head_object(**request)
            assert head.get('StorageClass','STANDARD')==('STANDARD' if index==1 else storage)
            if storage=='GLACIER' and index!=1:s3.restore_object(**request,RestoreRequest={'Days':1})
            assert s3.get_object(**request)['Body'].read()==str(index).encode()
    exercise('expire/','STANDARD_IA')
    subprocess.run([terraform,'state','rm','aws_s3_bucket_lifecycle_configuration.app'],cwd=work,capture_output=True,check=True)
    imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_s3_bucket_lifecycle_configuration.app',name],cwd=work,text=True,capture_output=True,timeout=120)
    assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=days=2','-var=prefix=changed/','-var=minimum_size=varies_by_storage_class','-var=storage_class=GLACIER']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    exercise('changed/','GLACIER')
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=status=Disabled']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    assert all(r['Status']=='Disabled' for r in s3.get_bucket_lifecycle_configuration(Bucket=name)['Rules'])
    run('destroy','-auto-approve')
    assert s3.list_buckets()['Buckets']==[]
