import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from test_apigatewayv2_jwt import issuer
from test_sts_web_identity import setup
from test_sts import client
from test_discovered_logs import services


@pytest.mark.parametrize('version,independent',[('5.100.0',False),('6.70.0',False),('5.100.0',True),('6.74.0',True)])
def test_terraform_web_identity_token_file_credentials_refresh_import_updates_restart_destroy(emulator,services,tmp_path,issuer,version,independent):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    processes={}
    if independent:
        for name in ['iam','sts','sqs']:processes[name]=services(name)[0]
        endpoints=services.endpoints
    else:
        process,endpoint,_=emulator()
        endpoints={name:endpoint for name in ['iam','sts','sqs']}
    iam,provider,role,_=setup(endpoints['iam'],issuer.url)
    iam.put_role_policy(RoleName=role['RoleName'],PolicyName='queue-test',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':'sqs:*','Resource':'arn:aws:sqs:us-east-1:111222333444:terraform-web-identity'}]}))
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/sts-web-identity',work)
    if version!='6.70.0':
        main=work/'main.tf';main.write_text(main.read_text().replace('6.70.0',version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    token_file=work/'token.jwt';token_file.write_text(issuer.token())
    variables=['-var=service_endpoints='+json.dumps(endpoints),'-var=role_arn='+role['Arn'],'-var=token_file='+str(token_file)]
    env={k:v for k,v in os.environ.items() if not k.startswith(('AWS_','TF_VAR_'))}
    env.update(AWS_EC2_METADATA_DISABLED='true',AWS_ENDPOINT_URL_STS=endpoints['sts'])
    def run(*args,success=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if args[0]!='init' else [])],cwd=work,env=env,capture_output=True,text=True,timeout=180)
        if success: assert result.returncode==0,result.stdout+result.stderr
        else: assert result.returncode!=0,result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    output={k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work,env=env)).items()}
    assert output['account']=='111222333444'
    assert output['identity']=='arn:aws:sts::111222333444:assumed-role/web-application/terraform-web-identity'
    assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.run([terraform,'state','rm','aws_sqs_queue.application'],cwd=work,env=env,capture_output=True,check=True)
    # Provider 6.70 validates queue import URLs before contacting the configured endpoint.
    import_url='https://sqs.us-east-1.amazonaws.com/'+output['queue'].split('/',3)[3]
    imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_sqs_queue.application',import_url],cwd=work,env=env,capture_output=True,text=True,timeout=120)
    assert imported.returncode==0,imported.stdout+imported.stderr
    run('apply','-refresh-only','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=label=updated'];run('apply','-auto-approve')
    api=client('sqs',endpoints['sqs'],account='111222333444')
    assert api.get_queue_attributes(QueueUrl=output['queue'],AttributeNames=['VisibilityTimeout'])['Attributes']['VisibilityTimeout']=='45'
    api.send_message(QueueUrl=output['queue'],MessageBody='web identity provisioned queue')
    assert api.receive_message(QueueUrl=output['queue'])['Messages'][0]['Body']=='web identity provisioned queue'
    token_file.write_text(issuer.token({'aud':'wrong'}))
    assert 'InvalidIdentityToken' in run('plan',success=False)
    token_file.write_text(issuer.token())
    if independent:
        for name,process in processes.items():
            process.kill();process.wait(timeout=10);services(name)
    else:
        process.kill();process.wait(timeout=10);emulator()
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert api.list_queues().get('QueueUrls',[])==[]
    iam.delete_role_policy(RoleName=role['RoleName'],PolicyName='queue-test')
    iam.delete_role(RoleName=role['RoleName']);iam.delete_open_id_connect_provider(OpenIDConnectProviderArn=provider)
