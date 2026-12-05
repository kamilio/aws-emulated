import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from test_discovered_logs import services
from test_discovered_credentials import api,issuer,ACCOUNT
from test_iam_authorization import policy,grant
from test_logs_authorization import denied
from test_logs_insights import put


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
@pytest.mark.parametrize('temporary',[False,True])
def test_terraform_issued_identity_across_independent_services(services,tmp_path,version,temporary):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    process,iam,_,user,key=issuer(services)
    group=f'arn:aws:logs:us-east-1:{ACCOUNT}:log-group:/independent-identity'
    iam.put_user_policy(UserName='developer',PolicyName='logging',PolicyDocument=policy(grant('logs:DescribeLogGroups'),grant('logs:*',[group,group+':*'])))
    processes={'iam':process}
    for name in ['sts','sqs','logs']:processes[name]=services(name)[0]
    credentials=api('sts',services.endpoints['sts'],key).get_session_token(DurationSeconds=3600)['Credentials'] if temporary else key
    env=dict(os.environ,AWS_ACCESS_KEY_ID=credentials['AccessKeyId'],AWS_SECRET_ACCESS_KEY=credentials['SecretAccessKey'],AWS_EC2_METADATA_DISABLED='true',AWS_DEFAULT_REGION='us-east-1')
    env.pop('AWS_PROFILE',None);env.pop('AWS_SESSION_TOKEN',None)
    if temporary:env['AWS_SESSION_TOKEN']=credentials['SessionToken']
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/standalone-credentials',work)
    path=work/'main.tf';path.write_text(path.read_text().replace('= 6.74.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,env=env,text=True,capture_output=True,timeout=120)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    variables=['-var=service_endpoints='+json.dumps(services.endpoints)]
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    outputs=json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work,env=env))
    assert outputs['account']['value']==ACCOUNT and outputs['caller']['value']==user['Arn']
    assert ':'+ACCOUNT+':' in outputs['log_arn']['value']
    sqs=api('sqs',services.endpoints['sqs'],credentials);logs=api('logs',services.endpoints['logs'],credentials)
    denied(logs.create_log_group,logGroupName='/outside-the-grant')
    logs.create_log_stream(logGroupName='/independent-identity',logStreamName='app')
    put(logs,'/independent-identity',['terraform-scoped-logging'])
    assert logs.get_log_events(logGroupName='/independent-identity',logStreamName='app')['events'][0]['message']=='terraform-scoped-logging'
    iam.put_user_policy(UserName='developer',PolicyName='deny-refresh',PolicyDocument=policy(grant('logs:DescribeLogGroups',effect='Deny')))
    refused=subprocess.run([terraform,'plan','-input=false','-no-color',*variables],cwd=work,env=env,text=True,capture_output=True,timeout=120)
    assert refused.returncode!=0 and 'AccessDeniedException' in refused.stdout+refused.stderr
    iam.delete_user_policy(UserName='developer',PolicyName='deny-refresh')
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    url=outputs['queue_url']['value'];sqs.send_message(QueueUrl=url,MessageBody='actual scoped data')
    assert sqs.receive_message(QueueUrl=url)['Messages'][0]['Body']=='actual scoped data'
    subprocess.run([terraform,'state','rm','aws_cloudwatch_log_group.app'],cwd=work,env=env,check=True,capture_output=True,timeout=30)
    run('import',*variables,'aws_cloudwatch_log_group.app','/independent-identity')
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=environment=staging'];run('apply','-auto-approve',*variables)
    assert sqs.list_queue_tags(QueueUrl=url)['Tags']=={'Environment':'staging'}
    for name,process in processes.items():
        process.kill();process.wait(timeout=10);services(name)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    assert not sqs.list_queues().get('QueueUrls') and logs.describe_log_groups()['logGroups']==[]
    iam.delete_user_policy(UserName='developer',PolicyName='logging')
    iam.delete_user_policy(UserName='developer',PolicyName='queues')
    iam.delete_access_key(UserName='developer',AccessKeyId=key['AccessKeyId']);iam.delete_user(UserName='developer')
