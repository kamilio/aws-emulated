"""Existing MSK IAM configuration runs with independent broker and identity owners."""
import json
from pathlib import Path
import shutil
import subprocess

import pytest
from test_discovered_logs import services, until
from test_iam_service_linked import delete
from test_rds_discovered_network import count
import sqlite3
from test_discovered_credentials import api as signed_client
from test_msk_discovered_logs import start
from test_msk_iam import LocalCredentials, oauth_config
from test_msk_tls import active, kafka_roundtrip
from test_sns import client


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_independent_terraform_kafka_iam_credentials(services,tmp_path,version):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    owners={service:services(service) for service in ['iam','sts','ec2']}
    source,endpoint,database=start(services)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/msk-iam',work)
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    (work/'credentials.tf').write_text('''
resource "aws_iam_user" "client" { name = "terraform-kafka-client" }
resource "aws_iam_access_key" "client" { user = aws_iam_user.client.name }
output "client_credentials" {
  sensitive = true
  value = { AccessKeyId = aws_iam_access_key.client.id, SecretAccessKey = aws_iam_access_key.client.secret }
}
''')
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    variables=['-var=endpoint='+endpoint,'-var=service_endpoints='+json.dumps(services.endpoints)]
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    values=output();arn=values['cluster_arn'];kafka=client(endpoint,'kafka')
    endpoints,_=active(kafka,arn);assert set(endpoints['BootstrapBrokerStringSaslIam'].split(','))==set(values['bootstrap_brokers_sasl_iam'].split(','))
    iam=client(owners['iam'][1],'iam');role=iam.get_role(RoleName='AWSServiceRoleForKafka')['Role']
    assert values['service_role_arn']==role['Arn']
    result=delete(iam,'AWSServiceRoleForKafka')[1]
    assert result['Status']=='FAILED' and result['Reason']['RoleUsageList']==[{'Region':'us-east-1','Resources':[arn]}]
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('iam_resources','ec2_resources')").fetchone()

    issued=values['client_credentials'];user=LocalCredentials(issued['AccessKeyId'],issued['SecretAccessKey'])
    session=signed_client('sts',owners['sts'][1],issued).get_session_token()['Credentials']
    temporary=LocalCredentials(session['AccessKeyId'],session['SecretAccessKey'],session['SessionToken'])
    kafka_roundtrip(oauth_config(endpoints,database,user),'terraform-iam',b'Issued independently')
    kafka_roundtrip(oauth_config(endpoints,database,temporary),'terraform-sts',b'Issued by standalone STS')
    for resource,identifier in [('aws_msk_cluster.app',arn),('aws_iam_user.client','terraform-kafka-client')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        run('import',*variables,resource,identifier)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=environment=staging']
    run('apply','-auto-approve',*variables)
    assert kafka.list_tags_for_resource(ResourceArn=arn)['Tags']['Environment']=='staging'
    assert output()['client_credentials']==issued
    source.kill();source.wait(timeout=15);start(services)
    for service,(process,_,_) in owners.items():
        process.kill();process.wait(timeout=15);services(service)
    assert active(kafka,arn)[0]['BootstrapBrokerStringSaslIam']==endpoints['BootstrapBrokerStringSaslIam']
    assert iam.get_role(RoleName='AWSServiceRoleForKafka')['Role']['RoleId']==role['RoleId']
    kafka_roundtrip(oauth_config(endpoints,database,temporary),'terraform-restart',b'Credentials and broker data persist')
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    assert kafka.list_clusters()['ClusterInfoList']==[]
    assert client(owners['iam'][1],'iam').list_users()['Users']==[]
    assert client(owners['ec2'][1],'ec2').describe_subnets(Filters=[{'Name':'default-for-az','Values':['false']}])['Subnets']==[]
    until(lambda:count(database,'msk_roles')==0)
    assert iam.get_role(RoleName='AWSServiceRoleForKafka')['Role']['RoleId']==role['RoleId']
    assert delete(iam,'AWSServiceRoleForKafka')[1]['Status']=='SUCCEEDED'
