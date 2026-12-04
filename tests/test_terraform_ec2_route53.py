import http.client
import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_instances import AMI,ec2_client,vm_tools
from test_discovered_logs import services
from test_ec2_cpu_options import instance
from test_ec2_route53 import start,ready,lookup,packet
from test_route53_dns import values
from test_route53 import client as route53,change,record


@pytest.mark.parametrize('independent',[False,True],ids=['combined','independent'])
@pytest.mark.parametrize('version',['6.74.0','5.100.0','6.70.0'])
def test_terraform_private_dns_guest_records_import_and_recovery(emulator,vm_tools,tmp_path,version,independent,services):
    def launch():
        if not independent:return start(emulator,vm_tools,listener=False)
        qemu,qemu_img,image=vm_tools
        return emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}',
                        '--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_EC2_BINARY'])
    process,endpoint,database=launch();ec2=ec2_client(endpoint)
    if independent:
        services.endpoints['ec2']=endpoint
        route53_process,route53_endpoint,_=services('route53')
    else:route53_endpoint=endpoint
    work=tmp_path/'terraform';terraform=str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-route53',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version!='6.74.0':
        main=work/'main.tf';main.write_text(main.read_text().replace('= 6.74.0','= '+version))
        lock='.terraform.lock.hcl' if version=='6.70.0' else version+'.lock.hcl'
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/lock,work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint]
    if independent:variables+=['-var=service_endpoints='+json.dumps({'ec2':endpoint,'route53':route53_endpoint})]
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    before=outputs();iid=before['instance_id'];guest=ready(ec2,iid)
    connection=http.client.HTTPConnection(instance(ec2,iid)['PublicIpAddress'],8080,timeout=30)
    try:
        result=lookup(connection,'app.production.internal',fetch=True);sock=connection.sock
        assert result['addresses']==['127.0.0.1'] and result['application']['identity']==guest['identity']
        for tcp in [False,True]:
            assert values(packet(connection,'api.production.internal',tcp=tcp,server='10.98.0.2'))=={'127.0.0.1'}
        assert 'No changes' in run('plan','-detailed-exitcode')
        subprocess.check_call([terraform,'state','rm','aws_route53_record.app'],cwd=work,stdout=subprocess.DEVNULL)
        run('import','aws_route53_record.app',before['zone_id']+'_api.production.internal_A')
        assert 'No changes' in run('plan','-detailed-exitcode')
        variables+=['-var=address=127.0.0.2'];run('apply','-auto-approve')
        assert outputs()==before
        result=lookup(connection,'app.production.internal',fetch=True)
        assert result['addresses']==['127.0.0.2'] and result['application']['identity']==guest['identity']
        assert connection.sock is sock and all(result[k]==guest[k] for k in ['pid','boot_id'])
        # Out-of-band drift is both visible to the guest and repaired by Terraform.
        api=route53(route53_endpoint);change(api,before['zone_id'],('UPSERT',record('api.production.internal',values=('127.0.0.3',),ttl=0)))
        assert lookup(connection,'app.production.internal')['addresses']==['127.0.0.3']
        run('apply','-auto-approve')
        assert lookup(connection,'app.production.internal')['addresses']==['127.0.0.2']
        assert 'No changes' in run('plan','-detailed-exitcode')
    finally:connection.close()
    process.kill();process.wait(timeout=15);launch()
    if independent:
        route53_process.kill();route53_process.wait(timeout=15);services('route53')
    assert ready(ec2,iid)['identity']==guest['identity']
    connection=http.client.HTTPConnection(instance(ec2,iid)['PublicIpAddress'],8080,timeout=30)
    try:assert lookup(connection,'app.production.internal',fetch=True)['addresses']==['127.0.0.2']
    finally:connection.close()
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not list(database.with_suffix('.ec2').iterdir())
    assert route53(route53_endpoint).get_hosted_zone_count()['HostedZoneCount']==0
