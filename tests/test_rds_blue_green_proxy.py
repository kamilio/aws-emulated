"""Preregistered MySQL proxies follow durable blue/green promotion and rollback."""
import os
import select
import sqlite3
import subprocess

import pytest
from test_rds_blue_green import create, address, describe, source_arn, delete_database
from test_rds_mysql import client, error, mysql, sql, PASSWORD, proxy_subnets
from test_discovered_logs import until

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL')!='1',reason='Requires native MySQL')


@pytest.mark.parametrize('kind',['instance','cluster'])
def test_preregistered_proxy_cutover_rollback_connections_and_restart(emulator,mysql,kind):
    process,endpoint,state=emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1]);api=client(endpoint)
    blue=create(api,kind);subnets=proxy_subnets(endpoint)
    proxy=api.create_db_proxy(DBProxyName='application-proxy',EngineFamily='MYSQL',
        RoleArn='arn:aws:iam::000000000000:role/local-proxy',VpcSubnetIds=subnets,RequireTLS=True,
        Auth=[dict(SecretArn='arn:aws:secretsmanager:us-east-1:000000000000:secret:local')])['DBProxy']
    targets={'DBClusterIdentifiers':['application']} if kind=='cluster' else {'DBInstanceIdentifiers':['application']}
    api.register_db_proxy_targets(DBProxyName='application-proxy',**targets)
    proxy_address=dict(Address=proxy['Endpoint'],Port=3306)
    sql(mysql,state,proxy_address,'CREATE TABLE jobs(id INT PRIMARY KEY); INSERT INTO jobs VALUES(1)')
    bg=api.create_blue_green_deployment(BlueGreenDeploymentName='release',Source=source_arn(blue))['BlueGreenDeployment'];ident=bg['BlueGreenDeploymentIdentifier']
    green=describe(api,bg['Target'])
    # Existing bindings are supported, but AWS rejects new registration after deployment creation.
    error('InvalidBlueGreenDeploymentStateFault',api.register_db_proxy_targets,DBProxyName='application-proxy',**targets)
    # Endpoints added after provisioning still receive the promoted database's TLS identity.
    extra=api.create_db_proxy_endpoint(DBProxyName='application-proxy',DBProxyEndpointName='extra',VpcSubnetIds=subnets,TargetRole='READ_WRITE')['DBProxyEndpoint']
    extra_address=dict(Address=extra['Endpoint'],Port=3306)
    assert sql(mysql,state,extra_address,'SELECT id FROM jobs')=='1'
    sql(mysql,state,proxy_address,'INSERT INTO jobs VALUES(2)')
    until(lambda:sql(mysql,state,address(green),'SELECT COUNT(*) FROM jobs')=='2')
    # A failing proxy catalog write must roll back the entire database cutover.
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_proxy_cutover BEFORE UPDATE ON rds_resources WHEN NEW.kind='db-proxy' AND json_extract(NEW.document,'$.Local.Target.Id') != json_extract(OLD.document,'$.Local.Target.Id') BEGIN SELECT RAISE(ABORT,'injected proxy target failure'); END")
    error('InternalError',api.switchover_blue_green_deployment,BlueGreenDeploymentIdentifier=ident)
    assert api.describe_blue_green_deployments(BlueGreenDeploymentIdentifier=ident)['BlueGreenDeployments'][0]['Status']=='SWITCHOVER_FAILED'
    assert api.describe_db_proxy_targets(DBProxyName='application-proxy')['Targets'][0]['TargetArn']==source_arn(blue)
    sql(mysql,state,proxy_address,'INSERT INTO jobs VALUES(3)')
    until(lambda:sql(mysql,state,address(green),'SELECT COUNT(*) FROM jobs')=='3')
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER fail_proxy_cutover')
    process.kill();process.wait(timeout=15);process,_,_=emulator()
    assert sql(mysql,state,proxy_address,'SELECT COUNT(*) FROM jobs')=='3'
    session=subprocess.Popen([mysql[1],'--no-defaults','--batch','--skip-column-names','--unbuffered','--skip-reconnect',
        '--protocol=TCP','--host='+proxy_address['Address'],'--port=3306','--user=developer','--ssl-mode=VERIFY_IDENTITY',
        '--ssl-ca='+str(state.with_suffix('.rds')/'ca.crt'),'app'],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,
        text=True,env={**os.environ,'MYSQL_PWD':PASSWORD,'MYSQL_TEST_LOGIN_FILE':'/dev/null'})
    try:
        session.stdin.write('SELECT COUNT(*) FROM jobs;\n');session.stdin.flush()
        assert select.select([session.stdout],[],[],10)[0] and session.stdout.readline().strip()=='3'
        switched=api.switchover_blue_green_deployment(BlueGreenDeploymentIdentifier=ident)['BlueGreenDeployment']
        assert switched['Status']=='SWITCHOVER_COMPLETED'
        _,failure=session.communicate('INSERT INTO jobs VALUES(99);\n',timeout=10)
        assert session.returncode!=0 and any(v in failure for v in ['gone away','Lost connection'])
    finally:
        if session.poll() is None:session.kill();session.wait(timeout=5)
    current=api.describe_db_proxy_targets(DBProxyName='application-proxy')['Targets'][0]
    assert current['TargetArn']==switched['Target'] and current['TargetHealth']['State']=='AVAILABLE'
    assert api.describe_db_proxies(DBProxyName='application-proxy')['DBProxies'][0]['Endpoint']==proxy['Endpoint']
    sql(mysql,state,proxy_address,'INSERT INTO jobs VALUES(4)')
    assert sql(mysql,state,extra_address,'SELECT COUNT(*) FROM jobs')=='4'
    old=describe(api,switched['Source']);assert sql(mysql,state,address(old),'SELECT COUNT(*) FROM jobs')=='3'
    process.kill();process.wait(timeout=15);process,_,_=emulator()
    assert sql(mysql,state,proxy_address,'SELECT COUNT(*) FROM jobs')=='4'
    assert sql(mysql,state,extra_address,'SELECT COUNT(*) FROM jobs')=='4'
    assert sql(mysql,state,address(old),'SELECT @@read_only')=='1'
    api.delete_blue_green_deployment(BlueGreenDeploymentIdentifier=ident)
    assert sql(mysql,state,proxy_address,'SELECT COUNT(*) FROM jobs')=='4'
    api.delete_db_proxy(DBProxyName='application-proxy')
    delete_database(api,old);delete_database(api,describe(api,switched['Target']))


def test_committed_proxy_publication_recovers_after_restart(emulator,mysql):
    process,endpoint,state=emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1]);api=client(endpoint)
    blue=create(api,'instance')
    proxy=api.create_db_proxy(DBProxyName='application-proxy',EngineFamily='MYSQL',
        RoleArn='arn:aws:iam::000000000000:role/local-proxy',VpcSubnetIds=proxy_subnets(endpoint),RequireTLS=True,
        Auth=[dict(SecretArn='arn:aws:secretsmanager:us-east-1:000000000000:secret:local')])['DBProxy']
    api.register_db_proxy_targets(DBProxyName='application-proxy',DBInstanceIdentifiers=['application'])
    proxy_address=dict(Address=proxy['Endpoint'],Port=3306)
    sql(mysql,state,proxy_address,'CREATE TABLE jobs(id INT); INSERT INTO jobs VALUES(1)')
    bg=api.create_blue_green_deployment(BlueGreenDeploymentName='release',Source=source_arn(blue))['BlueGreenDeployment'];ident=bg['BlueGreenDeploymentIdentifier']
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_proxy_publication BEFORE UPDATE ON rds_resources WHEN NEW.kind='db-proxy' AND json_extract(NEW.document,'$.Local.CertificateReady')=1 AND json_extract(OLD.document,'$.Local.CertificateReady')=0 BEGIN SELECT RAISE(ABORT,'injected proxy publication failure'); END")
    error('InvalidBlueGreenDeploymentStateFault',api.switchover_blue_green_deployment,BlueGreenDeploymentIdentifier=ident)
    with sqlite3.connect(state) as db:
        assert db.execute("SELECT json_extract(document,'$.Local.Stage') FROM rds_resources WHERE kind='blue-green-deployment' AND name=?",[ident]).fetchone()[0]=='committed'
        db.execute('DROP TRIGGER fail_proxy_publication')
    process.kill();process.wait(timeout=15);process,_,_=emulator()
    switched=api.describe_blue_green_deployments(BlueGreenDeploymentIdentifier=ident)['BlueGreenDeployments'][0]
    assert switched['Status']=='SWITCHOVER_COMPLETED'
    assert api.describe_db_proxy_targets(DBProxyName='application-proxy')['Targets'][0]['TargetHealth']['State']=='AVAILABLE'
    sql(mysql,state,proxy_address,'INSERT INTO jobs VALUES(2)')
    assert sql(mysql,state,proxy_address,'SELECT COUNT(*) FROM jobs')=='2'
    old=describe(api,switched['Source']);assert sql(mysql,state,address(old),'SELECT COUNT(*) FROM jobs')=='1'
    api.delete_blue_green_deployment(BlueGreenDeploymentIdentifier=ident);api.delete_db_proxy(DBProxyName='application-proxy')
    delete_database(api,old);delete_database(api,describe(api,switched['Target']))
