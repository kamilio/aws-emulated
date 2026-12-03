"""Local managed groups must acquire independent IAM ownership before workers start."""
import os

import pytest

from test_autoscaling_discovered_role import ROLE, usage
from test_discovered_logs import services, until
from test_eks import runtime, start, client, wait
from test_eks_nodegroups import setup, group_wait, nodes, pod, pod_wait
from test_iam_service_linked import delete
from test_scheduler import records, execute
from test_rds_discovered_credentials import intercepted
from test_service_discovery import publish


def mixed(runtime, emulator, services, tmp_path):
    process, endpoint, database, _ = runtime
    iam_process, iam_endpoint, iam_database = services('iam')
    services.endpoints.update(dict.fromkeys(['ec2', 'eks', 'autoscaling'], endpoint))
    publish(tmp_path, services.endpoints)
    process.kill(); process.wait(timeout=15)
    process, _, _ = start(emulator, '--service-endpoints', str(tmp_path/'endpoints.json'))
    api, admin, server, request = setup(endpoint, tmp_path, iam_endpoint=iam_endpoint)
    return process, endpoint, database, iam_process, client(iam_endpoint, 'iam'), iam_database, api, admin, server, request


def test_conflicting_role_blocks_workers_then_recovers_and_survives_iam_outage(runtime, emulator, services, tmp_path):
    process, endpoint, database, iam_process, iam, iam_database, api, admin, server, request = mixed(runtime, emulator, services, tmp_path)
    iam.create_role(RoleName=ROLE, AssumeRolePolicyDocument='{"Version":"2012-10-17","Statement":[]}')
    api.create_nodegroup(**request)
    until(lambda: records(database, 'SELECT id FROM eks_nodegroup_nodes') or 'EKS worker planning will retry' in database.with_name('server.log').read_text(), timeout=30)
    assert not records(database, 'SELECT id FROM eks_nodegroup_nodes')
    assert not nodes(admin, server, 'workers')
    assert not records(iam_database, 'SELECT token FROM iam_autoscaling_roles WHERE released=0')
    iam.delete_role(RoleName=ROLE)
    group = group_wait(api)
    asg = client(endpoint, 'autoscaling')
    name = group['resources']['autoScalingGroups'][0]['name']
    arn = asg.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups'][0]['AutoScalingGroupARN']
    usage(iam, [arn])
    original = nodes(admin, server, 'workers')[0]['metadata']['uid']
    pod(admin, server, 'admitted', 'workers', 'echo admitted-after-iam')
    pod_wait(admin, server, 'admitted', 'Succeeded')
    assert admin.get(server+'/api/v1/namespaces/default/pods/admitted/log', timeout=20).text == 'admitted-after-iam\n'
    iam_process.kill(); iam_process.wait(timeout=15)
    api.update_nodegroup_config(clusterName='app', nodegroupName='workers', scalingConfig={'desiredSize':2})
    group_wait(api)
    workers = nodes(admin, server, 'workers')
    assert len(workers) == 2 and original in {n['metadata']['uid'] for n in workers}
    identities = records(database, 'SELECT id FROM eks_nodegroup_nodes ORDER BY id')
    process.kill(); process.wait(timeout=15)
    start(emulator)
    wait(api, 'ACTIVE'); group_wait(api)
    assert records(database, 'SELECT id FROM eks_nodegroup_nodes ORDER BY id') == identities
    api.delete_nodegroup(clusterName='app', nodegroupName='workers')
    until(lambda: not records(database, 'SELECT id FROM eks_nodegroup_nodes'), timeout=180)
    until(lambda: not asg.describe_auto_scaling_groups()['AutoScalingGroups'])
    assert records(database, 'SELECT token FROM autoscaling_roles')
    services('iam')
    group_wait(api, status='DELETED')
    until(lambda: not records(database, 'SELECT token FROM autoscaling_roles'))
    assert delete(iam, ROLE)[1]['Status'] == 'SUCCEEDED'
    api.delete_cluster(name='app'); wait(api, 'DELETED')


@pytest.mark.parametrize('fault', ['journal', 'checkpoint', 'destination'])
def test_failed_role_writes_block_workers_and_retry_after_restart(runtime, emulator, services, tmp_path, fault):
    process, endpoint, database, _, iam, iam_database, api, admin, server, request = mixed(runtime, emulator, services, tmp_path)
    path, clause = {
        'journal': (database, 'BEFORE INSERT ON autoscaling_roles'),
        'checkpoint': (database, 'BEFORE UPDATE ON autoscaling_roles'),
        'destination': (iam_database, 'BEFORE INSERT ON iam_autoscaling_roles WHEN NEW.released=0'),
    }[fault]
    execute(path, f"CREATE TRIGGER reject_role {clause} BEGIN SELECT RAISE(ABORT,'injected managed role failure'); END")
    created = api.create_nodegroup(**request)['nodegroup']
    until(lambda: 'EKS worker planning will retry' in database.with_name('server.log').read_text(), timeout=30)
    assert not records(database, 'SELECT id FROM eks_nodegroup_nodes')
    assert not nodes(admin, server, 'workers')
    assert api.describe_nodegroup(clusterName='app', nodegroupName='workers')['nodegroup']['status'] == 'CREATING'
    process.kill(); process.wait(timeout=15)
    process, _, _ = start(emulator)
    until(lambda: 'EKS worker planning will retry' in database.with_name('server.log').read_text(), timeout=60)
    assert not records(database, 'SELECT id FROM eks_nodegroup_nodes')
    execute(path, 'DROP TRIGGER reject_role')
    assert group_wait(api)['nodegroupArn'] == created['nodegroupArn']
    assert len(nodes(admin, server, 'workers')) == 1
    assert len(records(iam_database, 'SELECT token FROM iam_autoscaling_roles WHERE released=0')) == 1
    api.delete_nodegroup(clusterName='app', nodegroupName='workers'); group_wait(api, status='DELETED')
    until(lambda: not records(database, 'SELECT token FROM autoscaling_roles'))
    assert delete(iam, ROLE)[1]['Status'] == 'SUCCEEDED'
    api.delete_cluster(name='app'); wait(api, 'DELETED')


@pytest.mark.parametrize('mode', ['delay', 'wrong'])
def test_interrupted_admission_survives_removing_autoscaling_and_adding_iam(runtime, emulator, services, tmp_path, mode):
    reduced = os.environ.get('AWS_MOCK_EKS_WITHOUT_ASG_BINARY')
    combined = os.environ.get('AWS_MOCK_EKS_FULL_BINARY')
    if not reduced or not combined: pytest.skip('Set EKS executables without Auto Scaling and with local IAM')
    process, endpoint, database, _, iam, iam_database, api, admin, server, request = mixed(runtime, emulator, services, tmp_path)
    with intercepted(services, tmp_path, 'AcquireAutoScalingServiceRole', mode, 'iam') as (accepted, release):
        created = api.create_nodegroup(**request)['nodegroup']
        assert accepted.wait(30)
        if mode == 'wrong':
            until(lambda: 'Incorrect IAM role acknowledgement' in database.with_name('server.log').read_text())
        assert not records(database, 'SELECT id FROM eks_nodegroup_nodes')
        pending = records(database, 'SELECT token FROM autoscaling_roles')
        assert len(pending) == 1
        api.tag_resource(resourceArn=created['nodegroupArn'], tags={'during-admission': 'preserved'})
        process.kill(); process.wait(timeout=15); release.set()
    process, _, _ = emulator(executable=reduced)
    active = group_wait(api)
    assert active['tags'] == {'during-admission': 'preserved'}
    assert records(database, 'SELECT token FROM autoscaling_roles') == pending
    assert records(iam_database, 'SELECT token FROM iam_autoscaling_roles WHERE released=0') == pending
    identities = records(database, 'SELECT id FROM eks_nodegroup_nodes')
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator(executable=combined)
    wait(api, 'ACTIVE'); group_wait(api)
    local = client(endpoint, 'iam')
    local.create_service_linked_role(AWSServiceName='autoscaling.amazonaws.com')
    assert delete(local, ROLE)[1]['Status'] == 'SUCCEEDED'
    assert records(database, 'SELECT id FROM eks_nodegroup_nodes') == identities
    arn = client(endpoint, 'autoscaling').describe_auto_scaling_groups()['AutoScalingGroups'][0]['AutoScalingGroupARN']
    usage(iam, [arn])
    process.kill(); process.wait(timeout=15)
    emulator(executable=reduced)
    api.delete_nodegroup(clusterName='app', nodegroupName='workers'); group_wait(api, status='DELETED')
    until(lambda: not records(database, 'SELECT token FROM autoscaling_roles'))
    assert delete(iam, ROLE)[1]['Status'] == 'SUCCEEDED'
    api.delete_cluster(name='app'); wait(api, 'DELETED')


def test_deleting_unadmitted_group_does_not_wait_for_iam_to_remove_compute(runtime, emulator, services, tmp_path):
    _, endpoint, database, iam_process, iam, iam_database, api, _, _, request = mixed(runtime, emulator, services, tmp_path)
    execute(database, "CREATE TRIGGER reject_role BEFORE UPDATE ON autoscaling_roles BEGIN SELECT RAISE(ABORT,'injected role checkpoint failure'); END")
    api.create_nodegroup(**request)
    until(lambda: records(iam_database, 'SELECT token FROM iam_autoscaling_roles WHERE released=0'))
    assert not records(database, 'SELECT id FROM eks_nodegroup_nodes')
    iam_process.kill(); iam_process.wait(timeout=15)
    api.delete_nodegroup(clusterName='app', nodegroupName='workers')
    until(lambda: not records(database, 'SELECT name FROM autoscaling_groups'))
    assert not records(database, 'SELECT id FROM eks_nodegroup_nodes')
    assert records(database, 'SELECT token FROM autoscaling_roles')
    execute(database, 'DROP TRIGGER reject_role')
    services('iam')
    group_wait(api, status='DELETED')
    until(lambda: not records(database, 'SELECT token FROM autoscaling_roles'))
    assert delete(iam, ROLE)[1]['Status'] == 'SUCCEEDED'
    api.delete_cluster(name='app'); wait(api, 'DELETED')


def test_retained_legacy_catalog_migrates_without_autoscaling_module(emulator, tmp_path):
    reduced = os.environ.get('AWS_MOCK_EKS_WITHOUT_ASG_BINARY')
    if not reduced: pytest.skip('Set an EKS executable without Auto Scaling')
    process, _, database = emulator(executable=reduced)
    assert not records(database, "SELECT name FROM sqlite_master WHERE name IN ('autoscaling_groups','autoscaling_roles')")
    process.kill(); process.wait(timeout=15)
    from test_autoscaling import network
    process, endpoint, _ = start(emulator)
    _, subnet, template = network(client(endpoint, 'ec2'))
    asg = client(endpoint, 'autoscaling')
    asg.create_auto_scaling_group(AutoScalingGroupName='retained', MinSize=0, MaxSize=3, DesiredCapacity=0,
                                 VPCZoneIdentifier=subnet, LaunchTemplate={'LaunchTemplateId':template})
    before = asg.describe_auto_scaling_groups()['AutoScalingGroups'][0]
    saved = records(database, 'SELECT name,document,internal FROM autoscaling_groups')
    process.kill(); process.wait(timeout=15)
    execute(database, 'ALTER TABLE autoscaling_groups DROP COLUMN role_token')
    execute(database, 'DROP TABLE autoscaling_roles')
    process, _, _ = emulator(executable=reduced)
    assert records(database, 'SELECT name,document,internal FROM autoscaling_groups') == saved
    assert records(database, "SELECT name FROM pragma_table_info('autoscaling_groups') WHERE name='role_token'") == [('role_token',)]
    assert records(database, "SELECT name FROM sqlite_master WHERE name='autoscaling_roles'") == [('autoscaling_roles',)]
    process.kill(); process.wait(timeout=15)
    start(emulator)
    assert asg.describe_auto_scaling_groups()['AutoScalingGroups'] == [before]
    asg.delete_auto_scaling_group(AutoScalingGroupName='retained')


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_terraform_workers_with_local_scaling_and_independent_iam(runtime, emulator, services, tmp_path, version):
    from test_terraform_eks_nodegroups import lifecycle
    process, endpoint, database, owner = runtime
    iam_process, iam_endpoint, _ = services('iam')
    sts_process, sts_endpoint, _ = services('sts')
    services.endpoints.update(dict.fromkeys(['ec2', 'eks', 'autoscaling'], endpoint))
    publish(tmp_path, services.endpoints)
    process.kill(); process.wait(timeout=15)
    process, _, _ = start(emulator, '--service-endpoints', str(tmp_path/'endpoints.json'))
    def restart_iam():
        iam_process.kill(); iam_process.wait(timeout=15); services('iam')
    def restart_sts():
        sts_process.kill(); sts_process.wait(timeout=15); services('sts')
    lifecycle((process, endpoint, database, owner), emulator, tmp_path, version,
              iam_endpoint=iam_endpoint, sts_endpoint=sts_endpoint,
              restart_iam=restart_iam, restart_sts=restart_sts)
    until(lambda: not records(database, 'SELECT token FROM autoscaling_roles'))
    assert delete(client(iam_endpoint, 'iam'), ROLE)[1]['Status'] == 'SUCCEEDED'


def test_inactive_group_update_keeps_eks_error_without_acquiring_role(emulator, services, tmp_path):
    from test_eks import network, rejects
    _, iam_endpoint, iam_database = services('iam')
    _, endpoint, database = start(emulator, '--service-endpoints', str(tmp_path/'endpoints.json'), '--docker', '/nonexistent/eks-role-validation')
    api = client(endpoint)
    cluster = network(endpoint)
    api.create_cluster(**cluster)
    wait(api, 'FAILED')
    execute(database, "UPDATE eks_clusters SET document=json_set(document,'$.status','ACTIVE')")
    iam = client(iam_endpoint, 'iam')
    role = iam.create_role(RoleName='workers', AssumeRolePolicyDocument='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}')['Role']['Arn']
    iam.create_role(RoleName=ROLE, AssumeRolePolicyDocument='{"Version":"2012-10-17","Statement":[]}')
    api.create_nodegroup(clusterName='app', nodegroupName='workers', nodeRole=role, subnets=cluster['resourcesVpcConfig']['subnetIds'], scalingConfig={'minSize':0,'maxSize':3,'desiredSize':1})
    rejects(api.update_nodegroup_config, 'ResourceInUseException', clusterName='app', nodegroupName='workers', scalingConfig={'desiredSize':2})
    assert not records(database, 'SELECT name FROM autoscaling_groups')
    assert not records(iam_database, 'SELECT token FROM iam_autoscaling_roles WHERE released=0')
    execute(database, "UPDATE eks_nodegroups SET document=json_set(document,'$.status','ACTIVE')")
    update = dict(clusterName='app', nodegroupName='workers', scalingConfig={'desiredSize':2}, clientRequestToken='configuration')
    first = api.update_nodegroup_config(**update)['update']
    assert api.update_nodegroup_config(**update)['update']['id'] == first['id']
    assert not records(database, 'SELECT name FROM autoscaling_groups')
