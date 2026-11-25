import os
import shutil
import time
from pathlib import Path

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError

AMI = "ami-00000000000000001"


@pytest.fixture
def vm_tools():
    image = Path(os.environ.get("AWS_MOCK_TEST_IMAGE", ".tools/images/debian-12-genericcloud-amd64.qcow2")).resolve()
    qemu = os.environ.get("AWS_MOCK_QEMU", str(Path(".tools/qemu/run").resolve()) if Path(".tools/qemu/run").exists() else "qemu-system-x86_64")
    qemu_img = os.environ.get("AWS_MOCK_QEMU_IMG", str(Path(".tools/qemu/img").resolve()) if Path(".tools/qemu/img").exists() else "qemu-img")
    if not image.is_file() or not shutil.which(qemu) or not shutil.which(qemu_img):
        pytest.skip("Real VM tests require QEMU and AWS_MOCK_TEST_IMAGE (or the local Debian cloud image)")
    return qemu, qemu_img, image


def ec2_client(endpoint):
    return boto3.client("ec2", endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test", config=Config(retries={"max_attempts": 0}, read_timeout=60))


def wait_application(ip, ec2, instance):
    session = requests.Session()
    session.trust_env = False
    deadline = time.monotonic() + 150
    while time.monotonic() < deadline:
        try:
            response = session.get(f"http://{ip}:8080", timeout=2)
            if response.status_code == 200:
                return response.text
        except requests.RequestException:
            pass
        state = ec2.describe_instances(InstanceIds=[instance])["Reservations"][0]["Instances"][0]["State"]["Name"]
        assert state == "running", ec2.get_console_output(InstanceId=instance)
        time.sleep(1)
    raise AssertionError(ec2.get_console_output(InstanceId=instance))


def test_real_guest_lifecycle_and_crash_recovery(emulator, vm_tools):
    qemu, qemu_img, image = vm_tools
    process, endpoint, database = emulator("--qemu", qemu, "--qemu-img", qemu_img, "--ec2-image", f"{AMI}={image}")
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock="10.96.0.0/16")["Vpc"]["VpcId"]
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock="10.96.0.0/24")["Subnet"]["SubnetId"]
    ec2.modify_subnet_attribute(SubnetId=subnet, MapPublicIpOnLaunch={"Value": True})
    group = ec2.create_security_group(GroupName="guest", Description="HTTP application", VpcId=vpc)["GroupId"]
    ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[{"IpProtocol": "tcp", "FromPort": 8080, "ToPort": 8080, "IpRanges": [{"CidrIp": "127.0.0.0/8"}]}])
    # A first-boot random value detects accidentally replacing the persistent disk.
    script = Path("tests/terraform/instance/user-data.sh").read_text().replace("cat > /etc/systemd", "cat /proc/sys/kernel/random/uuid >> /srv/app/index.html\ncat > /etc/systemd")
    script = script.replace("cat > /etc/systemd", "hostname -I >> /srv/app/index.html\ncat > /etc/systemd")
    script = script.replace("mkdir -p /srv/app", "if ip route get 169.254.169.254 >/dev/null 2>&1; then exit 1; fi\nmkdir -p /srv/app")
    arguments = dict(ImageId=AMI, MinCount=1, MaxCount=1, InstanceType="t3.micro", SubnetId=subnet, SecurityGroupIds=[group], UserData=script, ClientToken="persistent-launch")
    instance = ec2.run_instances(**arguments)["Instances"][0]
    id = instance["InstanceId"]
    ip = instance["PublicIpAddress"]
    volume = instance["BlockDeviceMappings"][0]["Ebs"]["VolumeId"]
    try:
        assert ec2.run_instances(**arguments)["Instances"][0]["InstanceId"] == id
        with pytest.raises(ClientError) as error:
            ec2.run_instances(**{**arguments, "InstanceType": "t3.small"})
        assert error.value.response["Error"]["Code"] == "IdempotentParameterMismatch"
        first = wait_application(ip, ec2, id)
        assert first.startswith("Terraform launched a real Linux application\n")
        assert len(first.splitlines()[1]) == 36
        assert instance["PrivateIpAddress"] in first.splitlines()[2].split()
        assert "AWS_MOCK_USER_DATA_COMPLETED" in ec2.get_console_output(InstanceId=id)["Output"]
        assert ec2.describe_volumes(VolumeIds=[volume])["Volumes"][0]["Size"] == 8
        ec2.modify_instance_attribute(InstanceId=id, DisableApiTermination={"Value": True})
        with pytest.raises(ClientError) as error:
            ec2.terminate_instances(InstanceIds=[id])
        assert error.value.response["Error"]["Code"] == "OperationNotPermitted"
        ec2.modify_instance_attribute(InstanceId=id, DisableApiTermination={"Value": False})
        stopped = ec2.stop_instances(InstanceIds=[id])["StoppingInstances"][0]
        assert stopped["CurrentState"]["Name"] == "stopped"
        with requests.Session() as session:
            session.trust_env = False
            with pytest.raises(requests.RequestException):
                session.get(f"http://{ip}:8080", timeout=1)
        ec2.start_instances(InstanceIds=[id])
        assert wait_application(ip, ec2, id) == first
        process.kill()
        process.wait(timeout=10)
        _, restored_endpoint, _ = emulator()
        assert restored_endpoint == endpoint
        assert wait_application(ip, ec2, id) == first
        described = ec2.describe_instances(InstanceIds=[id])["Reservations"][0]["Instances"][0]
        assert described["PublicIpAddress"] == ip
        assert described["BlockDeviceMappings"][0]["Ebs"]["VolumeId"] == volume
    finally:
        ec2.terminate_instances(InstanceIds=[id])
        ec2.delete_security_group(GroupId=group)
        ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
    assert ec2.describe_instances(InstanceIds=[id])["Reservations"][0]["Instances"][0]["State"]["Name"] == "terminated"
    assert not ec2.describe_volumes()["Volumes"]
    assert not ec2.describe_network_interfaces()["NetworkInterfaces"]
    assert not list(database.with_suffix(".ec2").iterdir())


@pytest.mark.parametrize("existing", [False, True], ids=["new-interface", "existing-interface"])
def test_failed_launch_releases_disk_interface_and_volume(emulator, vm_tools, tmp_path, existing):
    _, qemu_img, image = vm_tools
    _, endpoint, database = emulator("--qemu", str(tmp_path / "missing-qemu"), "--qemu-img", qemu_img, "--ec2-image", f"{AMI}={image}")
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock="10.97.0.0/16")["Vpc"]["VpcId"]
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock="10.97.0.0/24")["Subnet"]["SubnetId"]
    original = ec2.create_network_interface(SubnetId=subnet)["NetworkInterface"]["NetworkInterfaceId"] if existing else None
    interface = {"DeviceIndex": 0, "NetworkInterfaceId": original, "DeleteOnTermination": True} if existing else {"DeviceIndex": 0, "SubnetId": subnet, "DeleteOnTermination": False}
    try:
        with pytest.raises(ClientError):
            ec2.run_instances(ImageId=AMI, InstanceType="t3.micro", MinCount=1, MaxCount=1, NetworkInterfaces=[interface])
        assert not ec2.describe_instances()["Reservations"]
        assert not ec2.describe_volumes()["Volumes"]
        interfaces = ec2.describe_network_interfaces()["NetworkInterfaces"]
        assert [item["NetworkInterfaceId"] for item in interfaces] == ([original] if existing else [])
        if existing:
            assert interfaces[0]["Status"] == "available"
        assert ec2.describe_subnets(SubnetIds=[subnet])["Subnets"][0]["AvailableIpAddressCount"] == (250 if existing else 251)
        assert not list(database.with_suffix(".ec2").iterdir())
    finally:
        if original:
            ec2.delete_network_interface(NetworkInterfaceId=original)
        ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)


def test_retained_root_volume_can_be_deleted_after_termination(emulator, vm_tools):
    qemu, qemu_img, image = vm_tools
    _, endpoint, database = emulator("--qemu", qemu, "--qemu-img", qemu_img, "--ec2-image", f"{AMI}={image}")
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock="10.98.0.0/16")["Vpc"]["VpcId"]
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock="10.98.0.0/24")["Subnet"]["SubnetId"]
    instance = ec2.run_instances(ImageId=AMI, InstanceType="t3.micro", MinCount=1, MaxCount=1, SubnetId=subnet, DisableApiTermination=True, BlockDeviceMappings=[{"DeviceName": "/dev/vda", "Ebs": {"VolumeSize": 8, "DeleteOnTermination": False}}])["Instances"][0]
    id = instance["InstanceId"]
    volume = instance["BlockDeviceMappings"][0]["Ebs"]["VolumeId"]
    disk = database.with_suffix(".ec2") / id / "root.qcow2"
    try:
        with pytest.raises(ClientError) as error:
            ec2.delete_volume(VolumeId=volume)
        assert error.value.response["Error"]["Code"] == "VolumeInUse"
        with pytest.raises(ClientError) as error:
            ec2.terminate_instances(InstanceIds=[id], Force=True)
        assert error.value.response["Error"]["Code"] == "OperationNotPermitted"
        ec2.modify_instance_attribute(InstanceId=id, DisableApiTermination={"Value": False})
        ec2.terminate_instances(InstanceIds=[id], Force=True)
        assert disk.exists()
        assert ec2.describe_volumes(VolumeIds=[volume])["Volumes"][0]["State"] == "available"
        ec2.delete_volume(VolumeId=volume)
        assert not disk.exists()
        with pytest.raises(ClientError) as error:
            ec2.describe_volumes(VolumeIds=[volume])
        assert error.value.response["Error"]["Code"] == "InvalidVolume.NotFound"
    finally:
        state = ec2.describe_instances(InstanceIds=[id])["Reservations"][0]["Instances"][0]["State"]["Name"]
        if state != "terminated":
            ec2.modify_instance_attribute(InstanceId=id, DisableApiTermination={"Value": False})
            ec2.terminate_instances(InstanceIds=[id], Force=True)
        ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
