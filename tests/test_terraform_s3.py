import datetime
import hashlib
import json
import shutil
import subprocess
from pathlib import Path

import boto3
import pytest
import requests


@pytest.mark.parametrize("encrypted", [False, True])
@pytest.mark.parametrize("lock_mode", ["s3", "dynamodb"])
def test_terraform_s3_backend_locking_and_crash_recovery(emulator, tmp_path, encrypted, lock_mode):
    terraform = shutil.which("terraform") or str(Path(".tools/terraform").resolve())
    if not Path(terraform).is_file():
        pytest.skip("Terraform is required for the S3 backend test")
    process, endpoint, _ = emulator()
    services = requests.get(endpoint + "/health", timeout=5).json()["services"]
    if (encrypted and "kms" not in services) or (lock_mode == "dynamodb" and "dynamodb" not in services):
        pytest.skip("Selected backend services are required")
    s3 = boto3.client("s3", endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
    bucket = "terraform-backend-test"
    key = "local/terraform.tfstate"
    s3.create_bucket(Bucket=bucket)
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    work = tmp_path / "terraform"
    work.mkdir()
    shutil.copyfile("tests/terraform/s3-backend/main.tf", work / "main.tf")
    backend = dict(bucket=bucket, key=key, region="us-east-1", access_key="test", secret_key="test", use_path_style=True, use_lockfile=lock_mode == "s3", skip_credentials_validation=True, skip_metadata_api_check=True, skip_requesting_account_id=True, endpoints={"s3": endpoint})
    if lock_mode == "dynamodb":
        ddb = boto3.client("dynamodb", endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
        ddb.create_table(TableName="terraform-locks", KeySchema=[{"AttributeName": "LockID", "KeyType": "HASH"}], AttributeDefinitions=[{"AttributeName": "LockID", "AttributeType": "S"}], BillingMode="PAY_PER_REQUEST")
        backend["dynamodb_table"] = "terraform-locks"
        backend["endpoints"]["dynamodb"] = endpoint
    if encrypted:
        kms = boto3.client("kms", endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
        key_arn = kms.create_key()["KeyMetadata"]["Arn"]
        backend.update(encrypt=True, kms_key_id=key_arn)
    (work / "local.tfbackend.json").write_text(json.dumps(backend))

    def run(*arguments, expected=0):
        result = subprocess.run([terraform, *arguments, "-input=false", "-no-color"], cwd=work, capture_output=True, text=True, timeout=45)
        assert result.returncode == expected, result.stdout + result.stderr
        return result.stdout + result.stderr

    run("init", "-backend-config=local.tfbackend.json")
    run("apply", "-auto-approve")
    obj = s3.get_object(Bucket=bucket, Key=key)
    if encrypted:
        assert obj["SSEKMSKeyId"] == key_arn
    raw_state = obj["Body"].read()
    state = json.loads(raw_state)
    if lock_mode == "dynamodb":
        digest = ddb.get_item(TableName="terraform-locks", Key={"LockID": {"S": f"{bucket}/{key}-md5"}})["Item"]["Digest"]["S"]
        assert digest == hashlib.md5(raw_state).hexdigest()
    assert state["resources"][0]["type"] == "terraform_data"
    assert state["resources"][0]["instances"][0]["attributes"]["input"]["value"] == "Terraform state persisted in local S3"
    lock = {"ID": "d62a537c-0312-47f1-89ec-e16a45e4de20", "Operation": "OperationTypeApply", "Info": "Local compatibility test", "Who": "test@local", "Version": "1.15.8", "Created": datetime.datetime.now(datetime.timezone.utc).isoformat(), "Path": f"{bucket}/{key}"}
    if lock_mode == "dynamodb":
        ddb.put_item(TableName="terraform-locks", Item={"LockID": {"S": f"{bucket}/{key}"}, "Info": {"S": json.dumps(lock)}}, ConditionExpression="attribute_not_exists(LockID)")
    else:
        s3.put_object(Bucket=bucket, Key=key + ".tflock", Body=json.dumps(lock).encode(), IfNoneMatch="*")
    try:
        conflict = run("plan", expected=1)
        assert "Error acquiring the state lock" in conflict
        assert lock["ID"] in conflict
    finally:
        if lock_mode == "dynamodb":
            ddb.delete_item(TableName="terraform-locks", Key={"LockID": {"S": f"{bucket}/{key}"}})
        else:
            s3.delete_object(Bucket=bucket, Key=key + ".tflock")
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert "No changes" in run("plan", "-detailed-exitcode")
    run("destroy", "-auto-approve")
    versions = s3.list_object_versions(Bucket=bucket)
    objects = [{"Key": item["Key"], "VersionId": item["VersionId"]} for item in versions.get("Versions", []) + versions.get("DeleteMarkers", [])]
    s3.delete_objects(Bucket=bucket, Delete={"Objects": objects})
    s3.delete_bucket(Bucket=bucket)
    if lock_mode == "dynamodb":
        ddb.delete_table(TableName="terraform-locks")


@pytest.mark.parametrize("managed_key", [False, True])
def test_terraform_kms_encrypted_objects_lifecycle(emulator, tmp_path, managed_key):
    terraform = shutil.which("terraform") or str(Path(".tools/terraform").resolve())
    if not Path(terraform).is_file():
        pytest.skip("Terraform is required for the S3/KMS test")
    process, endpoint, _ = emulator()
    s3 = boto3.client("s3", endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/s3-kms", work, ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))

    def run(*arguments):
        result = subprocess.run([terraform, *arguments, "-input=false", "-no-color"], cwd=work, capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr

    run("init", "-lockfile=readonly")
    variables = ["-var=endpoint=" + endpoint, "-var=managed_key=" + str(managed_key).lower()]
    run("apply", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    outputs = json.loads(subprocess.check_output([terraform, "output", "-json"], cwd=work))
    bucket = outputs["bucket"]["value"]
    kms = boto3.client("kms", endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
    expected_key = kms.describe_key(KeyId="alias/aws/s3")["KeyMetadata"]["Arn"] if managed_key else outputs["key_arn"]["value"]
    for name in ("default.txt", "explicit.txt"):
        obj = s3.get_object(Bucket=bucket, Key=name)
        assert obj["SSEKMSKeyId"] == expected_key
        assert obj["Body"].read() == b"Local encrypted application data"
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    variables.append("-var=content=Updated encrypted configuration")
    run("apply", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    assert s3.get_object(Bucket=bucket, Key="default.txt")["Body"].read() == b"Updated encrypted configuration"
    run("destroy", "-auto-approve", *variables)
    assert not s3.list_buckets()["Buckets"]


def test_terraform_force_destroy_more_than_one_page_of_versions(emulator, tmp_path):
    terraform = str(Path('.tools/terraform').resolve())
    _, endpoint, _ = emulator()
    s3 = boto3.client('s3', endpoint_url=endpoint, aws_access_key_id='test', aws_secret_access_key='test', region_name='us-east-1')
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/s3', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
    run('init', '-lockfile=readonly')
    variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    bucket = 'rust-terraform-s3'
    # The provider lists 1,000 versions per page and deletes each page before
    # resuming from its now-deleted version marker.
    for number in range(1002):
        s3.put_object(Bucket=bucket, Key='history', Body=str(number).encode())
    page = s3.list_object_versions(Bucket=bucket, Prefix='history')
    assert page['IsTruncated'] and len(page['Versions']) == 1000
    run('destroy', '-auto-approve', *variables)
    assert not s3.list_buckets()['Buckets']


def test_terraform_explicit_disabled_mfa_versioning_import_update_restart(emulator, tmp_path):
    import os
    binary=os.environ.get('AWS_MOCK_S3_BINARY')
    process,endpoint,_=emulator(executable=binary)
    terraform=str(Path('.tools/terraform').resolve())
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/s3',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    variables=['-var=endpoint='+endpoint]
    def run(*args, variables=variables):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*variables,*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    run('init','-lockfile=readonly',variables=[])
    run('apply','-auto-approve')
    s3=boto3.client('s3',endpoint_url=endpoint,aws_access_key_id='test',aws_secret_access_key='test',region_name='us-east-1')
    bucket='rust-terraform-s3'
    version=s3.head_object(Bucket=bucket,Key='configuration/app.json')['VersionId']
    assert s3.get_bucket_versioning(Bucket=bucket)['MFADelete']=='Disabled'
    assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.run([terraform,'state','rm','aws_s3_bucket_versioning.app'],cwd=work,capture_output=True,check=True)
    run('import','aws_s3_bucket_versioning.app',bucket)
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables += ['-var=versioning_status=Suspended','-var=content=after suspension']
    run('apply','-auto-approve')
    process.kill();process.wait(timeout=15)
    emulator(executable=binary)
    status=s3.get_bucket_versioning(Bucket=bucket)
    assert status['Status']=='Suspended' and status['MFADelete']=='Disabled'
    assert s3.head_object(Bucket=bucket,Key='configuration/app.json')['VersionId']=='null'
    original=s3.get_object(Bucket=bucket,Key='configuration/app.json',VersionId=version)['Body'].read()
    assert json.loads(original)['message']=='Local development object'
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert not s3.list_buckets()['Buckets']
