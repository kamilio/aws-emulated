import json
import os
import shutil
import subprocess
from pathlib import Path

from test_cognito import client
from test_cognito_auth import login, refresh, decode


def test_cognito_pool_client_import_update_restart_destroy(emulator, tmp_path):
    binary = os.environ.get("AWS_MOCK_COGNITO_BINARY")
    process, endpoint, _ = emulator(executable=binary)
    terraform = str(Path(".tools/terraform").resolve())
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/cognito", work,
                    ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))
    variables = ["-var=endpoint=" + endpoint]

    def run(*args, variables=variables):
        result = subprocess.run(
            [terraform, args[0], "-input=false", "-no-color", *variables, *args[1:]],
            cwd=work, text=True, capture_output=True, timeout=240,
            env=dict(os.environ, AWS_ENDPOINT_URL=endpoint),
        )
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    def outputs():
        return {k: v["value"] for k, v in json.loads(
            subprocess.check_output([terraform, "output", "-json"], cwd=work)).items()}

    run("init", "-lockfile=readonly", variables=[])
    run("apply", "-auto-approve")
    first = outputs()
    assert first["pool"].startswith("us-east-1_") and first["client_secret"]
    assert "No changes" in run("plan", "-detailed-exitcode")
    for resource, identifier in [
        ("aws_cognito_user_pool.app", first["pool"]),
        ("aws_cognito_user_pool_domain.app", first["domain"]),
        ("aws_cognito_user.developer", first["pool"] + "/developer"),
        ("aws_cognito_user_group.developers", first["pool"] + "/developers"),
        ("aws_cognito_user_in_group.developer", first["membership"]),
        ("aws_cognito_user_pool_client.app", first["pool"] + "/" + first["client"]),
    ]:
        subprocess.run([terraform, "state", "rm", resource], cwd=work, check=True, capture_output=True)
        run("import", resource, identifier)
    # Provider 6.70 does not recover the creation-only generate_secret setting on import.
    run("plan", "-out=import.tfplan")
    plan = json.loads(subprocess.check_output([terraform, "show", "-json", "import.tfplan"], cwd=work))
    changed = [r for r in plan["resource_changes"] if r["change"]["actions"] != ["no-op"]]
    changed = {r["address"]: r["change"] for r in changed}
    assert set(changed) == {"aws_cognito_user_pool_client.app", "aws_cognito_user.developer"}
    assert changed["aws_cognito_user_pool_client.app"]["actions"] == ["delete", "create"]
    assert changed["aws_cognito_user_pool_client.app"]["replace_paths"] == [["generate_secret"]]
    # User import cannot read back the password or invitation action; reapply them in place.
    user_change = changed["aws_cognito_user.developer"]
    assert user_change["actions"] == ["update"]
    assert {k for k in user_change["after"] if user_change["before"].get(k) != user_change["after"][k]} == {"password", "message_action"}
    run("apply", "-auto-approve")
    imported = outputs()
    assert imported["pool"] == first["pool"] and imported["client"] != first["client"]
    assert imported["client_secret"] != first["client_secret"]
    first = imported
    api = client(endpoint, account="test")
    app = {"ClientId": first["client"], "ClientSecret": first["client_secret"]}
    tokens = login(api, app)["AuthenticationResult"]
    assert api.get_user(AccessToken=tokens["AccessToken"])["Username"] == "developer"
    assert "No changes" in run("plan", "-detailed-exitcode")
    variables += ["-var=environment=staging", "-var=token_minutes=30", "-var=extra_schema=true", "-var=login_version=2"]
    run("apply", "-auto-approve")
    assert outputs() == first
    process.kill()
    process.wait(timeout=15)
    emulator(executable=binary)
    assert api.describe_user_pool_domain(Domain=first["domain"])["DomainDescription"]["ManagedLoginVersion"] == 2
    assert api.describe_user_pool(UserPoolId=first["pool"])["UserPool"]["EstimatedNumberOfUsers"] == 1
    renewed = refresh(api, app, tokens["RefreshToken"])
    claims = json.loads(decode(renewed["IdToken"].split(".")[1]))
    assert claims["cognito:groups"] == ["developers"]
    assert claims["cognito:preferred_role"] == "arn:aws:iam::123456789012:role/staging-developer"
    attributes = api.get_user(AccessToken=renewed["AccessToken"])["UserAttributes"]
    assert {"Name": "custom:tenant", "Value": "staging"} in attributes
    assert {"Name": "email_verified", "Value": "true"} in attributes
    assert "No changes" in run("plan", "-detailed-exitcode")
    run("destroy", "-auto-approve")
