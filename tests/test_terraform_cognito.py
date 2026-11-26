import json
import os
import shutil
import subprocess
from pathlib import Path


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
        ("aws_cognito_user_pool_client.app", first["pool"] + "/" + first["client"]),
    ]:
        subprocess.run([terraform, "state", "rm", resource], cwd=work, check=True, capture_output=True)
        run("import", resource, identifier)
    # Provider 6.70 does not recover the creation-only generate_secret setting on import.
    run("plan", "-out=import.tfplan")
    plan = json.loads(subprocess.check_output([terraform, "show", "-json", "import.tfplan"], cwd=work))
    changed = [r for r in plan["resource_changes"] if r["change"]["actions"] != ["no-op"]]
    assert len(changed) == 1 and changed[0]["address"] == "aws_cognito_user_pool_client.app"
    assert changed[0]["change"]["actions"] == ["delete", "create"]
    assert changed[0]["change"]["replace_paths"] == [["generate_secret"]]
    run("apply", "-auto-approve")
    imported = outputs()
    assert imported["pool"] == first["pool"] and imported["client"] != first["client"]
    assert imported["client_secret"] != first["client_secret"]
    first = imported
    assert "No changes" in run("plan", "-detailed-exitcode")
    variables += ["-var=environment=staging", "-var=token_minutes=30", "-var=extra_schema=true"]
    run("apply", "-auto-approve")
    assert outputs() == first
    process.kill()
    process.wait(timeout=15)
    emulator(executable=binary)
    assert "No changes" in run("plan", "-detailed-exitcode")
    run("destroy", "-auto-approve")
