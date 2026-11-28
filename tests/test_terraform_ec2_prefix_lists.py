import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_ec2_prefix_lists import describe, entries
from test_instances import ec2_client


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_prefix_list_import_resize_entries_drift_and_restart(emulator, tmp_path, version):
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    ec2 = ec2_client(endpoint)
    work = tmp_path/'terraform'
    terraform = str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-prefix-lists', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.74.0':
        path = work/'main.tf'; path.write_text(path.read_text().replace('= 6.74.0', '= '+version))
        shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl', work/'.terraform.lock.hcl')
    variables = ['-var=endpoint='+endpoint]
    def run(*args, error=None):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color',
            *(variables if args[0] != 'init' else []), *args[1:]], cwd=work, text=True, capture_output=True, timeout=180)
        text = result.stdout+result.stderr
        if error:
            assert result.returncode != 0 and error in text, text
        else:
            assert result.returncode == 0, text
        return text
    def output(name): return json.loads(subprocess.check_output([terraform, 'output', '-json', name], cwd=work))
    def unchanged(): assert 'No changes' in run('plan', '-detailed-exitcode')
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve'); unchanged()
    before = output('ids')
    prefix = before['aws_ec2_managed_prefix_list.networks']
    route = output('route')
    assert output('aws_owner') == 'AWS'
    assert output('entries') == [{'cidr': '192.0.2.0/24', 'description': 'original'}]
    associations = ec2.get_managed_prefix_list_associations(PrefixListId=prefix)['PrefixListAssociations']
    table = next(a['ResourceId'] for a in associations if a['ResourceId'].startswith('rtb-'))
    for address, identifier in dict(before, **{'aws_route.networks': table+'_'+prefix}).items():
        subprocess.check_call([terraform, 'state', 'rm', address], cwd=work, stdout=subprocess.DEVNULL)
        run('import', address, identifier)
    unchanged()
    initial_version = describe(ec2, prefix)['Version']
    for description, maximum, cidrs in [('changed', 4, ['192.0.2.0/24', '198.51.100.0/24', '203.0.113.0/24']),
                                      ('', 1, ['192.0.2.0/24']), ('restored', 2, ['192.0.2.0/24'])]:
        (work/'changes.auto.tfvars.json').write_text(json.dumps(dict(name='renamed', description=description, maximum=maximum, cidrs=cidrs)))
        if version == '5.100.0':
            # This provider shadows its outer ModifyManagedPrefixList input when
            # removing descriptions. The subsequent add reuses the stale version.
            previous = describe(ec2, prefix)['Version']
            run('apply', '-auto-approve', error='PrefixListVersionMismatch')
            assert describe(ec2, prefix)['Version'] == previous+1
            assert all(entry['Cidr'] != '192.0.2.0/24' for entry in entries(ec2, prefix))
        # Refreshing after the older provider's failure recovers the removed entry.
        run('apply', '-auto-approve'); unchanged()
        assert output('ids') == before and output('route') == route
        found = describe(ec2, prefix)
        assert found['PrefixListName'] == 'renamed' and found['MaxEntries'] == maximum
        assert found['Version'] > initial_version
        assert entries(ec2, prefix) == [{'Cidr': cidr, **({'Description': description} if description else {})} for cidr in sorted(cidrs)]
    ec2.modify_managed_prefix_list(PrefixListId=prefix, CurrentVersion=describe(ec2, prefix)['Version'],
                                  AddEntries=[{'Cidr': '203.0.113.0/24', 'Description': 'drift'}])
    run('apply', '-auto-approve'); unchanged()
    assert entries(ec2, prefix) == [{'Cidr': '192.0.2.0/24', 'Description': 'restored'}]
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    unchanged()
    assert output('ids') == before
    run('destroy', '-auto-approve')
    assert not ec2.describe_managed_prefix_lists(Filters=[{'Name': 'owner-id', 'Values': ['123456789012']}])['PrefixLists']
