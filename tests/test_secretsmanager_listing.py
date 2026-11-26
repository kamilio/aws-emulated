import sqlite3

from test_rds import client, error


def test_list_sort_fields_pagination_filters_and_restart(emulator):
    process, endpoint, state = emulator()
    api = client(endpoint, 'secretsmanager')
    for index, name in enumerate(['z-last-name', 'a-first-name', 'm-middle-name']):
        arn = api.create_secret(Name=name, SecretString=name, Description='selected')['ARN']
        # Distinct persisted timestamps avoid sleeps and day-boundary assumptions.
        with sqlite3.connect(state) as db:
            db.execute("UPDATE secrets SET document=json_set(document,'$.CreatedDate',?,'$.LastChangedDate',?) WHERE arn=?", (1700000000+index, 1700000000-index, arn))
            if index != 1:
                db.execute("UPDATE secrets SET document=json_set(document,'$.LastAccessedDate',?) WHERE arn=?", (1699920000-index*86400, arn))
    expected = {
        None: ['z-last-name', 'a-first-name', 'm-middle-name'],
        'created-date': ['z-last-name', 'a-first-name', 'm-middle-name'],
        'last-changed-date': ['m-middle-name', 'a-first-name', 'z-last-name'],
        'last-accessed-date': ['a-first-name', 'm-middle-name', 'z-last-name'],
        'name': ['a-first-name', 'm-middle-name', 'z-last-name'],
    }
    api.create_secret(Name='outside-filter', Description='unselected')

    def verify():
        for field, names in expected.items():
            for order in ['asc', 'desc']:
                args = {'SortOrder': order, 'MaxResults': 1, 'Filters': [{'Key': 'description', 'Values': ['selected']}]}
                if field is not None:
                    args['SortBy'] = field
                found = []
                for _ in range(len(names)):
                    page = api.list_secrets(**args)
                    found.extend(v['Name'] for v in page['SecretList'])
                    if 'NextToken' not in page:
                        break
                    args['NextToken'] = page['NextToken']
                assert 'NextToken' not in page
                assert found == (names if order == 'asc' else list(reversed(names))), (field, order, found)
    verify()
    api.delete_secret(SecretId='a-first-name', RecoveryWindowInDays=7)
    assert len(api.list_secrets()['SecretList']) == 3
    assert len(api.list_secrets(IncludePlannedDeletion=True)['SecretList']) == 4
    api.restore_secret(SecretId='a-first-name')
    process.kill(); process.wait(timeout=10); emulator()
    verify()
    for options in [{'SortBy': 'invalid'}, {'SortOrder': 'invalid'}]:
        error('InvalidParameterException', api.list_secrets, **options)


def test_description_filters_use_case_insensitive_prefixes(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'secretsmanager')
    api.create_secret(Name='matching', Description='Production database')
    api.create_secret(Name='substring', Description='staging Production database')
    api.create_secret(Name='no-description')
    def names(value):
        return {v['Name'] for v in api.list_secrets(Filters=[{'Key': 'description', 'Values': [value]}])['SecretList']}
    assert names('pRoDuCtIoN') == {'matching'}
    assert names('database') == set()
    assert names('!production') == {'substring', 'no-description'}
    assert names('') == {'matching', 'substring', 'no-description'}
