"""Major-version discovery shares the installed native engine catalog."""
import os
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest
import requests

from test_rds import client, error
from test_rds_instances import postgres
from test_rds_mysql import mysql


@pytest.mark.parametrize('pg_major', ['16', '18'])
def test_major_versions_match_installed_postgres_mysql_and_aurora(emulator, postgres, mysql, pg_major):
    if pg_major == '18':
        configured = os.environ.get('AWS_MOCK_POSTGRES18_BIN')
        if not configured:
            pytest.skip('Set AWS_MOCK_POSTGRES18_BIN for PostgreSQL 18')
        postgres = Path(configured)
    process, endpoint, _ = emulator('--postgres-bin', str(postgres), '--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = client(endpoint)
    minor = api.describe_db_engine_versions()['DBEngineVersions']
    expected = {(v['Engine'], '.'.join(v['EngineVersion'].split('.')[:2 if 'mysql' in v['Engine'] else 1])) for v in minor}
    result = api.describe_db_major_engine_versions(MaxRecords=20)
    versions = result['DBMajorEngineVersions']
    assert 'Marker' not in result
    assert {(v['Engine'], v['MajorEngineVersion']) for v in versions} == expected
    assert len(versions) == 4
    assert {v['MajorEngineVersion'] for v in versions if 'postgres' in v['Engine']} == {pg_major}
    for version in versions:
        engine, major = version['Engine'], version['MajorEngineVersion']
        assert version['SupportedEngineLifecycles'] == [
            {'LifecycleSupportName': 'open-source-rds-standard-support'},
            {'LifecycleSupportName': 'open-source-rds-extended-support'},
        ]
        assert api.describe_db_major_engine_versions(Engine=engine, MajorEngineVersion=major)['DBMajorEngineVersions'] == [version]
        assert api.describe_db_major_engine_versions(Engine=engine, MajorEngineVersion=major+'.999')['DBMajorEngineVersions'] == []
    assert api.describe_db_major_engine_versions(MajorEngineVersion=pg_major)['DBMajorEngineVersions'] == [v for v in versions if v['MajorEngineVersion'] == pg_major]
    assert api.describe_db_major_engine_versions(Engine='oracle-ee')['DBMajorEngineVersions'] == []
    # The runtime exposes four rows, below AWS's minimum service page size of 20.
    # Exercise the SDK paginator and its resumable client-side truncation as well.
    paginator = api.get_paginator('describe_db_major_engine_versions')
    first = paginator.paginate(PaginationConfig={'MaxItems': 2, 'PageSize': 20}).build_full_result()
    rest = paginator.paginate(PaginationConfig={'StartingToken': first['NextToken'], 'PageSize': 20}).build_full_result()
    assert first['DBMajorEngineVersions'] + rest['DBMajorEngineVersions'] == versions
    process.kill(); process.wait(timeout=15); emulator()
    assert api.describe_db_major_engine_versions()['DBMajorEngineVersions'] == versions


@pytest.mark.parametrize('field,value', [('Engine',''), ('Engine','x'*51), ('MajorEngineVersion',''), ('MajorEngineVersion','x'*51), ('Marker',''), ('Marker','x'*341), ('Marker','invalid'), ('MaxRecords','19'), ('MaxRecords','101'), ('Filters.Filter.1.Name','engine')])
def test_major_version_query_validation(emulator, postgres, field, value):
    _, endpoint, _ = emulator('--postgres-bin', str(postgres))
    # Send raw Query fields to exercise service validation, not botocore's preflight.
    response = requests.post(endpoint, data={'Action':'DescribeDBMajorEngineVersions', 'Version':'2014-10-31', 'Engine':'postgres', field:value}, timeout=10)
    assert response.status_code == 400, response.text
    assert ET.fromstring(response.content).find('.//{*}Code').text == 'InvalidParameterValue'


def test_major_version_missing_native_dependency_is_explicit(emulator, tmp_path):
    binaries = tmp_path/'missing-postgres'
    binaries.mkdir()
    _, endpoint, _ = emulator('--postgres-bin', str(binaries))
    response = error('InternalError', client(endpoint).describe_db_major_engine_versions, Engine='postgres')
    assert 'AWS_MOCK_POSTGRES_BIN' in response['Error']['Message']
