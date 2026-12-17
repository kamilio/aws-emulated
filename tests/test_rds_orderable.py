"""Orderable discovery describes the configured native engines and local capabilities."""
import xml.etree.ElementTree as ET

import pytest
import requests

from test_rds import client, error
from test_rds_instances import postgres
from test_rds_mysql import mysql


@pytest.mark.parametrize('engine', ['postgres', 'mysql', 'aurora-postgresql', 'aurora-mysql'])
def test_orderable_native_catalog(emulator, postgres, mysql, engine):
    _, endpoint, _ = emulator('--postgres-bin', str(postgres), '--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = client(endpoint)
    version = api.describe_db_engine_versions(Engine=engine)['DBEngineVersions'][0]['EngineVersion']
    result = api.describe_orderable_db_instance_options(Engine=engine, MaxRecords=1000)
    rows = result['OrderableDBInstanceOptions']
    assert rows and 'Marker' not in result
    assert all(row['EngineVersion'] == version and row['Engine'] == engine for row in rows)
    assert all(row['Vpc'] and not row['SupportsIops'] and row['SupportedNetworkTypes'] == ['IPV4'] for row in rows)
    assert all(row['ReadReplicaCapable'] for row in rows)
    aurora = engine.startswith('aurora-')
    assert {row['StorageType'] for row in rows} == ({'aurora'} if aurora else {'gp2', 'gp3', 'standard'})
    assert any(row['DBInstanceClass'] == 'db.serverless' for row in rows) == aurora
    assert all(row['SupportsClusters'] == aurora and row['SupportsHttpEndpoint'] == aurora for row in rows)
    chosen = rows[0]
    filtered = api.describe_orderable_db_instance_options(Engine=engine, EngineVersion=version, DBInstanceClass=chosen['DBInstanceClass'], LicenseModel=chosen['LicenseModel'], Vpc=True)['OrderableDBInstanceOptions']
    assert filtered == [r for r in rows if r['DBInstanceClass'] == chosen['DBInstanceClass']]
    for fields in [{'EngineVersion':'999.99'}, {'DBInstanceClass':'db.nonsense'}, {'LicenseModel':'bring-your-own-license'}, {'Vpc':False}, {'AvailabilityZoneGroup':'us-east-1-bos-1'}]:
        assert api.describe_orderable_db_instance_options(Engine=engine, **fields)['OrderableDBInstanceOptions'] == []
    assert api.describe_orderable_db_instance_options(Engine='oracle-ee')['OrderableDBInstanceOptions'] == []
    pages = list(api.get_paginator('describe_orderable_db_instance_options').paginate(Engine=engine, PaginationConfig={'PageSize':20}))
    assert [row for page in pages for row in page['OrderableDBInstanceOptions']] == rows
    if not aurora:
        assert len(pages) == 2 and 'Marker' in pages[0]
        error('InvalidParameterValue', api.describe_orderable_db_instance_options, Engine=engine, Vpc=True, Marker=pages[0]['Marker'])


@pytest.mark.parametrize('field,value', [('Engine',''), ('Vpc','maybe'), ('MaxRecords','19'), ('MaxRecords','1001'), ('Marker','invalid'), ('Filters.Filter.1.Name','engine')])
def test_orderable_query_validation(emulator, postgres, field, value):
    _, endpoint, _ = emulator('--postgres-bin', str(postgres))
    response = requests.post(endpoint, data={'Action':'DescribeOrderableDBInstanceOptions', 'Version':'2014-10-31', 'Engine':'postgres', field:value}, timeout=10)
    assert response.status_code == 400, response.text
    assert ET.fromstring(response.content).find('.//{*}Code').text == 'InvalidParameterValue'


def test_orderable_missing_dependency_is_explicit(emulator, tmp_path):
    binaries = tmp_path/'missing-postgres'
    binaries.mkdir()
    _, endpoint, _ = emulator('--postgres-bin', str(binaries))
    response = error('InternalError', client(endpoint).describe_orderable_db_instance_options, Engine='postgres')
    assert 'AWS_MOCK_POSTGRES_BIN' in response['Error']['Message']
