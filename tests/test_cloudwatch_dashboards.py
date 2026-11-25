import json
import xml.etree.ElementTree as ET

import pytest
import requests
from botocore.exceptions import ClientError
from test_cloudwatch_metrics import client


def body(markdown='Local dashboard'):
    return json.dumps({'widgets': [{'type': 'text', 'width': 12, 'height': 4, 'properties': {'markdown': markdown}}]}, ensure_ascii=False)


def test_global_dashboard_exact_document_tags_updates_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    original = body('Local résumé 🚀')
    assert api.put_dashboard(DashboardName='application', DashboardBody=original, Tags=[{'Key': 'Environment', 'Value': 'local'}])['DashboardValidationMessages'] == []
    dashboard = api.get_dashboard(DashboardName='application')
    arn = dashboard['DashboardArn']
    assert arn == 'arn:aws:cloudwatch::000000000000:dashboard/application'
    assert dashboard['DashboardBody'] == original
    entries = api.list_dashboards(DashboardNamePrefix='app')['DashboardEntries']
    assert len(entries) == 1
    assert entries[0]['Size'] == len(original.encode())
    assert entries[0]['LastModified'].tzinfo is not None
    other_region = client(endpoint, 'eu-west-1')
    assert other_region.get_dashboard(DashboardName='application')['DashboardBody'] == original
    for isolated in [client(endpoint, account='123456789012'), client(endpoint, 'cn-north-1')]:
        with pytest.raises(ClientError) as error: isolated.get_dashboard(DashboardName='application')
        assert error.value.response['Error']['Code'] == 'ResourceNotFound'
        assert error.value.response['ResponseMetadata']['HTTPStatusCode'] == 404
        assert isolated.list_dashboards()['DashboardEntries'] == []
    replacement = body('Updated')
    other_region.put_dashboard(DashboardName='application', DashboardBody=replacement, Tags=[{'Key': 'Environment', 'Value': 'ignored-on-update'}])
    assert api.get_dashboard(DashboardName='application')['DashboardBody'] == replacement
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags'] == [{'Key': 'Environment', 'Value': 'local'}]
    api.tag_resource(ResourceARN=arn, Tags=[{'Key': 'Owner', 'Value': 'developer'}, {'Key': 'Environment', 'Value': 'test'}])
    other_region.untag_resource(ResourceARN=arn, TagKeys=['Environment'])
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_dashboard(DashboardName='application')['DashboardBody'] == replacement
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags'] == [{'Key': 'Owner', 'Value': 'developer'}]
    api.delete_dashboards(DashboardNames=['missing', 'application', 'application'])
    assert api.list_dashboards()['DashboardEntries'] == []
    with pytest.raises(ClientError) as error: api.list_tags_for_resource(ResourceARN=arn)
    assert error.value.response['ResponseMetadata']['HTTPStatusCode'] == 404


def test_invalid_dashboard_update_and_delete_preserve_stored_document(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    original = body()
    api.put_dashboard(DashboardName='valid', DashboardBody=original)
    for malformed in ['{', '[]', '{} trailing', '{"widgets":{}}', '{"widgets":[{"type":"unknown","properties":{}}]}', '{"widgets":[{"type":"text","width":25,"properties":{}}]}']:
        with pytest.raises(ClientError) as error: api.put_dashboard(DashboardName='valid', DashboardBody=malformed)
        assert error.value.response['Error']['Code'] == 'InvalidParameterInput'
        assert error.value.response['dashboardValidationMessages'][0]['DataPath'].startswith('/')
        assert api.get_dashboard(DashboardName='valid')['DashboardBody'] == original
    with pytest.raises(ClientError): api.delete_dashboards(DashboardNames=['valid', 'bad name'])
    assert api.get_dashboard(DashboardName='valid')['DashboardBody'] == original
    arn = api.get_dashboard(DashboardName='valid')['DashboardArn']
    api.tag_resource(ResourceARN=arn, Tags=[{'Key': f'key-{i:02}', 'Value': ''} for i in range(50)])
    with pytest.raises(ClientError): api.tag_resource(ResourceARN=arn, Tags=[{'Key': 'overflow', 'Value': 'no'}])
    assert len(api.list_tags_for_resource(ResourceARN=arn)['Tags']) == 50
    with pytest.raises(ClientError): api.tag_resource(ResourceARN=arn, Tags=[{'Key': 'aws:reserved', 'Value': 'no'}])
    api.delete_dashboards(DashboardNames=['valid'])


def test_dashboard_catalog_pagination_and_cross_region_tokens(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    for index in range(1001): api.put_dashboard(DashboardName=f'dashboard-{index:04}', DashboardBody='{"widgets":[]}')
    first = api.list_dashboards(DashboardNamePrefix='dashboard-')
    assert len(first['DashboardEntries']) == 1000
    last = client(endpoint, 'eu-west-1').list_dashboards(DashboardNamePrefix='dashboard-', NextToken=first['NextToken'])
    assert [d['DashboardName'] for d in last['DashboardEntries']] == ['dashboard-1000']
    assert 'NextToken' not in last
    with pytest.raises(ClientError): api.list_dashboards(DashboardNamePrefix='other-', NextToken=first['NextToken'])
    with pytest.raises(ClientError): client(endpoint, account='123456789012').list_dashboards(DashboardNamePrefix='dashboard-', NextToken=first['NextToken'])


def test_query_dashboard_tags_are_strings_and_listing_uses_datetime(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    def call(action, **fields):
        response = requests.post(endpoint, data={'Action': action, 'Version': '2010-08-01', **fields}, timeout=5)
        assert response.status_code == 200, response.text
        return ET.fromstring(response.text)
    call('PutDashboard', DashboardName='query', DashboardBody=body(), **{'Tags.member.1.Key': 'Release', 'Tags.member.1.Value': '123'})
    arn = api.get_dashboard(DashboardName='query')['DashboardArn']
    call('TagResource', ResourceARN=arn, **{'Tags.member.1.Key': 'Release', 'Tags.member.1.Value': 'beta'})
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags'] == [{'Key': 'Release', 'Value': 'beta'}]
    listing = call('ListDashboards')
    ns = {'cw': 'http://monitoring.amazonaws.com/doc/2010-08-01/'}
    assert listing.findtext('.//cw:LastModified', namespaces=ns).endswith('Z')
    call('DeleteDashboards', **{'DashboardNames.member.1': 'query'})


def test_dashboard_body_limit_applies_before_outer_json_escaping(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    document = body('"' * 300000)
    assert len(document.encode()) < 1024 * 1024
    assert len(json.dumps({'DashboardName': 'large', 'DashboardBody': document}).encode()) > 1024 * 1024
    api.put_dashboard(DashboardName='large', DashboardBody=document)
    assert api.get_dashboard(DashboardName='large')['DashboardBody'] == document
    api.delete_dashboards(DashboardNames=['large'])
    response = requests.post(endpoint, data={'Action': 'PutDashboard', 'Version': '2010-08-01',
        'DashboardName': 'broken', 'DashboardBody': '[]'}, timeout=5)
    assert response.status_code == 400
    ns = {'cw': 'http://monitoring.amazonaws.com/doc/2010-08-01/'}
    assert ET.fromstring(response.text).findtext('.//cw:dashboardValidationMessages/cw:member/cw:DataPath', namespaces=ns) == '/'
