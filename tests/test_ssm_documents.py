from test_ssm import client
from test_launch_templates import error


def test_document_versions_default_content_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    created = api.create_document(Name='plain-fixture', Content='first fixture',
                                  DocumentType='ApplicationConfiguration', DocumentFormat='Text',
                                  VersionName='initial', DisplayName='Fixture',
                                  Tags=[{'Key': 'suite', 'Value': 'documents'}])['DocumentDescription']
    assert created['DocumentVersion'] == created['DefaultVersion'] == created['LatestVersion'] == '1'
    assert created['Status'] == 'Active'
    error('DocumentAlreadyExists', api.create_document, Name='plain-fixture', Content='other', DocumentFormat='Text')
    updated = api.update_document(Name='plain-fixture', Content='second fixture', DocumentFormat='Text',
                                  DocumentVersion='$LATEST', VersionName='second')['DocumentDescription']
    assert updated['LatestVersion'] == '2' and updated['DefaultVersion'] == '1'
    assert api.get_document(Name='plain-fixture')['Content'] == 'first fixture'
    assert api.get_document(Name='plain-fixture', DocumentVersion='$LATEST')['Content'] == 'second fixture'
    assert api.describe_document(Name='plain-fixture', VersionName='initial')['Document']['DocumentVersion'] == '1'
    error('InvalidDocumentVersion', api.update_document, Name='plain-fixture', Content='third fixture',
          DocumentFormat='Text', DocumentVersion='1')
    error('DuplicateDocumentContent', api.update_document, Name='plain-fixture', Content='second fixture',
          DocumentFormat='Text', DocumentVersion='$LATEST')
    error('DuplicateDocumentVersionName', api.update_document, Name='plain-fixture', Content='third fixture',
          DocumentFormat='Text', DocumentVersion='$LATEST', VersionName='second')
    default = api.update_document_default_version(Name='plain-fixture', DocumentVersion='2')['Description']
    assert default == {'Name': 'plain-fixture', 'DefaultVersion': '2', 'DefaultVersionName': 'second'}
    process.terminate()
    process.wait(timeout=15)
    emulator()
    assert api.get_document(Name='plain-fixture')['Content'] == 'second fixture'
    error('InvalidDocumentOperation', api.delete_document, Name='plain-fixture', DocumentVersion='2')
    api.delete_document(Name='plain-fixture', VersionName='initial')
    error('InvalidDocumentVersion', api.get_document, Name='plain-fixture', DocumentVersion='1')
    api.delete_document(Name='plain-fixture')
    error('InvalidDocument', api.get_document, Name='plain-fixture')


def test_document_lists_pages_filters_and_scope(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    for name in ['alpha-fixture', 'beta-fixture']:
        api.create_document(Name=name, Content='fixture', DocumentFormat='Text', DocumentType='ApplicationConfiguration')
    api.update_document(Name='alpha-fixture', Content='new fixture', DocumentFormat='Text', DocumentVersion='$LATEST')
    page = api.list_documents(MaxResults=1)
    assert [v['Name'] for v in page['DocumentIdentifiers']] == ['alpha-fixture']
    assert [v['Name'] for v in api.list_documents(NextToken=page['NextToken'])['DocumentIdentifiers']] == ['beta-fixture']
    error('InvalidNextToken', api.list_document_versions, Name='alpha-fixture', NextToken=page['NextToken'])
    versions = api.list_document_versions(Name='alpha-fixture', MaxResults=1)
    assert versions['DocumentVersions'][0]['IsDefaultVersion'] is True
    assert api.list_document_versions(Name='alpha-fixture', NextToken=versions['NextToken'])['DocumentVersions'][0]['DocumentVersion'] == '2'
    assert len(api.list_documents(Filters=[{'Key': 'Name', 'Values': ['alpha']}])['DocumentIdentifiers']) == 1
    assert len(api.list_documents(DocumentFilterList=[{'Key': 'Owner', 'Value': 'Self'}])['DocumentIdentifiers']) == 2
    error('InvalidFilterKey', api.list_documents, Filters=[{'Key': 'Unknown', 'Values': ['x']}])
    for other in [client(endpoint, region='us-west-2'), client(endpoint, account='111111111111')]:
        assert other.list_documents()['DocumentIdentifiers'] == []
        error('InvalidDocument', other.get_document, Name='alpha-fixture')


def test_document_invalid_content_is_atomic(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    error('InvalidDocumentContent', api.create_document, Name='bad-fixture', Content='{')
    error('InvalidDocument', api.get_document, Name='bad-fixture')
    doc = api.create_document(Name='json-fixture', Content='{"schemaVersion":"2.2","description":"metadata fixture"}')['DocumentDescription']
    assert doc['SchemaVersion'] == '2.2' and doc['Description'] == 'metadata fixture'
    error('InvalidDocumentContent', api.update_document, Name='json-fixture', Content='{', DocumentVersion='$LATEST')
    assert len(api.list_document_versions(Name='json-fixture')['DocumentVersions']) == 1
    error('InvalidDocumentVersion', api.update_document_default_version, Name='json-fixture', DocumentVersion='999')
    assert api.describe_document(Name='json-fixture')['Document']['DefaultVersion'] == '1'
