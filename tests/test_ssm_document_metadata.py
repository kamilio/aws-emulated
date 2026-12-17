"""SDK round trips for stored document formats and per-version review metadata."""
import hashlib
import json

from test_launch_templates import error
from test_ssm import client

YAML = """schemaVersion: '2.2'
description: application settings
parameters:
  Label:
    type: String
    description: Local label
    default: sample
  Tags:
    type: StringList
    default: [alpha, beta]
"""


def test_yaml_content_hash_conversion_parameters_and_tag_versions(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    name = 'application-settings'
    description = api.create_document(Name=name, DocumentFormat='YAML', Content=YAML,
        Tags=[{'Key':'stage','Value':'initial'}])['DocumentDescription']
    assert description['HashType']=='Sha256'
    assert description['Hash']==hashlib.sha256(YAML.encode()).hexdigest()
    params = {v['Name']:v for v in description['Parameters']}
    assert params['Label']==dict(Name='Label',Type='String',Description='Local label',DefaultValue='sample')
    assert json.loads(params['Tags']['DefaultValue'])==['alpha','beta']
    assert api.get_document(Name=name,DocumentFormat='YAML')['Content']==YAML
    doc = api.get_document(Name=name)
    assert doc['DocumentFormat']=='JSON'
    assert json.loads(doc['Content'])['parameters']['Label']['default']=='sample'
    api.update_document(Name=name,DocumentVersion='$LATEST',DocumentFormat='JSON',
                        Content='{"schemaVersion":"2.2","description":"second"}')
    assert 'second' in api.get_document(Name=name,DocumentVersion='2',DocumentFormat='YAML')['Content']
    assert api.describe_document(Name=name,DocumentVersion='2')['Document']['Parameters']==[]
    args = dict(ResourceId=name,ResourceType='Document')
    api.add_tags_to_resource(**args, Tags=[{'Key':'stage','Value':'final'},{'Key':'old','Value':'1'}])
    api.remove_tags_from_resource(**args,TagKeys=['old'])
    process.terminate()
    process.wait(timeout=15)
    emulator()
    tags = [{'Key':'stage','Value':'final'}]
    assert api.list_tags_for_resource(**args)['TagList']==tags
    for version in ['1','2']:
        assert api.describe_document(Name=name, DocumentVersion=version)['Document']['Tags']==tags
    error('InvalidDocumentContent',api.update_document,Name=name,Content='bad: [',DocumentFormat='YAML')
    assert len(api.list_document_versions(Name=name)['DocumentVersions'])==2


def test_change_template_review_history_is_versioned(emulator):
    process,endpoint,_=emulator()
    api = client(endpoint)
    name='local-change'
    api.create_document(Name=name,DocumentType='Automation.ChangeTemplate',Content='{"schemaVersion":"0.3"}')
    def review(action, comment, version='1'):
        api.update_document_metadata(Name=name,DocumentVersion=version, DocumentReviews={
            'Action':action,'Comment':[{'Type':'Comment','Content':comment}]})
    args=dict(Name=name,DocumentVersion='1',Metadata='DocumentReviews')
    error('InvalidDocumentOperation',review,action='Approve',comment='too early')
    review('SendForReview','first')
    assert api.describe_document(Name=name)['Document']['PendingReviewVersion']=='1'
    review('UpdateReview','updated')
    review('Reject','revise')
    review('SendForReview','again')
    review('Approve','accepted')
    api.update_document(Name=name,DocumentVersion='$LATEST',Content='{"schemaVersion":"0.3","description":"changed"}')
    review('SendForReview','new','2')
    first=api.list_document_metadata_history(**args,MaxResults=2)
    process.terminate()
    process.wait(timeout=15)
    emulator()
    second=api.list_document_metadata_history(**args,NextToken=first['NextToken'])
    rows=first['Metadata']['ReviewerResponse']+second['Metadata']['ReviewerResponse']
    assert [r['ReviewStatus'] for r in rows]==['PENDING','PENDING','REJECTED','PENDING','APPROVED']
    assert [r['Comment'][0]['Content'] for r in rows]==['first','updated','revise','again','accepted']
    current=api.describe_document(Name=name, DocumentVersion='$LATEST')['Document']
    assert current['ApprovedVersion']=='1' and current['PendingReviewVersion']=='2'
    assert current['ReviewStatus']=='PENDING'
    error('InvalidNextToken',api.list_document_metadata_history,Name=name,DocumentVersion='2',
          Metadata='DocumentReviews',NextToken=first['NextToken'])
    error('InvalidDocument',client(endpoint,region='eu-west-1').list_document_metadata_history,**args)
