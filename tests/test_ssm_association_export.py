import time

from test_ssm import client
from test_ssm_compliance_associations import NODE, association, runbook
from test_ssm_compliance_inventory import ITEM, SUMMARY
from test_ssm_inventory_export import BUCKET, DEST, rows


def test_auto_association_background_completion_exports_and_deletion_clears(emulator):
    _, endpoint, _ = emulator()
    api, s3 = client(endpoint), client(endpoint, 's3')
    s3.create_bucket(Bucket=BUCKET)
    runbook(api, 'PT1S')
    api.create_resource_data_sync(SyncName='daily', S3Destination=DEST)
    association_id = association(api, 'automatic', 'AUTO')
    partition = 'accountid=000000000000/region=us-east-1/resourcetype=EC2Instance'
    item_key = f'daily/{ITEM}/{partition}/{NODE}.json'
    summary_key = f'daily/{SUMMARY}/{partition}/{NODE}.json'

    # Poll only S3 so completion and export must come from the background worker.
    exported_items, exported_summaries = [], []
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        keys = {obj['Key'] for obj in
                s3.list_objects_v2(Bucket=BUCKET).get('Contents', [])}
        if {item_key, summary_key} <= keys:
            exported_items = rows(s3, item_key)
            exported_summaries = rows(s3, summary_key)
            if exported_items and exported_summaries:
                break
        time.sleep(.1)

    row, = exported_items
    assert row['Id'] == association_id
    assert row['ResourceId'] == NODE
    assert row['ComplianceType'] == 'Association'
    assert row['Status'] == 'COMPLIANT'
    assert row['Severity'] == 'HIGH'
    summary, = exported_summaries
    assert summary['ResourceId'] == NODE
    assert summary['ComplianceType'] == 'Association'
    assert summary['Status'] == 'COMPLIANT'
    assert summary['CompliantHighCount'] == '1'
    assert summary['NonCompliantHighCount'] == '0'

    api.delete_association(AssociationId=association_id)
    for key in (item_key, summary_key):
        assert s3.get_object(Bucket=BUCKET, Key=key)['Body'].read() == b''
