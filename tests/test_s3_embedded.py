import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import time

import pytest
import requests
from test_s3_website import setup, browser
from test_s3_object_lock import future, rejected


def test_embedded_s3_router_serves_website_and_rest_without_other_services(tmp_path):
    metadata=json.loads(subprocess.check_output(['cargo','metadata','--no-deps','--format-version','1']))
    binary=Path(os.environ.get('AWS_MOCK_S3_EXAMPLE_BINARY',str(Path(metadata['target_directory'])/'debug/examples/s3')))
    if not binary.is_file():pytest.skip('Build the S3-only embedded example first')
    database=tmp_path/'embedded.sqlite';log=tmp_path/'server.log';endpoint=None;processes=[]
    def start():
        nonlocal endpoint
        env=dict(os.environ,AWS_MOCK_BIND=endpoint.removeprefix('http://') if endpoint else '127.0.0.1:0',AWS_MOCK_DATA=str(database))
        with log.open('w') as output:process=subprocess.Popen([str(binary)],env=env,stdout=output,stderr=output)
        processes.append(process)
        for _ in range(200):
            assert process.poll() is None,log.read_text()
            match=re.search(r'address=([0-9.]+:\d+)',log.read_text())
            if match:
                endpoint='http://'+match.group(1)
                if requests.get(endpoint,timeout=1).status_code==200:return process
            time.sleep(.05)
        raise AssertionError(log.read_text())
    try:
        process=start();s3=setup(endpoint)
        s3.create_bucket(Bucket='embedded-lock',ObjectLockEnabledForBucket=True)
        locked=s3.put_object(Bucket='embedded-lock',Key='protected',Body=b'locked data',ObjectLockMode='GOVERNANCE',ObjectLockRetainUntilDate=future())['VersionId']
        page=s3.list_buckets(MaxBuckets=1)
        assert [item['Name'] for item in page['Buckets']]==['embedded-lock']
        assert page['Buckets'][0]['BucketRegion']=='us-east-1'
        assert [item['Name'] for item in s3.list_buckets(MaxBuckets=1,ContinuationToken=page['ContinuationToken'])['Buckets']]==['local-website']
        assert browser(endpoint).status_code==200
        assert s3.get_object(Bucket='local-website',Key='index.html')['Body'].read()==b'<h1>Local website</h1>'
        with sqlite3.connect(database) as db:
            tables=[r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")]
            assert tables and all(t.startswith(('s3_','sqlite_')) or t in {'service_metric_owners','service_metric_pending'} for t in tables),tables
        process.kill();process.wait(timeout=10);start()
        assert browser(endpoint).text=='<h1>Local website</h1>'
        rejected(s3.delete_object,Bucket='embedded-lock',Key='protected',VersionId=locked)
        assert s3.get_object(Bucket='embedded-lock',Key='protected',VersionId=locked)['Body'].read()==b'locked data'
        assert s3.get_bucket_website(Bucket='local-website')['IndexDocument']=={'Suffix':'index.html'}
    finally:
        for process in processes:
            if process.poll() is None:process.terminate();process.wait(timeout=10)
