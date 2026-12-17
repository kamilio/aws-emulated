import json
import os

import requests

from test_ecr import INDEX, MEDIA, auth, client, fails, manifest, sha


def test_referrers_ingestion_filters_pagination_and_restart(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))
    ecr = client(endpoint)
    uri = ecr.create_repository(repositoryName='artifacts')['repository']['repositoryUri']
    subject = manifest(ecr, 'artifacts')
    subject_digest = sha(subject.encode())
    ecr.put_image(repositoryName='artifacts', imageManifest=subject, imageTag='subject')
    descriptor = {'digest': subject_digest, 'mediaType': MEDIA, 'size': len(subject.encode())}
    expected = {}
    for i in range(23):
        document = json.loads(subject)
        document['subject'] = descriptor
        document['artifactType'] = 'application/example.sbom' if i % 2 else 'application/example.signature'
        document['annotations'] = {'example.sequence': str(i), 'example.name': '日本語'}
        text = json.dumps(document, ensure_ascii=False)
        digest = sha(text.encode())
        if i == 0:
            path = endpoint + '/v2/' + uri.split('/', 1)[1] + '/manifests/signature'
            response = requests.put(path, headers={**auth(ecr), 'Content-Type': MEDIA}, data=text.encode())
            assert response.status_code == 201, response.text
        else:
            ecr.put_image(repositoryName='artifacts', imageManifest=text)
        expected[digest] = {'digest': digest, 'mediaType': MEDIA, 'size': len(text.encode()),
                            'artifactType': document['artifactType'], 'annotations': document['annotations'],
                            'artifactStatus': 'ACTIVE'}
    args = {'repositoryName': 'artifacts', 'subjectId': {'imageDigest': subject_digest}}
    first = ecr.list_image_referrers(**args)
    assert len(first['referrers']) == 20
    second = ecr.list_image_referrers(**args, nextToken=first['nextToken'])
    assert 'nextToken' not in second
    assert {r['digest']: r for r in first['referrers'] + second['referrers']} == expected
    filtered = ecr.list_image_referrers(**args, filter={'artifactTypes': ['application/example.sbom']})
    assert len(filtered['referrers']) == 11
    assert ecr.list_image_referrers(**args, filter={'artifactStatus': 'ARCHIVED'})['referrers'] == []
    assert len(ecr.list_image_referrers(**args, filter={'artifactStatus': 'ANY'}, maxResults=50)['referrers']) == 23
    assert len(ecr.list_image_referrers(**args, filter={'artifactTypes': []}, maxResults=50)['referrers']) == 23
    for changed in [dict(args, subjectId={'imageDigest': sha(b'absent')}), dict(args, filter={'artifactStatus': 'ANY'})]:
        fails('InvalidParameterException', ecr.list_image_referrers, **changed, nextToken=first['nextToken'])
    fails('InvalidParameterException', ecr.list_image_referrers, **args, maxResults=51)
    fails('InvalidParameterException', ecr.list_image_referrers, **args, filter={'artifactStatus': 'INVALID'})
    fails('InvalidParameterException', ecr.list_image_referrers, **args, nextToken='bad')
    assert ecr.list_image_referrers(repositoryName='artifacts', subjectId={'imageDigest': sha(b'absent')})['referrers'] == []
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, key='111111111111')]:
        fails('RepositoryNotFoundException', other.list_image_referrers, **args)
    ecr.create_repository(repositoryName='other')
    assert ecr.list_image_referrers(**dict(args, repositoryName='other'))['referrers'] == []
    emulator.stop()
    emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))
    assert ecr.list_image_referrers(**args)['referrers'] == first['referrers']
    removed = first['referrers'][0]['digest']
    assert ecr.batch_delete_image(repositoryName='artifacts', imageIds=[{'imageDigest': removed}])['failures'] == []
    remaining = ecr.list_image_referrers(**args, maxResults=50)['referrers']
    assert len(remaining) == 22
    assert removed not in {r['digest'] for r in remaining}


def test_referrers_config_type_indexes_and_subject_validation(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))
    ecr = client(endpoint)
    ecr.create_repository(repositoryName='artifacts')
    text = manifest(ecr, 'artifacts')
    digest = sha(text.encode())
    ecr.put_image(repositoryName='artifacts', imageManifest=text)
    descriptor = {'digest': digest, 'mediaType': MEDIA, 'size': len(text.encode())}
    artifact = json.loads(text)
    artifact['config']['mediaType'] = 'application/example.config'
    artifact['subject'] = descriptor
    result = ecr.put_image(repositoryName='artifacts', imageManifest=json.dumps(artifact))
    index = {'schemaVersion': 2, 'mediaType': INDEX, 'subject': descriptor,
             'artifactType': 'application/example.index', 'manifests': [descriptor]}
    ecr.put_image(repositoryName='artifacts', imageManifest=json.dumps(index))
    refs = ecr.list_image_referrers(repositoryName='artifacts', subjectId={'imageDigest': digest})['referrers']
    assert {r['artifactType'] for r in refs} == {'application/example.config', 'application/example.index'}
    assert result['image']['imageId']['imageDigest'] in {r['digest'] for r in refs}
    for subject in [{'digest': 'bad', 'size': 1, 'mediaType': MEDIA}, {'digest': digest}, None]:
        artifact['subject'] = subject
        fails('InvalidParameterException', ecr.put_image, repositoryName='artifacts', imageManifest=json.dumps(artifact))
    # OCI subjects need not already exist in this repository.
    artifact['subject'] = dict(descriptor, digest=sha(b'future subject'))
    ecr.put_image(repositoryName='artifacts', imageManifest=json.dumps(artifact))
    assert len(ecr.list_image_referrers(repositoryName='artifacts', subjectId={'imageDigest': sha(b'future subject')})['referrers']) == 1
