import json

import pytest

from test_ecr import MEDIA, client, sha
from test_ecr_lifecycle import image, policy, rule, start, wait
from test_ecr_storage import preview


@pytest.mark.parametrize('action', ['transition', 'expire'])
def test_subject_lifecycle_cascades_to_reference_artifacts(emulator, action):
    _, endpoint, database = start(emulator)
    api = client(endpoint)
    name = 'artifact-lifecycle'
    other = 'artifact-control'
    subjects = {}
    artifacts = {}
    for repository in [name, other]:
        api.create_repository(repositoryName=repository)
        for number, tag in [(1, 'selected-subject'), (2, 'retained-subject')]:
            digest, body = image(api, database, repository, number, [tag], 40)
            subjects[number] = digest
            refs = set()
            # Match the OCI subject descriptors used by test_ecr_referrers.
            for artifact_type, artifact_tag in [('signature', 'signature'), ('sbom', None)]:
                document = json.loads(body)
                document['subject'] = {'digest': digest, 'mediaType': MEDIA,
                                       'size': len(body.encode())}
                document['artifactType'] = 'application/example.' + artifact_type
                text = json.dumps(document)
                api.put_image(repositoryName=repository, imageManifest=text,
                              **({'imageTag': f'{artifact_tag}-{number}'} if artifact_tag else {}))
                refs.add(sha(text.encode()))
            artifacts[number] = refs

    # Neither the fresh tagged signature nor the untagged SBOM matches this rule.
    selected = rule(status='tagged', prefixes=['selected-'], count=30, days=True)
    if action == 'transition':
        selected['action'] = {'type': 'transition', 'targetStorageClass': 'archive'}
    result = preview(api, name, selected)
    assert subjects[1] in {item['imageDigest'] for item in result['previewResults']}
    policy(api, name, selected)
    retained = {subjects[2]} | artifacts[2]
    affected = {subjects[1]} | artifacts[1]
    wait(api, name, retained)

    for restarted in [False, True]:
        if restarted:
            emulator.stop()
            start(emulator)
        assert {item['imageDigest'] for item in api.list_images(repositoryName=name)['imageIds']} == retained
        archived = api.describe_images(repositoryName=name, filter={'imageStatus': 'ARCHIVED'})['imageDetails']
        assert {item['imageDigest'] for item in archived} == (affected if action == 'transition' else set())
        if action == 'transition':
            assert all(item['lastArchivedAt'] for item in archived)
        all_images = api.list_images(repositoryName=name, filter={'imageStatus': 'ANY'})['imageIds']
        assert {item['imageDigest'] for item in all_images} == (
            retained | affected if action == 'transition' else retained)
        args = {'repositoryName': name, 'subjectId': {'imageDigest': subjects[1]}}
        assert api.list_image_referrers(**args)['referrers'] == []
        for status in ['ARCHIVED', 'ANY']:
            refs = api.list_image_referrers(**args, filter={'artifactStatus': status})['referrers']
            assert {item['digest'] for item in refs} == (artifacts[1] if action == 'transition' else set())
            assert all(item['artifactStatus'] == 'ARCHIVED' for item in refs)
        fetched = api.batch_get_image(repositoryName=name,
                                      imageIds=[{'imageDigest': digest} for digest in affected])
        assert fetched['images'] == []
        assert {item['imageId']['imageDigest'] for item in fetched['failures']} == affected
        assert {item['failureCode'] for item in fetched['failures']} == {
            'ImageInaccessible' if action == 'transition' else 'ImageNotFound'}

        # The same subject and artifact digests in another repository stay active.
        wait(api, other, retained | affected)
        for repository, numbers in [(name, [2]), (other, [1, 2])]:
            for number in numbers:
                refs = api.list_image_referrers(repositoryName=repository,
                                                subjectId={'imageDigest': subjects[number]})['referrers']
                assert {item['digest'] for item in refs} == artifacts[number]
                assert all(item['artifactStatus'] == 'ACTIVE' for item in refs)


def test_subject_deletion_preserves_index_children_and_retries_nested_artifacts(emulator):
    import sqlite3
    from test_ecr import INDEX
    from test_scheduler import wait as until

    _, endpoint, database = start(emulator)
    api = client(endpoint)
    name = 'nested-artifacts'
    api.create_repository(repositoryName=name)
    subject, body = image(api, database, name, 1, ['base'], 0)
    descriptor = {'digest': subject, 'mediaType': MEDIA, 'size': len(body.encode())}
    refs = []
    for kind in ['first', 'nested']:
        text = json.dumps(dict(json.loads(body), subject=descriptor, artifactType='application/example.'+kind))
        api.put_image(repositoryName=name, imageManifest=text)
        descriptor = {'digest': sha(text.encode()), 'mediaType': MEDIA, 'size': len(text.encode())}
        refs.append(descriptor)
    index = json.dumps({'schemaVersion': 2, 'mediaType': INDEX, 'manifests': [refs[0]]})
    api.put_image(repositoryName=name, imageManifest=index, imageTag='index')
    assert api.batch_delete_image(repositoryName=name, imageIds=[{'imageDigest': subject}])['failures'] == []

    def deferred():
        with sqlite3.connect(database) as db:
            return db.execute("SELECT 1 FROM ecr_pending_artifacts WHERE due>strftime('%s','now')+1").fetchone()

    until(deferred)
    wait(api, name, [sha(index.encode()), refs[0]['digest'], refs[1]['digest']])
    assert api.batch_delete_image(repositoryName=name, imageIds=[{'imageTag': 'index'}])['failures'] == []
    with sqlite3.connect(database) as db:
        db.execute('UPDATE ecr_pending_artifacts SET due=0')
    wait(api, name, [])
