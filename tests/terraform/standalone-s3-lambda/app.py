import hashlib
import json
import os
from urllib.parse import quote, unquote_plus
from urllib.request import ProxyHandler, build_opener


def handler(event, context):
    objects = []
    for record in event['Records']:
        bucket = record['s3']['bucket']['name']
        key = unquote_plus(record['s3']['object']['key'])
        url = os.environ['AWS_ENDPOINT_URL_S3'] + '/' + bucket + '/' + quote(key, safe='/')
        with build_opener(ProxyHandler({})).open(url, timeout=5) as response:
            objects.append(hashlib.sha256(response.read()).hexdigest())
    print('NOTIFY ' + json.dumps({
        'event': event, 'version': context.function_version,
        'environment': os.environ['APP_ENVIRONMENT'], 'digests': objects,
    }), flush=True)
    return objects
