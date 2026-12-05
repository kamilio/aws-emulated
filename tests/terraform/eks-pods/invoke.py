import json
import os
import time

import boto3

session = boto3.Session()
identity = session.client('sts').get_caller_identity()
assert session.get_credentials().method == 'assume-role-with-web-identity'
message = os.environ['MESSAGE']
queue = session.client('sqs')
queue.send_message(QueueUrl=os.environ['QUEUE'], MessageBody=message)
objects = session.client('s3')
objects.put_object(Bucket=os.environ['BUCKET'], Key=message, Body=message.encode())
assert objects.get_object(Bucket=os.environ['BUCKET'], Key=message)['Body'].read() == message.encode()
logs = session.client('logs')
try:
    logs.create_log_stream(logGroupName=os.environ['LOG_GROUP'], logStreamName=message)
except logs.exceptions.ResourceAlreadyExistsException:
    pass
logs.put_log_events(logGroupName=os.environ['LOG_GROUP'], logStreamName=message,
                    logEvents=[{'timestamp': int(time.time()*1000), 'message': message}])
print(json.dumps({'arn': identity['Arn'], 'message': message}), flush=True)
