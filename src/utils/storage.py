import os
import boto3
from botocore.exceptions import BotoCoreError, ClientError


def upload_file_to_s3(file_path, bucket, key, endpoint_url=None, aws_access_key_id=None, aws_secret_access_key=None):
    session_kwargs = {}
    if aws_access_key_id and aws_secret_access_key:
        session_kwargs['aws_access_key_id'] = aws_access_key_id
        session_kwargs['aws_secret_access_key'] = aws_secret_access_key

    s3 = boto3.resource('s3', endpoint_url=endpoint_url, **session_kwargs)
    try:
        s3.Bucket(bucket).upload_file(file_path, key)
        return True
    except (BotoCoreError, ClientError) as e:
        print(f'Failed to upload {file_path} to s3://{bucket}/{key}: {e}')
        return False
