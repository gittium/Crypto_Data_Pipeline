"""
Create the local S3 bucket in MinIO if it doesn't exist yet.

Runs once at startup, from the airflow-init container. Does nothing when using
real AWS (AWS_S3_ENDPOINT_URL empty): there, scripts/setup_aws.py sets things up.
"""

import os
import sys
import time

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, EndpointConnectionError

endpoint = os.getenv("AWS_S3_ENDPOINT_URL")
bucket = os.getenv("AWS_S3_BUCKET_NAME")

if not endpoint or not bucket:
    print("Local S3 not configured (AWS_S3_ENDPOINT_URL or AWS_S3_BUCKET_NAME is empty); skipping")
    sys.exit(0)

# Credentials come from AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY, which boto3 reads itself
s3 = boto3.client(
    "s3",
    endpoint_url=endpoint,
    region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
    config=Config(s3={"addressing_style": "path"}),
)

# MinIO may still be starting up, so retry for up to a minute
for attempt in range(1, 31):
    try:
        s3.head_bucket(Bucket=bucket)
        print(f"Bucket '{bucket}' already exists")
        sys.exit(0)
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchBucket"):
            s3.create_bucket(Bucket=bucket)
            print(f"Created bucket '{bucket}'")
            sys.exit(0)
        raise
    except EndpointConnectionError:
        print(f"Waiting for S3 endpoint {endpoint} (attempt {attempt}/30)")
        time.sleep(2)

print(f"Could not reach S3 endpoint {endpoint}")
sys.exit(1)
