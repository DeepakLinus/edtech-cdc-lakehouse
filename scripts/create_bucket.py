"""Create the lakehouse bucket in MinIO (safe to re-run)."""
import boto3

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadmin",
    region_name="us-east-1",
)
try:
    s3.create_bucket(Bucket="lakehouse")
    print("Bucket created")
except s3.exceptions.BucketAlreadyOwnedByYou:
    print("Bucket already exists")
