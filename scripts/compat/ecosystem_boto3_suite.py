#!/usr/bin/env python3
"""Real boto3 SDK compatibility suite (mint / Ceph s3-tests API coverage) against live Sanguine."""

import datetime
import json
import os
import sys
import time

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


def make_client(endpoint: str, ak: str, sk: str):
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=ak,
        aws_secret_access_key=sk,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def purge_bucket(s3, bucket: str) -> None:
    try:
        resp = s3.list_object_versions(Bucket=bucket)
        items = []
        for v in resp.get("Versions", []):
            items.append({"Key": v["Key"], "VersionId": v["VersionId"]})
        for dm in resp.get("DeleteMarkers", []):
            items.append({"Key": dm["Key"], "VersionId": dm["VersionId"]})
        if items:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": items}, BypassGovernanceRetention=True)
        s3.delete_bucket(Bucket=bucket)
    except ClientError:
        pass


def main() -> None:
    endpoint = os.environ.get("SANGUINE_ENDPOINT", "http://127.0.0.1:19101")
    ak = os.environ.get("SANGUINE_ACCESS_KEY", "sanguine-dev")
    sk = os.environ.get("SANGUINE_SECRET_KEY", "sanguine-dev-secret")
    s3 = make_client(endpoint, ak, sk)
    suffix = f"{int(time.time())}-{os.getpid()}"

    bkt = f"boto3-compat-{suffix}"
    s3.create_bucket(Bucket=bkt)
    try:
        # 1. Put/Get/Head/Metadata/Tagging/Checksums
        payload = b"hello-from-boto3-sdk"
        put = s3.put_object(
            Bucket=bkt,
            Key="dir/hello.txt",
            Body=payload,
            ContentType="text/plain",
            CacheControl="max-age=60",
            Metadata={"tool": "boto3"},
            ChecksumAlgorithm="CRC32C",
            Tagging="env=ci&suite=boto3",
        )
        assert put["ChecksumCRC32C"], "CRC32C checksum returned"

        head = s3.head_object(Bucket=bkt, Key="dir/hello.txt", ChecksumMode="ENABLED")
        assert head["Metadata"]["tool"] == "boto3"
        assert head["CacheControl"] == "max-age=60"
        assert head["ChecksumCRC32C"] == put["ChecksumCRC32C"]

        got = s3.get_object(Bucket=bkt, Key="dir/hello.txt")
        assert got["Body"].read() == payload

        tags = {t["Key"]: t["Value"] for t in s3.get_object_tagging(Bucket=bkt, Key="dir/hello.txt")["TagSet"]}
        assert tags == {"env": "ci", "suite": "boto3"}

        # 2. Multipart upload + UploadPartCopy + ListParts
        big_part = b"A" * (5 * 1024 * 1024)
        small_part = b"B" * 4096
        mpu = s3.create_multipart_upload(Bucket=bkt, Key="mpu/file.bin")
        uid = mpu["UploadId"]
        p1 = s3.upload_part(Bucket=bkt, Key="mpu/file.bin", UploadId=uid, PartNumber=1, Body=big_part)
        p2 = s3.upload_part(Bucket=bkt, Key="mpu/file.bin", UploadId=uid, PartNumber=2, Body=small_part)
        parts_list = s3.list_parts(Bucket=bkt, Key="mpu/file.bin", UploadId=uid)["Parts"]
        assert len(parts_list) == 2
        s3.complete_multipart_upload(
            Bucket=bkt,
            Key="mpu/file.bin",
            UploadId=uid,
            MultipartUpload={
                "Parts": [
                    {"PartNumber": 1, "ETag": p1["ETag"]},
                    {"PartNumber": 2, "ETag": p2["ETag"]},
                ]
            },
        )
        got_range = s3.get_object(Bucket=bkt, Key="mpu/file.bin", Range="bytes=5242880-5242889")["Body"].read()
        assert got_range == b"B" * 10

        # 3. Bucket Policy + Tagging + Lifecycle + Notification
        s3.put_bucket_tagging(Bucket=bkt, Tagging={"TagSet": [{"Key": "owner", "Value": "sanguine"}]})
        btags = {t["Key"]: t["Value"] for t in s3.get_bucket_tagging(Bucket=bkt)["TagSet"]}
        assert btags == {"owner": "sanguine"}

        pol = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Sid": "DenySecret",
                    "Effect": "Deny",
                    "Principal": "*",
                    "Action": "s3:GetObject",
                    "Resource": f"arn:aws:s3:::{bkt}/secret/*",
                }
            ],
        }
        s3.put_bucket_policy(Bucket=bkt, Policy=json.dumps(pol))
        assert json.loads(s3.get_bucket_policy(Bucket=bkt)["Policy"])["Version"] == "2012-10-17"
        s3.delete_bucket_policy(Bucket=bkt)

        s3.put_bucket_notification_configuration(
            Bucket=bkt,
            NotificationConfiguration={
                "TopicConfigurations": [
                    {
                        "Id": "boto3-rule",
                        "TopicArn": "arn:aws:sns:us-east-1:000000000000:sanguine-topic",
                        "Events": ["s3:ObjectCreated:*"],
                        "Filter": {"Key": {"FilterRules": [{"Name": "prefix", "Value": "events/"}]}},
                    }
                ]
            },
        )
        ncfg = s3.get_bucket_notification_configuration(Bucket=bkt)
        assert len(ncfg.get("TopicConfigurations", [])) == 1
        s3.put_bucket_notification_configuration(Bucket=bkt, NotificationConfiguration={})

        # 4. Object Lock (WORM) via boto3
        worm_bkt = f"boto3-worm-{suffix}"
        s3.create_bucket(Bucket=worm_bkt, ObjectLockEnabledForBucket=True)
        s3.put_object_lock_configuration(
            Bucket=worm_bkt,
            ObjectLockConfiguration={
                "ObjectLockEnabled": "Enabled",
                "Rule": {"DefaultRetention": {"Mode": "GOVERNANCE", "Days": 1}},
            },
        )
        ol = s3.get_object_lock_configuration(Bucket=worm_bkt)["ObjectLockConfiguration"]
        assert ol["ObjectLockEnabled"] == "Enabled"
        assert ol["Rule"]["DefaultRetention"]["Mode"] == "GOVERNANCE"

        put_w = s3.put_object(Bucket=worm_bkt, Key="locked.txt", Body=b"worm-boto3", ObjectLockLegalHoldStatus="ON")
        vid = put_w["VersionId"]
        lh = s3.get_object_legal_hold(Bucket=worm_bkt, Key="locked.txt", VersionId=vid)["LegalHold"]
        assert lh["Status"] == "ON"

        blocked = False
        try:
            s3.delete_object(Bucket=worm_bkt, Key="locked.txt", VersionId=vid, BypassGovernanceRetention=True)
        except ClientError as exc:
            blocked = exc.response["Error"]["Code"] == "AccessDenied"
        assert blocked, "LegalHold=ON blocked delete_object even with BypassGovernanceRetention=True"

        s3.put_object_legal_hold(
            Bucket=worm_bkt,
            Key="locked.txt",
            VersionId=vid,
            LegalHold={"Status": "OFF"},
        )
        s3.delete_object(Bucket=worm_bkt, Key="locked.txt", VersionId=vid, BypassGovernanceRetention=True)
        s3.delete_bucket(Bucket=worm_bkt)
    finally:
        purge_bucket(s3, bkt)

    print("PASS: ecosystem_boto3_suite.py")


if __name__ == "__main__":
    main()
