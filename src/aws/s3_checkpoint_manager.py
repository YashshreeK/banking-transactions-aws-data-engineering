
import json
import hashlib

from pathlib import PurePosixPath

import boto3

from botocore.exceptions import ClientError


class S3CheckpointManager:

    def __init__(self, config):

        self.bucket = config["bucket"]

        self.bronze_prefix = config["bronze_prefix"]

        self.file_suffix = config["file_suffix"]

        self.checkpoint_key = config["checkpoint_key"]

        self.mode = config["mode"]

        self.s3 = boto3.client(
            "s3",
            region_name=config["region"]
        )


    # ----------------------------------------------
    # 1. Discover Bronze files
    # ----------------------------------------------

    def discover_bronze_files(self):

        paginator = self.s3.get_paginator(
            "list_objects_v2"
        )

        bronze_files = []

        for page in paginator.paginate(
            Bucket=self.bucket,
            Prefix=self.bronze_prefix
        ):

            for obj in page.get("Contents", []):

                key = obj["Key"]

                filename = PurePosixPath(key).name

                if not key.endswith(self.file_suffix):

                    continue

                if self.mode == "test":

                    if not filename.startswith("batch_"):

                        continue

                    if key != self.bronze_prefix + filename:

                        continue

                bronze_files.append(key)

        return sorted(bronze_files)


    # ----------------------------------------------
    # 2. Load checkpoint
    # ----------------------------------------------

    def load_checkpoint(self):

        try:

            response = self.s3.get_object(
                Bucket=self.bucket,
                Key=self.checkpoint_key
            )

            checkpoint = json.loads(
                response["Body"].read().decode("utf-8")
            )

            return set(checkpoint["processed_files"])

        except ClientError as error:

            error_code = error.response["Error"]["Code"]

            if error_code == "NoSuchKey":

                return set()

            raise


    # ----------------------------------------------
    # 3. Identify unprocessed Bronze files
    # ----------------------------------------------

    def get_unprocessed_files(self):

        all_files = self.discover_bronze_files()

        processed_files = self.load_checkpoint()

        return [
            key
            for key in all_files
            if key not in processed_files
        ]


    # ----------------------------------------------
    # 4. Save checkpoint
    # ----------------------------------------------

    def save_checkpoint(self, processed_files):

        checkpoint_data = {

            "processed_files": sorted(processed_files)

        }

        self.s3.put_object(

            Bucket=self.bucket,

            Key=self.checkpoint_key,

            Body=json.dumps(
                checkpoint_data,
                indent=2
            ).encode("utf-8"),

            ContentType="application/json"
        )


    # ----------------------------------------------
    # 5. Convert object key to S3 URI
    # ----------------------------------------------

    def get_s3_uri(self, key):

        return f"s3://{self.bucket}/{key}"


    # ----------------------------------------------
    # 6. Generate deterministic batch ID
    # ----------------------------------------------

    def get_batch_id(self, key):

        filename = PurePosixPath(key).name

        if self.mode == "test":

            return PurePosixPath(filename).stem

        key_hash = hashlib.sha256(
            key.encode("utf-8")
        ).hexdigest()

        return f"batch_{key_hash}"
