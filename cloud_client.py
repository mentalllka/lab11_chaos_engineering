"""Клиент для операций с S3 и SQS через boto3."""

import json
from io import StringIO
import boto3
import pandas as pd
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

AWS_ERRORS = (BotoCoreError, ClientError)


class CloudDataClient:
    def __init__(self, use_localstack=True):
        self.use_localstack = use_localstack
        self.setup_clients()

    def setup_clients(self):
        if self.use_localstack:
            options = dict(
                endpoint_url="http://localhost:4566",
                aws_access_key_id="test",
                aws_secret_access_key="test",
                region_name="us-east-1",
                config=Config(
                    connect_timeout=3,
                    read_timeout=10,
                    retries={"max_attempts": 1},
                    s3={"addressing_style": "path"},
                ),
            )
        else:
            options = dict(
                region_name="us-east-1",
                aws_access_key_id="testing",
                aws_secret_access_key="testing",
            )
        self.s3_client = boto3.client("s3", **options)
        self.sqs_client = boto3.client("sqs", **options)

    def create_bucket(self, bucket_name):
        try:
            region = self.s3_client.meta.region_name
            options = (
                {}
                if region == "us-east-1"
                else {"CreateBucketConfiguration": {"LocationConstraint": region}}
            )
            self.s3_client.create_bucket(Bucket=bucket_name, **options)
            print(f"Bucket {bucket_name} создан")
            return True
        except AWS_ERRORS as error:
            print(f"Ошибка создания bucket: {error}")
            return False

    def upload_csv_to_s3(self, dataframe, bucket_name, file_key):
        try:
            self.s3_client.put_object(
                Bucket=bucket_name,
                Key=file_key,
                Body=dataframe.to_csv(index=False).encode("utf-8"),
            )
            print(f"Файл {file_key} загружен в S3")
            return True
        except AWS_ERRORS as error:
            print(f"Ошибка загрузки в S3: {error}")
            return False

    def download_csv_from_s3(self, bucket_name, file_key):
        try:
            response = self.s3_client.get_object(Bucket=bucket_name, Key=file_key)
            data = pd.read_csv(StringIO(response["Body"].read().decode("utf-8")))
            print(f"Файл {file_key} скачан из S3")
            return data
        except AWS_ERRORS + (ValueError,) as error:
            print(f"Ошибка скачивания из S3: {error}")
            return None

    def list_bucket_files(self, bucket_name, strict=False):
        try:
            paginator = self.s3_client.get_paginator("list_objects_v2")
            files = [
                obj["Key"]
                for page in paginator.paginate(Bucket=bucket_name)
                for obj in page.get("Contents", [])
            ]
            print(f"Файлы в {bucket_name}: {files}")
            return files
        except AWS_ERRORS as error:
            print(f"Ошибка получения списка файлов: {error}")
            if strict:
                raise
            return []

    def create_queue(self, queue_name):
        try:
            url = self.sqs_client.create_queue(QueueName=queue_name)["QueueUrl"]
            print(f"Очередь {queue_name} создана: {url}")
            return url
        except AWS_ERRORS as error:
            print(f"Ошибка создания очереди: {error}")
            return None

    def send_message(self, queue_url, message_body):
        try:
            response = self.sqs_client.send_message(
                QueueUrl=queue_url, MessageBody=json.dumps(message_body)
            )
            print(f"Сообщение отправлено: {message_body}")
            return response["MessageId"]
        except AWS_ERRORS as error:
            print(f"Ошибка отправки сообщения: {error}")
            return None

    def receive_messages(
        self, queue_url, max_messages=10, wait_seconds=2, strict=False
    ):
        try:
            response = self.sqs_client.receive_message(
                QueueUrl=queue_url,
                MaxNumberOfMessages=max_messages,
                WaitTimeSeconds=wait_seconds,
            )
            messages = [
                {
                    "body": json.loads(msg["Body"]),
                    "receipt_handle": msg["ReceiptHandle"],
                }
                for msg in response.get("Messages", [])
            ]
            if messages:
                print(f"Получено сообщений: {len(messages)}")
            return messages
        except AWS_ERRORS + (ValueError,) as error:
            print(f"Ошибка получения сообщений: {error}")
            if strict:
                raise
            return []

    def delete_message(self, queue_url, receipt_handle):
        try:
            self.sqs_client.delete_message(
                QueueUrl=queue_url, ReceiptHandle=receipt_handle
            )
            print("Сообщение удалено из очереди")
            return True
        except AWS_ERRORS as error:
            print(f"Ошибка удаления сообщения: {error}")
            return False


if __name__ == "__main__":
    from uuid import uuid4

    client = CloudDataClient()
    assert client.create_bucket("test-bucket")
    data = pd.DataFrame(
        {"id": [1, 2, 3], "name": ["Alice", "Bob", "Charlie"], "value": [100, 200, 300]}
    )
    assert client.upload_csv_to_s3(data, "test-bucket", "test-data.csv")
    assert "test-data.csv" in client.list_bucket_files("test-bucket")
    pd.testing.assert_frame_equal(
        data, client.download_csv_from_s3("test-bucket", "test-data.csv")
    )
    queue = client.create_queue("test-queue-" + uuid4().hex[:8])
    assert queue and client.send_message(queue, {"type": "test", "data": "hello"})
    messages = client.receive_messages(queue, wait_seconds=5)
    assert messages and messages[0]["body"] == {"type": "test", "data": "hello"}
    for message in messages:
        assert client.delete_message(queue, message["receipt_handle"])
    client.sqs_client.delete_queue(QueueUrl=queue)
    print("S3 и SQS: демонстрация выполнена успешно.")
