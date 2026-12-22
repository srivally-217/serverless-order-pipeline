"""
Lambda: dlq-handler  (triggered by SQS queue task-dlq)
Marks tasks that exhausted their retries as Failed.
Environment variable: TABLE_NAME
"""
import json
import logging
import os
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

table = boto3.resource("dynamodb").Table(os.environ["TABLE_NAME"])


def lambda_handler(event, context):
    for record in event["Records"]:
        task_id = json.loads(record["body"])["taskId"]
        t = datetime.now(timezone.utc).isoformat()
        try:
            table.update_item(
                Key={"TaskId": task_id},
                UpdateExpression="SET #s = :f, FailedAt = :t, UpdatedAt = :t",
                ConditionExpression="attribute_not_exists(#s) OR #s <> :done",
                ExpressionAttributeNames={"#s": "Status"},
                ExpressionAttributeValues={":f": "Failed", ":t": t, ":done": "Completed"},
            )
            logger.error("Task %s reached the DLQ and was marked Failed", task_id)
        except ClientError as e:
            if e.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise
            logger.info("Task %s was already Completed, leaving it alone", task_id)
