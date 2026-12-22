"""
Lambda: task-api  (behind API Gateway HTTP API)
Routes:
  POST /tasks                 create a task          (body includes clientId)
  GET  /tasks?clientId=...    list MY tasks, newest first, paged (limit, next)
  GET  /tasks/{id}?clientId=  one of MY tasks
  POST /tasks/{id}/retry      re-queue one of MY Failed tasks (body includes clientId)
Environment variables: TABLE_NAME, QUEUE_URL
DynamoDB: table "Tasks" (key TaskId) with index "ClientIdIndex" (ClientId + CreatedAt), TTL on ExpiresAt
"""
import base64
import hmac
import json
import logging
import os
import re
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

table = boto3.resource("dynamodb").Table(os.environ["TABLE_NAME"])
sqs = boto3.client("sqs")
QUEUE_URL = os.environ["QUEUE_URL"]

INDEX_NAME = "ClientIdIndex"
TTL_DAYS = 7
VALID_TYPES = {"INVOICE", "PAYMENT", "INVENTORY", "RESTOCK", "CONFIRMATION"}
CLIENT_ID_RE = re.compile(r"^[A-Za-z0-9-]{8,64}$")
MAX_NAME, MAX_DATA = 100, 1000
DEFAULT_LIMIT, MAX_LIMIT = 20, 50


def now():
    return datetime.now(timezone.utc).isoformat()


def expiry():
    return int(time.time()) + TTL_DAYS * 86400


def _clean(o):
    if isinstance(o, Decimal):
        return int(o) if o == int(o) else float(o)
    raise TypeError


def resp(code, body):
    # CORS headers are added by API Gateway (configured in the console)
    return {"statusCode": code,
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps(body, default=_clean)}


def valid_client(cid):
    return isinstance(cid, str) and CLIENT_ID_RE.match(cid) is not None


def parse_body(event):
    try:
        return json.loads(event.get("body") or "{}")
    except json.JSONDecodeError:
        return None


def create_task(event):
    body = parse_body(event)
    if body is None:
        return resp(400, {"error": "Body must be valid JSON"})

    cid = body.get("clientId")
    name = (body.get("name") or "").strip()
    task_type = body.get("type") or "INVOICE"
    data = (body.get("data") or "").strip()
    if not valid_client(cid):
        return resp(400, {"error": "A valid clientId is required"})
    if not name:
        return resp(400, {"error": "Task name is required"})
    if not data:
        return resp(400, {"error": "Task input is required"})
    if len(name) > MAX_NAME:
        return resp(400, {"error": f"Task name must be at most {MAX_NAME} characters"})
    if len(data) > MAX_DATA:
        return resp(400, {"error": f"Task input must be at most {MAX_DATA} characters"})
    if task_type not in VALID_TYPES:
        return resp(400, {"error": f"Task type must be one of {sorted(VALID_TYPES)}"})

    if task_type == "RESTOCK":
        secret = os.environ.get("ADMIN_KEY", "")
        given = str(body.get("adminKey") or "")
        if not secret or not hmac.compare_digest(given.encode(), secret.encode()):
            return resp(403, {"error": "Wrong admin password. Only the admin can restock"})

    task_id = uuid.uuid4().hex[:8]
    # 1) write the record first, 2) then send the message
    table.put_item(Item={
        "TaskId": task_id, "ClientId": cid, "TaskName": name, "TaskType": task_type,
        "Data": data, "Status": "Submitted", "Attempts": 0,
        "CreatedAt": now(), "UpdatedAt": now(), "ExpiresAt": expiry(),
    })
    try:
        sqs.send_message(QueueUrl=QUEUE_URL, MessageBody=json.dumps({
            "taskId": task_id, "taskType": task_type, "data": data,
            "simulateFailure": bool(body.get("simulateFailure")),
        }))
    except Exception as e:
        logger.exception("Could not send task %s to SQS", task_id)
        table.update_item(
            Key={"TaskId": task_id},
            UpdateExpression="SET #s = :f, ErrorMessage = :e, UpdatedAt = :t",
            ExpressionAttributeNames={"#s": "Status"},
            ExpressionAttributeValues={":f": "Failed", ":e": "Could not enqueue: " + str(e), ":t": now()})
        return resp(500, {"error": "Could not queue the task"})

    logger.info("Task %s submitted (%s, %s)", task_id, name, task_type)
    return resp(202, {"taskId": task_id, "status": "Submitted"})


def list_tasks(event):
    """Query (not Scan) the ClientIdIndex: cost stays flat however big the table grows."""
    params = event.get("queryStringParameters") or {}
    cid = params.get("clientId")
    if not valid_client(cid):
        return resp(400, {"error": "A valid clientId is required"})
    try:
        limit = max(1, min(int(params.get("limit", DEFAULT_LIMIT)), MAX_LIMIT))
    except ValueError:
        return resp(400, {"error": "limit must be a number"})

    kwargs = {"IndexName": INDEX_NAME,
              "KeyConditionExpression": Key("ClientId").eq(cid),
              "ScanIndexForward": False,          # newest first
              "Limit": limit}
    token = params.get("next")
    if token:
        try:
            start = json.loads(base64.urlsafe_b64decode(token.encode()).decode())
            if set(start) != {"TaskId", "ClientId", "CreatedAt"} or start["ClientId"] != cid:
                raise ValueError
        except Exception:
            return resp(400, {"error": "Invalid next token"})
        kwargs["ExclusiveStartKey"] = start

    result = table.query(**kwargs)
    lek = result.get("LastEvaluatedKey")
    nxt = base64.urlsafe_b64encode(json.dumps(lek, default=_clean).encode()).decode() if lek else None
    return resp(200, {"tasks": result["Items"], "next": nxt})


def own_task(task_id, cid):
    """Return the task only if it belongs to this client."""
    if not valid_client(cid):
        return None
    item = table.get_item(Key={"TaskId": task_id}).get("Item")
    return item if item and item.get("ClientId") == cid else None


def get_task(event, task_id):
    cid = (event.get("queryStringParameters") or {}).get("clientId")
    if not valid_client(cid):
        return resp(400, {"error": "A valid clientId is required"})
    item = own_task(task_id, cid)
    return resp(200, item) if item else resp(404, {"error": "Not found"})


def retry_task(event, task_id):
    """Re-queue a Failed task that belongs to this client."""
    body = parse_body(event) or {}
    cid = body.get("clientId")
    if not valid_client(cid):
        return resp(400, {"error": "A valid clientId is required"})
    item = own_task(task_id, cid)
    if not item:
        return resp(404, {"error": "Not found"})
    if item.get("Status") != "Failed":
        return resp(409, {"error": "Only Failed tasks can be retried"})

    # Conditional update: if two clicks arrive at once, only one wins
    try:
        table.update_item(
            Key={"TaskId": task_id},
            UpdateExpression=("SET #s = :sub, Attempts = :zero, UpdatedAt = :t, ExpiresAt = :x, "
                              "RetryCount = if_not_exists(RetryCount, :zero) + :one "
                              "REMOVE ErrorMessage, FailedAt"),
            ConditionExpression="#s = :failed",
            ExpressionAttributeNames={"#s": "Status"},
            ExpressionAttributeValues={":sub": "Submitted", ":failed": "Failed", ":zero": 0,
                                       ":one": 1, ":t": now(), ":x": expiry()},
        )
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return resp(409, {"error": "Task is no longer Failed"})
        raise

    try:
        # simulateFailure is not re-sent: the retry behaves like a fixed transient error.
        # A task with genuinely bad input (e.g. SUM "10 20 abc") will fail again.
        sqs.send_message(QueueUrl=QUEUE_URL, MessageBody=json.dumps({
            "taskId": task_id, "taskType": item["TaskType"],
            "data": item["Data"], "simulateFailure": False,
        }))
    except Exception as e:
        logger.exception("Could not re-queue task %s", task_id)
        table.update_item(
            Key={"TaskId": task_id},
            UpdateExpression="SET #s = :f, ErrorMessage = :e, UpdatedAt = :t",
            ExpressionAttributeNames={"#s": "Status"},
            ExpressionAttributeValues={":f": "Failed", ":e": "Could not re-queue: " + str(e), ":t": now()})
        return resp(500, {"error": "Could not re-queue the task"})

    logger.info("Task %s re-queued for retry", task_id)
    return resp(202, {"taskId": task_id, "status": "Submitted"})


def lambda_handler(event, context):
    route = event.get("routeKey")
    try:
        if route == "POST /tasks":
            return create_task(event)
        if route == "GET /tasks":
            return list_tasks(event)
        if route == "GET /tasks/{id}":
            return get_task(event, event["pathParameters"]["id"])
        if route == "POST /tasks/{id}/retry":
            return retry_task(event, event["pathParameters"]["id"])
        return resp(404, {"error": "Route not found"})
    except Exception:
        logger.exception("Unhandled error")
        return resp(500, {"error": "Internal server error"})
