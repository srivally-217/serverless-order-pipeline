"""
Lambda: task-worker  (triggered by SQS queue task-queue, batch size 1)
Environment variable: TABLE_NAME
"""
import json
import logging
import os
import re
import time
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

table = boto3.resource("dynamodb").Table(os.environ["TABLE_NAME"])
stock_table = boto3.resource("dynamodb").Table(os.environ["INVENTORY_TABLE"])


def now():
    return datetime.now(timezone.utc).isoformat()


ITEMS = {"LAPTOP", "PHONE", "HEADPHONES"}
PAYMENT_METHODS = {"UPI", "CARD", "COD"}


def fields(data, names):
    parts = [p.strip() for p in data.split(",")]
    if len(parts) != len(names) or not all(parts):
        raise ValueError("Input must be: " + ", ".join(names))
    return parts


def positive(text, label):
    try:
        n = float(text)
    except ValueError:
        raise ValueError(f"{label} must be a number, got '{text}'")
    if not 0 < n < 1e9:
        raise ValueError(f"{label} must be a positive number")
    return n


def do_work(task):
    time.sleep(2)  # pretend the work takes time
    if task.get("simulateFailure"):
        raise ValueError("Simulated failure for testing")
    kind = task.get("taskType")
    data = task.get("data", "")
    if kind == "INVOICE":
        order, item, qty, price = fields(data, ["order ID", "item", "quantity", "price"])
        total = positive(qty, "Quantity") * positive(price, "Price") * 1.18
        return f"Invoice for {order} ({item}): Rs {total:.2f} incl. 18% GST"
    if kind == "PAYMENT":
        order, amount, method = fields(data, ["order ID", "amount", "method"])
        value = positive(amount, "Amount")
        if method.upper() not in PAYMENT_METHODS:
            raise ValueError(f"Unknown payment method '{method}'")
        return f"Payment of Rs {value:.2f} for {order} accepted ({method.upper()}, simulated)"
    if kind == "CONFIRMATION":
        order, email = fields(data, ["order ID", "email"])
        if not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", email):
            raise ValueError(f"Invalid email '{email}'")
        return f"Confirmation for {order} prepared for {email} (not actually sent)"
    raise ValueError(f"Unknown task type: {kind}")


def change_stock(task):
    """Change the stock and complete the task in ONE transaction, so it can never be applied twice."""
    if task.get("simulateFailure"):
        raise ValueError("Simulated failure for testing")
    item, qty = fields(task.get("data", ""), ["item", "quantity"])
    item = item.upper()
    n = positive(qty, "Quantity")
    if n != int(n):
        raise ValueError("Quantity must be a whole number")
    if item not in ITEMS:
        raise ValueError(f"Unknown item '{item}'")
    n = int(n)
    restock = task["taskType"] == "RESTOCK"
    stock_update = {
        "TableName": stock_table.name, "Key": {"Item": item},
        "UpdateExpression": "ADD Stock :d",
        "ExpressionAttributeValues": {":d": n if restock else -n},
    }
    if not restock:   # never sell more than we have
        stock_update["ConditionExpression"] = "Stock >= :n"
        stock_update["ExpressionAttributeValues"][":n"] = n
    done = f"{item}: {n} {'added' if restock else 'reserved'}"
    try:
        table.meta.client.transact_write_items(TransactItems=[
            {"Update": stock_update},
            {"Update": {
                "TableName": table.name, "Key": {"TaskId": task["taskId"]},
                "UpdateExpression": "SET #s = :c, #r = :res, CompletedAt = :t, UpdatedAt = :t",
                "ConditionExpression": "#s <> :c",
                "ExpressionAttributeNames": {"#s": "Status", "#r": "Result"},
                "ExpressionAttributeValues": {":c": "Completed", ":res": done, ":t": now()},
            }},
        ])
    except ClientError as e:
        reasons = e.response.get("CancellationReasons", [])
        if reasons and reasons[0].get("Code") == "ConditionalCheckFailed":
            raise ValueError(f"Not enough stock for {item}. Restock it, then click Retry")
        raise

    # Only for display: add the remaining stock to the result
    try:
        left = stock_table.get_item(Key={"Item": item}, ConsistentRead=True)["Item"]["Stock"]
        table.update_item(Key={"TaskId": task["taskId"]}, UpdateExpression="SET #r = :res",
                          ExpressionAttributeNames={"#r": "Result"},
                          ExpressionAttributeValues={":res": f"{done}, {left} left"})
    except Exception:
        logger.exception("Stock changed, but could not show the remaining count")


def lambda_handler(event, context):
    for record in event["Records"]:
        task = json.loads(record["body"])
        task_id = task["taskId"]
        receive_count = int(record["attributes"]["ApproximateReceiveCount"])
        logger.info("Task %s received (receive #%s)", task_id, receive_count)

        # Idempotency: only move to Processing if the task is not already Completed
        try:
            table.update_item(
                Key={"TaskId": task_id},
                UpdateExpression="SET #s = :p, Attempts = :a, UpdatedAt = :t",
                ConditionExpression="attribute_not_exists(#s) OR #s <> :done",
                ExpressionAttributeNames={"#s": "Status"},
                ExpressionAttributeValues={":p": "Processing", ":a": receive_count,
                                           ":t": now(), ":done": "Completed"},
            )
        except ClientError as e:
            if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
                logger.info("Task %s already completed, skipping duplicate", task_id)
                continue   # message is deleted, nothing more to do
            raise

        try:
            if task.get("taskType") in ("INVENTORY", "RESTOCK"):
                time.sleep(2)
                change_stock(task)
                logger.info("Task %s completed", task_id)
                continue
            result = do_work(task)
            table.update_item(
                Key={"TaskId": task_id},
                UpdateExpression="SET #s = :c, #r = :res, CompletedAt = :t, UpdatedAt = :t",
                ExpressionAttributeNames={"#s": "Status", "#r": "Result"},
                ExpressionAttributeValues={":c": "Completed", ":res": result, ":t": now()},
            )
            logger.info("Task %s completed", task_id)
        except Exception as e:
            logger.error("Task %s failed: %s", task_id, e)
            table.update_item(
                Key={"TaskId": task_id},
                UpdateExpression="SET ErrorMessage = :e, UpdatedAt = :t",
                ExpressionAttributeValues={":e": str(e), ":t": now()},
            )
            raise   # re-raise: the message is NOT deleted, SQS retries it, then moves it to the DLQ
