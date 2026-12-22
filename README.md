# Serverless Order Processing Pipeline on AWS

Order jobs (invoice, payment check, inventory, confirmation) run in the background, so the user gets an immediate reply and failed jobs are not lost.

```mermaid
flowchart LR
  U[Web page on EC2 / nginx] --> G[API Gateway] --> A[Lambda: task-api]
  A --> D[(DynamoDB: Tasks)]
  A --> Q[SQS: task-queue] --> W[Lambda: task-worker]
  W --> D
  W --> I[(DynamoDB: Inventory)]
  Q -- after 3 receives --> X[SQS: task-dlq] --> H[Lambda: dlq-handler] --> D
```

## Features
- Status tracking: Submitted, Processing, Completed, Failed
- Retries, dead-letter queue and a Retry button for failed tasks
- Stock updates with DynamoDB transactions: no overselling or double deduction
- Each browser sees its own tasks (indexed query, pagination, 7-day TTL)
- Admin password for restocking
- IAM permissions limited to the required actions

## Load test
100 invoice tasks: 100 completed, 0 failed, about 109 s. Tasks were submitted one at a time, so this is not a capacity figure.

## Files
- `src/` Lambda functions
- `web/index.html` web page (set `API_URL`)
- `template.yaml` AWS SAM template for the backend and an email alarm (checked with cfn-lint, not yet deployed)
- `load_test.py` load test (set `API`)

## Limitations
- Payment and email are simulated
- No real login; the website uses HTTP, not HTTPS

## Screenshots
To be added.
