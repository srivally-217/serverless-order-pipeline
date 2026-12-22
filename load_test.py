"""Sends tasks to the API and measures how long they take. Needs only Python 3."""
import json, time, uuid, urllib.request, urllib.error, urllib.parse

API = "https://YOUR-API-ID.execute-api.ap-south-1.amazonaws.com"
TOTAL = 100
CLIENT = "loadtest-" + uuid.uuid4().hex[:12]


def call(url, body=None):
    req = urllib.request.Request(url, data=json.dumps(body).encode() if body else None,
                                 headers={"Content-Type": "application/json"})
    for attempt in range(5):
        try:
            with urllib.request.urlopen(req, timeout=15) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code != 429 or attempt == 4:   # 429 = throttled, wait and retry
                raise
            time.sleep(2)
        except (urllib.error.URLError, ConnectionError, TimeoutError) as e:
            if attempt == 4:
                raise
            print(f"Connection problem, retrying ({attempt + 1}/4): {e}")
            time.sleep(3)


def all_tasks():
    tasks, token = [], None
    while True:
        url = f"{API}/tasks?clientId={CLIENT}&limit=50" + (f"&next={urllib.parse.quote(token)}" if token else "")
        page = call(url)
        tasks += page["tasks"]
        token = page.get("next")
        if not token:
            return tasks
        time.sleep(0.2)


start = time.time()
for i in range(TOTAL):
    call(API + "/tasks", {"clientId": CLIENT, "name": f"Load {i + 1}", "type": "INVOICE",
                          "data": f"ORD{i + 1}, Laptop, 1, 55000"})
    time.sleep(0.15)   # stay under the 10 requests/second limit
sent = time.time() - start
print(f"Submitted {TOTAL} tasks in {sent:.1f} s")

while True:
    tasks = all_tasks()
    total = max(TOTAL, len(tasks))   # a retried send can create an extra task
    done = sum(t["Status"] == "Completed" for t in tasks)
    failed = sum(t["Status"] == "Failed" for t in tasks)
    print(f"Completed {done}, Failed {failed}, Waiting {total - done - failed}")
    if done + failed >= total or time.time() - start > 600:
        break
    time.sleep(5)

took = time.time() - start
print(f"\nRESULT: {done}/{total} completed, {failed} failed, about {took:.0f} s "
      f"({done / took:.1f} tasks per second)")
