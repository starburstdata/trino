#!/usr/bin/env python3
"""Minimal Trino REST client (stdlib only) used by the a6 repros.

  a6_trino_rest.py run "<sql>"                      -> prints rows (tab separated) or ERROR
  a6_trino_rest.py concurrent "<sql1>" "<sql2>" ... -> submits all at once (barrier), prints per-statement outcome
"""
import json
import os
import sys
import threading
import urllib.request

URL = os.environ.get("TRINO_HTTP", "http://localhost:18080") + "/v1/statement"
HEADERS = {"X-Trino-User": "a6", "Content-Type": "text/plain"}


def execute(sql):
    req = urllib.request.Request(URL, data=sql.encode(), headers=HEADERS, method="POST")
    rows = []
    with urllib.request.urlopen(req) as r:
        doc = json.load(r)
    while True:
        rows.extend(doc.get("data", []))
        if "error" in doc:
            return "ERROR: " + doc["error"].get("message", "?"), rows
        nxt = doc.get("nextUri")
        if not nxt:
            return "OK", rows
        with urllib.request.urlopen(urllib.request.Request(nxt, headers=HEADERS)) as r:
            doc = json.load(r)


def main():
    mode = sys.argv[1]
    if mode == "run":
        status, rows = execute(sys.argv[2])
        if status != "OK":
            print(status)
        for row in rows:
            print("\t".join(str(v) for v in row))
        return
    statements = sys.argv[2:]
    barrier = threading.Barrier(len(statements))
    results = [None] * len(statements)

    def worker(i, sql):
        barrier.wait()
        results[i] = execute(sql)[0]

    threads = [threading.Thread(target=worker, args=(i, s)) for i, s in enumerate(statements)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    for sql, status in zip(statements, results):
        print(f"{status[:160]}\t<- {sql}")


if __name__ == "__main__":
    main()
