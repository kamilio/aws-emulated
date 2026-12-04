import os
import sqlite3
import ssl
import sys

count = 0


def handler(event, context):
    global count
    count += 1
    print(f"official-python-image-{count}", flush=True)
    with sqlite3.connect(":memory:") as connection:
        value = connection.execute("select 42").fetchone()[0]
    with open("/tmp/warm-state", "a") as state:
        state.write("x")
    with open("/tmp/warm-state") as state:
        warm = state.read()
    return {"count": count, "warm": warm, "sql": value,
            "ssl": ssl.OPENSSL_VERSION, "python": sys.executable,
            "greeting": os.environ["GREETING"], "event": event}
