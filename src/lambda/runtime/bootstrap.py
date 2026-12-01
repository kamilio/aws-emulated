"""Native Python adapter for the Lambda Runtime API (standard library only)."""
import http.client
import importlib
import json
import logging
from datetime import datetime, timezone
import os
import signal
import sys
import time
import traceback
from types import SimpleNamespace

# Stop descendants as well when the emulator exits on Linux.
signal.signal(signal.SIGTERM, lambda *_: os.killpg(os.getpgrp(), signal.SIGKILL))
sys.path.insert(0, os.environ["LAMBDA_TASK_ROOT"])
api = os.environ["AWS_LAMBDA_RUNTIME_API"]
prefix = "/2018-06-01/runtime/"

request_id = None


class Formatter(logging.Formatter):
    def format(self, record):
        if os.environ.get("AWS_LAMBDA_LOG_FORMAT") == "JSON":
            value = {"timestamp": datetime.now(timezone.utc).isoformat(),
                     "level": record.levelname, "message": record.getMessage(),
                     "requestId": request_id}
            if record.exc_info:
                value["stackTrace"] = self.formatException(record.exc_info).splitlines()
            return json.dumps(value, ensure_ascii=False)
        return super().format(record)


log_handler = logging.StreamHandler(sys.stdout)
log_handler.setFormatter(Formatter("[%(levelname)s] %(message)s"))
logging.getLogger().addHandler(log_handler)
log_level = os.environ.get("AWS_LAMBDA_LOG_LEVEL", "WARN")
logging.getLogger().setLevel({"TRACE": 5, "FATAL": 50}.get(log_level, log_level))


def request(method, path, body=None):
    connection = http.client.HTTPConnection(api)
    connection.request(method, prefix + path, body, {"Content-Type": "application/json"})
    response = connection.getresponse()
    data, headers, status = response.read(), response.headers, response.status
    connection.close()
    if status >= 300:
        raise RuntimeError("Runtime API returned " + str(status))
    return data, headers


def error(exc, request_id=None):
    result = {"errorMessage": str(exc), "errorType": type(exc).__name__,
              "stackTrace": traceback.format_exception(type(exc), exc, exc.__traceback__)}
    if request_id:
        result["requestId"] = request_id
    logging.error(str(exc), exc_info=(type(exc), exc, exc.__traceback__))
    return json.dumps(result)


class Context:
    def __init__(self, headers):
        self.aws_request_id = headers["Lambda-Runtime-Aws-Request-Id"]
        self.invoked_function_arn = headers["Lambda-Runtime-Invoked-Function-Arn"]
        self.function_name = os.environ["AWS_LAMBDA_FUNCTION_NAME"]
        self.function_version = os.environ["AWS_LAMBDA_FUNCTION_VERSION"]
        self.memory_limit_in_mb = os.environ["AWS_LAMBDA_FUNCTION_MEMORY_SIZE"]
        self.log_group_name = os.environ["AWS_LAMBDA_LOG_GROUP_NAME"]
        self.log_stream_name = os.environ["AWS_LAMBDA_LOG_STREAM_NAME"]
        self.identity = None
        self.client_context = None
        self._deadline = int(headers["Lambda-Runtime-Deadline-Ms"])
        if headers.get("Lambda-Runtime-Client-Context"):
            value = json.loads(headers["Lambda-Runtime-Client-Context"])
            self.client_context = SimpleNamespace(
                client=SimpleNamespace(**value.get("client", {})),
                custom=value.get("custom", {}), env=value.get("env", {}))

    def get_remaining_time_in_millis(self):
        return max(0, self._deadline - int(time.time() * 1000))


try:
    module, function = os.environ["_HANDLER"].rsplit(".", 1)
    handler = getattr(importlib.import_module(module.replace("/", ".")), function)
    if not callable(handler):
        raise TypeError("Handler is not callable")
except Exception as exc:
    request("POST", "init/error", error(exc))
    sys.exit(1)

while True:
    data, headers = request("GET", "invocation/next")
    request_id = headers["Lambda-Runtime-Aws-Request-Id"]
    try:
        result = handler(json.loads(data), Context(headers))
        body, action = json.dumps(result, ensure_ascii=False, allow_nan=False), "response"
    except Exception as exc:
        body, action = error(exc, request_id), "error"
    sys.stdout.flush()
    sys.stderr.flush()
    request("POST", "invocation/" + request_id + "/" + action, body.encode("utf-8"))
