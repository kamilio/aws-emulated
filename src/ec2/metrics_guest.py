# Transport raw kernel counters; Rust owns calculation, aggregation and replay.
import json
import pathlib
import threading
import time


def metrics():
    while True:
        connection = None
        try:
            interfaces = sorted(path.name for path in pathlib.Path('/sys/class/net').iterdir()
                                if (path / 'device').exists())
            data = json.dumps({
                'boot': pathlib.Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
                'uptime': pathlib.Path('/proc/uptime').read_text(),
                'cpu': pathlib.Path('/proc/stat').read_text().splitlines()[0],
                'network': pathlib.Path('/proc/net/dev').read_text(),
                'interfaces': interfaces,
            }).encode()
            connection = http.client.HTTPConnection(backend.hostname, backend.port, timeout=5)
            connection.request('POST', backend.path.removesuffix('/imds') + '/metrics',
                               body=data, headers={'Content-Type': 'application/json'})
            response = connection.getresponse()
            response.read()
        except (OSError, ValueError, http.client.HTTPException):
            # Cumulative counters bridge a missed report. No credentials enter logs.
            pass
        finally:
            if connection is not None:
                connection.close()
        time.sleep(max(0.1, 20 - time.time() % 20))


threading.Thread(target=metrics, daemon=True).start()
