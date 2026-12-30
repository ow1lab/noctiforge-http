#!/usr/bin/env python3
"""Exercise the public flake app using deployment TOML created after the build."""

import http.client
import json
import os
from pathlib import Path
import queue
import signal
import socket
import subprocess
import tempfile
import threading
import time
import uuid


def main():
    system = subprocess.check_output(
        ["nix", "eval", "--impure", "--raw", "--expr", "builtins.currentSystem"],
        text=True,
    )
    app_type = subprocess.check_output(
        ["nix", "eval", "--no-update-lock-file", "--raw", f".#apps.{system}.default.type"],
        text=True,
    )
    assert app_type == "app", app_type

    with tempfile.TemporaryDirectory() as directory, socket.socket() as unavailable:
        # Reserve a port without listening, so no unrelated service can answer.
        unavailable.bind(("127.0.0.1", 0))
        config = Path(directory) / "runtime deployment.toml"
        config.write_text(
            'listen = "127.0.0.1:0"\n'
            'health_listen = "127.0.0.1:0"\n'
            f'scheduler_endpoint = "http://127.0.0.1:{unavailable.getsockname()[1]}"\n'
            'request_timeout_ms = 2000\n'
            '[[routes]]\n'
            'method = "POST"\n'
            'path = "/runtime-only"\n'
            f'artifact = "sha256:{"1" * 64}"\n'
        )
        process = subprocess.Popen(
            ["nix", "run", "--no-update-lock-file", ".#", "--", "--config", str(config)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        lines = queue.Queue()

        def read_stderr():
            for line in process.stderr:
                lines.put(line.rstrip("\n"))
            lines.put(None)

        reader = threading.Thread(target=read_stderr, daemon=True)
        reader.start()
        logs = []
        try:
            deadline = time.monotonic() + 30
            while True:
                try:
                    line = lines.get(timeout=max(0, deadline - time.monotonic()))
                except queue.Empty:
                    raise AssertionError(f"App did not become ready: {logs}") from None
                assert line is not None, f"App exited before listening: {logs}"
                logs.append(line)
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    continue  # Nix itself may report build progress on stderr.
                if event.get("event") == "gateway_started":
                    assert event["component"] == "gateway"
                    assert event["log_kind"] == "system"
                    address = event["invocation_listen"]
                    health_address = event["health_listen"]
                    break
            for path, body in [("/healthz", b"ok\n"), ("/readyz", b"ready\n")]:
                connection = http.client.HTTPConnection(health_address, timeout=5)
                try:
                    connection.request("GET", path)
                    response = connection.getresponse()
                    assert response.status == 200
                    assert response.read() == body
                    assert response.getheader("X-Invocation-Id") is None
                finally:
                    connection.close()
            ids = set()
            for method, path, body, status, code in [
                ("GET", "/runtime-only", None, 405, "method_not_allowed"),
                ("POST", "/not-configured", None, 404, "not_found"),
                ("POST", "/runtime-only", b"\x00runtime payload\xff", 503, "service_unavailable"),
            ]:
                # Early routing errors may close a connection with an unread body.
                connection = http.client.HTTPConnection(address, timeout=10)
                try:
                    connection.request(method, path, body=body)
                    response = connection.getresponse()
                    assert response.status == status, (response.status, logs)
                    assert response.getheader("Content-Type") == "application/json"
                    invocation_id = response.getheader("X-Invocation-Id")
                    assert uuid.UUID(invocation_id).version == 4
                    assert invocation_id not in ids
                    ids.add(invocation_id)
                    assert json.loads(response.read()) == {"error": code}
                finally:
                    connection.close()
            assert process.poll() is None, "App stopped unexpectedly"
        finally:
            try:
                os.killpg(process.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait(timeout=5)
            reader.join(timeout=5)
            process.stderr.close()
    print("Flake app uses runtime configuration and serves correlated HTTP responses.")


if __name__ == "__main__":
    main()
