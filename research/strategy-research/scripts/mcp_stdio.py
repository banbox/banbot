"""Read from Banbot MCP over stdio for fill analysis."""

import json
import os
import select
import subprocess
import time


class MCP:
    def __init__(self, workspace, logfile):
        self.workspace = workspace.resolve()
        self.logfile = logfile
        self.request_id = 0
        self.buffer = b""

    def __enter__(self):
        self.child = subprocess.Popen(
            [str(self.workspace / "banbot"), "mcp", "--datadir", str(self.workspace / "data"),
             "--project-dir", str(self.workspace), "--read-only"],
            cwd=self.workspace,
            env={**os.environ, "GOWORK": "off"},
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.logfile,
        )
        try:
            self.request("initialize", {
                "protocolVersion": "2025-06-18", "capabilities": {},
                "clientInfo": {"name": "banbot-strategy-research", "version": "2"},
            })
            self.send("notifications/initialized", {})
            return self
        except BaseException:
            self.__exit__()
            raise

    def __exit__(self, *_):
        try:
            self.child.stdin.close()
            self.child.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.child.kill()
            self.child.wait()
        finally:
            self.child.stdout.close()

    def send(self, method, params, request_id=None):
        message = {"jsonrpc": "2.0", "method": method, "params": params}
        if request_id is not None:
            message["id"] = request_id
        self.child.stdin.write(json.dumps(message).encode() + b"\n")
        self.child.stdin.flush()

    def request(self, method, params, timeout=180):
        self.request_id += 1
        self.send(method, params, self.request_id)
        end = time.monotonic() + timeout
        fd = self.child.stdout.fileno()
        while True:
            if b"\n" not in self.buffer:
                ready, _, _ = select.select([fd], [], [], max(0, end - time.monotonic()))
                if not ready:
                    raise TimeoutError(f"MCP timed out: {method}")
                chunk = os.read(fd, 65536)
                if not chunk:
                    raise RuntimeError(f"MCP closed stdout: {method}; see server stderr")
                self.buffer += chunk
                continue
            line, self.buffer = self.buffer.split(b"\n", 1)
            message = json.loads(line)
            if message.get("id") != self.request_id:
                continue
            if "error" in message:
                raise RuntimeError(str(message["error"]))
            return message["result"]

    def call(self, name, params):
        response = self.request("tools/call", {"name": name, "arguments": params})
        if response.get("isError"):
            detail = response.get("structuredContent") or response.get("content")
            raise RuntimeError(f"{name}: {detail}")
        if "structuredContent" in response:
            return response["structuredContent"]
        return json.loads(response["content"][0]["text"])
