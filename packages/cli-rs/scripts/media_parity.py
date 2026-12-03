#!/usr/bin/env python3
import argparse
import base64
import email.parser
import email.policy
import http.server
import json
import os
import pathlib
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

PNG = b"\x89PNG\r\n\x1a\nimage"
REQUESTS = []
LOCK = threading.Lock()


class Provider(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def reply(self, status, value, headers=None):
        body = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        raw = self.rfile.read(int(self.headers["content-length"]))
        content_type = self.headers["content-type"]
        if content_type.startswith("multipart/form-data"):
            message = email.parser.BytesParser(policy=email.policy.default).parsebytes(
                f"Content-Type: {content_type}\r\nMIME-Version: 1.0\r\n\r\n".encode() + raw
            )
            body = {}
            images = []
            for part in message.iter_parts():
                name = part.get_param("name", header="content-disposition")
                payload = part.get_payload(decode=True)
                if name == "image[]":
                    images.append({"data": base64.b64encode(payload).decode(), "mime": part.get_content_type()})
                else:
                    body[name] = payload.decode()
            body["images"] = images
        else:
            body = json.loads(raw)
        request = {
            "path": self.path,
            "body": body,
            "authorized": self.headers.get("authorization") == "Bearer fixture-key",
        }
        with LOCK:
            REQUESTS.append(request)
        if not request["authorized"]:
            return self.reply(401, {"error": {"message": "Fixture credential missing"}})
        prompt = body.get("prompt")
        if prompt == "rate-limit":
            return self.reply(429, {"error": {"message": "Fixture rate limit"}}, {"retry-after": "2"})
        if prompt == "empty-result":
            return self.reply(200, {"data": []})
        data = {"b64_json": base64.b64encode(PNG).decode()}
        if prompt == "url-result":
            data = {"url": f"http://127.0.0.1:{self.server.server_port}/asset"}
        count = int(body.get("n", 1))
        self.reply(200, {
            "data": [data] * count,
            "output_format": "png",
            "size": "2048x2048",
            "quality": "high",
            "background": "opaque",
            "usage": {"input_tokens": 8, "output_tokens": 12, "total_tokens": 20},
        })

    def do_GET(self):
        with LOCK:
            REQUESTS.append({"path": self.path, "download_authorized": "authorization" in self.headers})
        self.send_response(200)
        self.send_header("content-type", "image/png")
        self.send_header("content-length", str(len(PNG)))
        self.end_headers()
        self.wfile.write(PNG)


def free_port():
    with socket.socket() as stream:
        stream.bind(("127.0.0.1", 0))
        return stream.getsockname()[1]


def request(base, password, path, body=None):
    headers = {"content-type": "application/json"}
    if password:
        headers["authorization"] = "Basic " + base64.b64encode(f"opencode:{password}".encode()).decode()
    data = None if body is None else json.dumps(body).encode()
    try:
        response = urllib.request.urlopen(urllib.request.Request(base + path, data=data, headers=headers), timeout=30)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        return response.status, json.loads(response.read())


def ready(base, password, process, directory):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"Server exited with status {process.returncode}")
        try:
            if request(base, password, "/api/info")[0] == 200:
                query = urllib.parse.urlencode({"types": "image", "location[directory]": str(directory)})
                status, models = request(base, password, "/api/model?" + query)
                if status == 200 and any(model.get("providerID") == "fixture" and model.get("id") == "gpt-image-2" for model in models.get("data", [])):
                    return
        except (OSError, ValueError):
            pass
        time.sleep(0.1)
    raise RuntimeError("Server startup timed out")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-root", required=True, type=pathlib.Path)
    parser.add_argument("--rust-bin", required=True, type=pathlib.Path)
    parser.add_argument("--bun", default="bun")
    parser.add_argument("--log-dir", type=pathlib.Path)
    args = parser.parse_args()
    provider = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Provider)
    threading.Thread(target=provider.serve_forever, daemon=True).start()
    processes = []
    logs = []
    failures = 0
    with tempfile.TemporaryDirectory(prefix="media-parity-", dir=str(args.log_dir) if args.log_dir else None) as temporary:
        root = pathlib.Path(temporary)
        config = root / "config" / "opencode"
        config.mkdir(parents=True)
        fixture = root / "project"
        fixture.mkdir()
        (config / "opencode.json").write_text(json.dumps({
            "model": "fixture/chat",
            "providers": {"fixture": {
                "package": "@opencode/ai/providers/openai/images",
                "settings": {"baseURL": f"http://127.0.0.1:{provider.server_port}/v1", "apiKey": "fixture-key"},
                "models": {
                    "gpt-image-2": {"type": "image", "capabilities": {"input": ["text", "image"], "output": ["image"]}},
                    "chat": {"type": "chat"},
                },
            }},
        }))
        ports = {name: free_port() for name in ["rust", "ts"]}
        bases = {name: f"http://127.0.0.1:{port}" for name, port in ports.items()}
        passwords = {"rust": None, "ts": "fixture-server-password"}
        try:
            for name in ["rust", "ts"]:
                environment = os.environ.copy()
                for key in ["OPENCODE_CONFIG", "OPENCODE_CONFIG_DIR", "OPENCODE_CONFIG_CONTENT", "OPENCODE_TEST_HOME", "OPENCODE_PASSWORD", "OPENCODE_SERVER_PASSWORD"]:
                    environment.pop(key, None)
                environment.update({
                    "HOME": str(root / name / "home"),
                    "XDG_CONFIG_HOME": str(root / "config"),
                    "XDG_STATE_HOME": str(root / name / "state"),
                    "XDG_DATA_HOME": str(root / name / "data"),
                    "XDG_CACHE_HOME": str(root / name / "cache"),
                })
                pathlib.Path(environment["HOME"]).mkdir(parents=True)
                if name == "ts":
                    environment["OPENCODE_CONFIG_DIR"] = str(config)
                    environment["OPENCODE_SERVER_PASSWORD"] = passwords[name]
                    command = [args.bun, "run", str(args.source_root / "packages/cli/src/index.ts"), "serve", "--port", str(ports[name]), "--hostname", "127.0.0.1"]
                else:
                    command = [str(args.rust_bin), "--port", str(ports[name]), "--directory", str(fixture)]
                log_path = (args.log_dir or root) / f"media-{name}.log"
                log = open(log_path, "w")
                logs.append(log)
                process = subprocess.Popen(command, cwd=fixture, env=environment, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
                processes.append(process)
                ready(bases[name], passwords[name], process, config)
            reference = {"providerID": "fixture", "id": "gpt-image-2"}
            cases = [
                ("generate", {"model": reference, "prompt": "garden", "n": 2, "aspect": "1:1", "resolution": "2K"}, 200),
                ("integer-valued-count", {"model": reference, "prompt": "garden", "n": 1.0}, 200),
                ("edit", {"model": reference, "prompt": "edit", "images": [{"data": base64.b64encode(PNG).decode(), "mime": "image/png"}]}, 200),
                ("download", {"model": reference, "prompt": "url-result"}, 200),
                ("default-variant", {"model": {**reference, "variant": "default"}, "prompt": "garden"}, 200),
                ("unknown-model", {"model": {**reference, "id": "missing"}, "prompt": "x"}, 404),
                ("wrong-model", {"model": {**reference, "id": "chat"}, "prompt": "x"}, 422),
                ("unknown-variant", {"model": {**reference, "variant": "missing"}, "prompt": "x"}, 400),
                ("zero-count", {"model": reference, "prompt": "x", "n": 0}, 400),
                ("invalid-aspect", {"model": reference, "prompt": "x", "aspect": "not-a-ratio"}, 400),
                ("rate-limit", {"model": reference, "prompt": "rate-limit"}, 502),
                ("empty-provider-result", {"model": reference, "prompt": "empty-result"}, 502),
            ]
            for label, body, expected in cases:
                values = {}
                wire = {}
                for name in ["rust", "ts"]:
                    with LOCK:
                        offset = len(REQUESTS)
                    values[name] = request(bases[name], passwords[name], "/api/experimental/generate/image", body)
                    with LOCK:
                        wire[name] = REQUESTS[offset:].copy()
                valid = values["rust"][0] == values["ts"][0] == expected
                if expected == 200:
                    valid = valid and values["rust"][1] == values["ts"][1] and wire["rust"] == wire["ts"]
                    valid = valid and all(not item.get("download_authorized", False) for items in wire.values() for item in items)
                else:
                    keys = ["_tag", "providerID", "modelID", "capability", "reason", "status", "retryAfterMs"]
                    valid = valid and {key: values["rust"][1][key] for key in keys if key in values["rust"][1]} == {key: values["ts"][1][key] for key in keys if key in values["ts"][1]}
                print(f"{label:28} rust={values['rust'][0]} ts={values['ts'][0]} {'PASS' if valid else 'FAIL'}")
                if not valid:
                    failures += 1
                    print(json.dumps({"responses": values, "provider_requests": wire}, sort_keys=True))
            print(f"{len(cases) - failures}/{len(cases)} controlled image cases passed; success bodies and provider requests compared exactly")
        finally:
            for process in processes:
                if process.poll() is None:
                    os.killpg(process.pid, 15)
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        os.killpg(process.pid, 9)
                        process.wait()
            for log in logs:
                log.close()
            provider.shutdown()
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
