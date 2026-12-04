#!/usr/bin/env python3
"""Video parity oracle: runs the TS and Rust servers against one mock provider host that speaks every video protocol,
then compares each submission's provider request exactly, the poll sequence, the completed job and the stored blob."""
import argparse
import base64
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

VIDEO = b"\x00\x00\x00\x18ftypmp42fake-video"
REQUESTS = []
POLLS = {}
LOCK = threading.Lock()


class Provider(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def reply(self, status, value, content_type="application/json", raw=None):
        body = raw if raw is not None else json.dumps(value).encode()
        self.send_response(status)
        self.send_header("content-type", content_type)
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def record(self, body):
        request = {
            "method": self.command,
            "path": self.path,
            "body": body,
            "authorization": self.headers.get("authorization"),
            "goog": self.headers.get("x-goog-api-key"),
            "x-base": self.headers.get("x-base"),
            "x-shared": self.headers.get("x-shared"),
        }
        with LOCK:
            REQUESTS.append(request)
        return request

    def poll(self, token):
        with LOCK:
            count = POLLS.get(token, 0)
            POLLS[token] = count + 1
            return count

    def do_POST(self):
        length = int(self.headers.get("content-length") or 0)
        raw = self.rfile.read(length) if length else b""
        body = json.loads(raw) if raw else {}
        self.record(body)
        path = self.path
        if path in ("/videos/generations", "/xai/v1/videos/generations"):
            return self.reply(200, {"request_id": "xai_1"})
        if path == "/videos":
            return self.reply(200, {"id": "or_1", "status": "pending"})
        if path == "/v2/video_generation":
            return self.reply(200, {"task_id": "mm_1"})
        if path == "/v1/video_generation":
            return self.reply(200, {"task_id": "hl_1", "base_resp": {"status_code": 0}})
        if path == "/interactions":
            return self.reply(200, {"id": "go_1", "status": "in_progress"})
        if path == "/contents/generations/tasks":
            return self.reply(200, {"id": "sd_1"})
        return self.reply(404, {"error": "no route"})

    def do_GET(self):
        self.record(None)
        path = self.path
        if path in ("/videos/xai_1", "/xai/v1/videos/xai_1"):
            first = self.poll("xai_1") == 0
            if first:
                return self.reply(200, {"status": "pending"})
            return self.reply(200, {"status": "done", "video": {"url": f"http://127.0.0.1:{self.server.server_port}/asset/xai.mp4"}})
        if path == "/videos/or_1":
            first = self.poll("or_1") == 0
            if first:
                return self.reply(200, {"status": "in_progress"})
            return self.reply(200, {"status": "completed", "unsigned_urls": [f"http://127.0.0.1:{self.server.server_port}/asset/or.mp4"]})
        if path == "/v2/query/video_generation/mm_1":
            first = self.poll("mm_1") == 0
            if first:
                return self.reply(200, {"task": {"status": "running"}})
            return self.reply(200, {"task": {"status": "succeeded", "content": {"url": f"http://127.0.0.1:{self.server.server_port}/asset/mm.mp4"}}})
        if path.startswith("/v1/query/video_generation"):
            first = self.poll("hl_1") == 0
            if first:
                return self.reply(200, {"status": "Processing", "base_resp": {"status_code": 0}})
            return self.reply(200, {"status": "Success", "file_id": "file_1", "base_resp": {"status_code": 0}})
        if path.startswith("/v1/files/retrieve"):
            return self.reply(200, {"file": {"download_url": f"http://127.0.0.1:{self.server.server_port}/asset/hl.mp4"}, "base_resp": {"status_code": 0}})
        if path == "/interactions/go_1":
            first = self.poll("go_1") == 0
            if first:
                return self.reply(200, {"id": "go_1", "status": "in_progress"})
            return self.reply(200, {
                "id": "go_1",
                "status": "completed",
                "steps": [{"type": "model_output", "content": [{"type": "video", "data": base64.b64encode(VIDEO).decode(), "mime_type": "video/mp4"}]}],
            })
        if path == "/contents/generations/tasks/sd_1":
            first = self.poll("sd_1") == 0
            if first:
                return self.reply(200, {"status": "queued"})
            return self.reply(200, {"status": "succeeded", "content": {"video_url": f"http://127.0.0.1:{self.server.server_port}/asset/sd.mp4"}})
        if path.startswith("/asset/"):
            return self.reply(200, None, "video/mp4", VIDEO)
        return self.reply(404, {"error": "no route"})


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
        response = urllib.request.urlopen(urllib.request.Request(base + path, data=data, headers=headers), timeout=60)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        raw = response.read()
        if response.headers.get("content-type", "").startswith("application/json"):
            try:
                return response.status, json.loads(raw or b"null")
            except (json.JSONDecodeError, UnicodeDecodeError):
                return response.status, raw
        return response.status, raw


def ready(base, password, process, config_dir):
    deadline = time.monotonic() + 90
    expected = {(provider_id, model) for _label, provider_id, model, _package, _input in CASES} | {("xai-overlay", "overlay-video")}
    query = urllib.parse.urlencode({"types": "video", "location[directory]": str(config_dir)})
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"Server exited with status {process.returncode}")
        try:
            if request(base, password, "/api/info")[0] == 200:
                status, models = request(base, password, "/api/model?" + query)
                listed = models.get("data", []) if status == 200 else []
                if expected <= {(model.get("providerID"), model.get("id")) for model in listed}:
                    return
        except (OSError, ValueError):
            pass
        time.sleep(0.2)
    raise RuntimeError("Server startup timed out")


CASES = [
    ("xai", "xai", "grok-video", "@opencode/ai/providers/xai/videos", {"prompt": "a fox", "duration": 2}),
    ("openrouter", "openrouter", "google/veo-3", "@opencode/ai/providers/openrouter/videos", {"prompt": "a garden", "duration": 8, "aspect": "16:9", "resolution": "2k"}),
    ("minimax-h3", "minimax", "minimax-h3", "@opencode/ai/providers/minimax/videos", {"prompt": "sea", "resolution": "720p"}),
    ("minimax-hailuo", "minimax", "minimax-hailuo-02", "@opencode/ai/providers/minimax/videos", {"prompt": "a crane", "start": {"data": base64.b64encode(b"first").decode(), "mime": "image/png"}}),
    ("google", "google", "omni", "@opencode/ai/providers/google/videos", {"prompt": "a kite", "duration": 8, "resolution": "720p"}),
    ("seedance", "byteplus", "seedance-1", "@opencode/ai/providers/byteplus/videos", {"prompt": "waves", "aspect": "auto", "sound": False}),
]


def freeze(value):
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, dict):
        return tuple(sorted((key, freeze(item)) for key, item in value.items()))
    if isinstance(value, list):
        return tuple(freeze(item) for item in value)
    return value


def collapse(values):
    result = []
    for value in values:
        if not result or result[-1] != value:
            result.append(value)
    return result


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
    with tempfile.TemporaryDirectory(prefix="video-parity-", dir=str(args.log_dir) if args.log_dir else None) as temporary:
        root = pathlib.Path(temporary)
        config_dir = root / "config" / "opencode"
        config_dir.mkdir(parents=True)
        fixture = root / "project"
        fixture.mkdir()
        base_url = f"http://127.0.0.1:{provider.server_port}"
        providers = {}
        for _label, provider_id, _model, package, _input in CASES:
            entry = providers.setdefault(provider_id, {
                "package": package,
                "settings": {"baseURL": base_url, "apiKey": "fixture-key"},
                "models": {},
            })
            entry["models"][_model] = {"type": "video", "name": _model, "package": package}
        providers["xai-overlay"] = {
            "package": "@opencode/ai/providers/xai/videos",
            "settings": {"baseURL": base_url + "/xai/v1", "apiKey": "fixture-key"},
            "headers": {"x-base": "provider", "x-shared": "provider"},
            "body": {"seed": 7, "nested": {"provider": True}},
            "models": {"overlay-video": {
                "type": "video", "name": "overlay-video", "package": "@opencode/ai/providers/xai/videos",
                "headers": {"x-shared": "model"}, "body": {"nested": {"model": True}},
            }},
        }
        (config_dir / "opencode.json").write_text(json.dumps({"providers": providers}))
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
                    environment["OPENCODE_CONFIG_DIR"] = str(config_dir)
                    environment["OPENCODE_SERVER_PASSWORD"] = passwords[name]
                    command = [args.bun, "run", str(args.source_root / "packages/cli/src/index.ts"), "serve", "--port", str(ports[name]), "--hostname", "127.0.0.1"]
                else:
                    command = [str(args.rust_bin), "--port", str(ports[name]), "--directory", str(fixture)]
                log_path = (args.log_dir or root) / f"video-{name}.log"
                log = open(log_path, "w")
                logs.append(log)
                process = subprocess.Popen(command, cwd=fixture, env=environment, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
                processes.append(process)
                ready(bases[name], passwords[name], process, config_dir)

            overlay = {}
            for name in ["rust", "ts"]:
                with LOCK:
                    POLLS.clear()
                    offset = len(REQUESTS)
                overlay[name] = request(bases[name], passwords[name], "/api/experimental/generate/video", {"model": {"providerID": "xai-overlay", "id": "overlay-video"}, "prompt": "a fox"})
                with LOCK:
                    overlay[name] = {"status": overlay[name][0], "body": overlay[name][1], "wire": REQUESTS[offset:].copy()}
            for name in ["rust", "ts"]:
                job = overlay[name]["body"].get("data", {}).get("id") if overlay[name]["status"] == 200 else None
                deadline = time.monotonic() + 25
                while job and time.monotonic() < deadline:
                    status, body = request(bases[name], passwords[name], f"/api/experimental/generate/video/{job}")
                    if status != 200 or body.get("data", {}).get("status") != "running":
                        break
                    time.sleep(0.5)
            rust_submit = [item for item in overlay["rust"]["wire"] if item["method"] == "POST"]
            ts_submit = [item for item in overlay["ts"]["wire"] if item["method"] == "POST"]
            same = bool(rust_submit) and bool(ts_submit) and freeze(rust_submit[0]) == freeze(ts_submit[0])
            ok = overlay["rust"]["status"] == overlay["ts"]["status"] == 200 and same
            print(f"{'overlays':16} rust={overlay['rust']['status']} ts={overlay['ts']['status']} submit={'same' if same else 'DIFF'} {'PASS' if ok else 'FAIL'}")
            if not ok:
                failures += 1
                print(json.dumps(overlay, sort_keys=True, default=str)[:3000])
            for label, provider_id, model, _package, extra in CASES:
                values = {}
                wire = {}
                for name in ["rust", "ts"]:
                    with LOCK:
                        POLLS.clear()
                        offset = len(REQUESTS)
                    body = {"model": {"providerID": provider_id, "id": model}, **extra}
                    status, started = request(bases[name], passwords[name], "/api/experimental/generate/video", body)
                    job = started.get("data", {}).get("id") if status == 200 else None
                    first = request(bases[name], passwords[name], f"/api/experimental/generate/video/{job}") if job else (status, started)
                    done = first
                    deadline = time.monotonic() + 45
                    while (
                        job
                        and done[0] == 200
                        and isinstance(done[1], dict)
                        and done[1].get("data", {}).get("status") == "running"
                        and time.monotonic() < deadline
                    ):
                        time.sleep(0.5)
                        done = request(bases[name], passwords[name], f"/api/experimental/generate/video/{job}")
                    blob = None
                    if done[0] == 200 and isinstance(done[1], dict) and done[1].get("data", {}).get("blobs"):
                        blob_id = done[1]["data"]["blobs"][0]["id"]
                        blob = request(bases[name], passwords[name], f"/api/experimental/blob/{blob_id}/content")
                    with LOCK:
                        wire[name] = REQUESTS[offset:].copy()
                    values[name] = {"status": status, "started": started, "first": first, "done": done, "blob": blob}
                ok = values["rust"]["status"] == values["ts"]["status"] == 200
                ok = ok and values["rust"]["started"]["data"]["status"] == values["ts"]["started"]["data"]["status"] == "running"
                ok = ok and values["rust"]["first"][1]["data"]["status"] == values["ts"]["first"][1]["data"]["status"] == "running"
                ok = ok and values["rust"]["done"][1]["data"]["status"] == values["ts"]["done"][1]["data"]["status"] == "completed"
                ok = ok and values["rust"]["blob"][1] == values["ts"]["blob"][1] == VIDEO
                rust_submit = [item for item in wire["rust"] if item["method"] == "POST"]
                ts_submit = [item for item in wire["ts"] if item["method"] == "POST"]
                same = bool(rust_submit) and bool(ts_submit) and freeze(rust_submit[0]) == freeze(ts_submit[0])
                ok = ok and same
                rust_polls = collapse([freeze(item) for item in wire["rust"] if item["method"] != "POST"])
                ts_polls = collapse([freeze(item) for item in wire["ts"] if item["method"] != "POST"])
                polls = rust_polls == ts_polls
                ok = ok and polls
                print(f"{label:16} rust={values['rust']['status']} ts={values['ts']['status']} submit={'same' if same else 'DIFF'} polls={'same' if polls else 'DIFF'} {'PASS' if ok else 'FAIL'}")
                if not ok:
                    failures += 1
                    print(json.dumps({"wire": wire, "values": values}, sort_keys=True, default=str))
                    print("rust polls", rust_polls)
                    print("ts polls", ts_polls)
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
