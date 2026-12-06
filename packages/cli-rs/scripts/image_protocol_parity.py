#!/usr/bin/env python3
"""Image protocol parity: runs the TS and Rust servers against one mock provider host that speaks each image
protocol, then compares the submission body, status, result body and downloaded bytes exactly."""
import argparse
import base64
import http.server
import json
import os
import pathlib
import socket
import struct
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib

PNG = b"\x89PNG\r\n\x1a\nimage-parity"
REQUESTS = []
LOCK = threading.Lock()


def bedrock_frame(kind, payload):
    headers = bytearray()
    for name, value in [(":message-type", "event"), (":event-type", kind), (":content-type", "application/json")]:
        name, value = name.encode(), value.encode()
        headers.extend(bytes([len(name)]) + name + b"\x07" + struct.pack(">H", len(value)) + value)
    payload = json.dumps(payload).encode()
    prelude = struct.pack(">II", 16 + len(headers) + len(payload), len(headers))
    message = prelude + struct.pack(">I", zlib.crc32(prelude)) + headers + payload
    return message + struct.pack(">I", zlib.crc32(message))


class Provider(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def reply(self, status, value, raw=None, content_type="application/json"):
        body = raw if raw is not None else json.dumps(value).encode()
        self.send_response(status)
        self.send_header("content-type", content_type)
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def record(self, body):
        with LOCK:
            REQUESTS.append({
                "method": self.command,
                "path": self.path,
                "body": body,
                "authorization": self.headers.get("authorization"),
                "goog": self.headers.get("x-goog-api-key"),
                "x-base": self.headers.get("x-base"),
                "x-shared": self.headers.get("x-shared"),
            })

    def do_POST(self):
        length = int(self.headers.get("content-length") or 0)
        raw = self.rfile.read(length) if length else b""
        if self.headers.get("content-type", "").startswith("multipart/form-data"):
            body = raw.decode("latin-1")
        else:
            body = json.loads(raw) if raw else {}
        self.record(body)
        host = self.headers.get("host")
        address = f"http://{host}/asset/result"
        path = self.path
        if path == "/bedrock/model/fixture-model/converse-stream":
            frames = [
                bedrock_frame("messageStart", {"role": "assistant"}),
                bedrock_frame("contentBlockDelta", {"contentBlockIndex": 0, "delta": {"text": "hello"}}),
                bedrock_frame("contentBlockStop", {"contentBlockIndex": 0}),
                bedrock_frame("messageStop", {"stopReason": "end_turn"}),
                bedrock_frame("metadata", {"usage": {"inputTokens": 3, "outputTokens": 1, "totalTokens": 4}}),
            ]
            return self.reply(200, None, b"".join(frames), "application/vnd.amazon.eventstream")
        if path == "/resp/v1/responses":
            return self.reply(200, None, b'data: {"type":"response.output_item.added","output_index":0,"item":{"id":"msg_1","type":"message","role":"assistant","status":"in_progress","content":[]}}\n\ndata: {"type":"response.content_part.added","item_id":"msg_1","output_index":0,"content_index":0,"part":{"type":"output_text","text":""}}\n\ndata: {"type":"response.output_text.delta","item_id":"msg_1","output_index":0,"content_index":0,"delta":"hello"}\n\ndata: {"type":"response.output_item.done","output_index":0,"item":{"id":"msg_1","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"hello"}]}}\n\ndata: {"type":"response.completed","response":{"id":"resp_1","status":"completed","usage":{"input_tokens":3,"output_tokens":1},"output":[{"id":"msg_1","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"hello"}]}]}}\n\n', "text/event-stream")
        if path == "/chat/v1/chat/completions":
            return self.reply(200, None, b'data: {"choices":[{"delta":{"content":"hello"}}]}\n\ndata: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n', "text/event-stream")
        if path in ("/xai/v1/images/generations", "/xai/v1/images/edits"):
            return self.reply(200, {"data": [{"b64_json": base64.b64encode(PNG).decode(), "mime_type": "image/png"}], "usage": {"cost_in_usd_ticks": 12}})
        if path == "/google/v1beta/models/gemini-image:generateContent":
            if isinstance(body, dict) and body.get("contents", [{}])[0].get("parts", [{}])[0].get("text") == "blocked":
                return self.reply(200, {"candidates": [{"index": 0, "finishReason": "IMAGE_SAFETY"}]})
            return self.reply(200, {
                "candidates": [{"index": 0, "content": {"parts": [{"inlineData": {"mimeType": "image/png", "data": base64.b64encode(PNG).decode()}, "thoughtSignature": "sig"}]}, "finishReason": "STOP"}],
                "usageMetadata": {"promptTokenCount": 3, "candidatesTokenCount": 5, "thoughtsTokenCount": 2, "totalTokenCount": 10},
                "modelVersion": "gemini-3", "responseId": "r1",
            })
        if path == "/zai/api/paas/v4/images/generations":
            return self.reply(200, {"data": [{"url": address}], "created": 1, "id": "z1", "request_id": "zr"})
        if path == "/alibaba/services/aigc/multimodal-generation/generation":
            if body.get("input", {}).get("messages", [{}])[0].get("content", [{}])[-1].get("text") == "empty":
                return self.reply(200, {"output": {"choices": []}, "request_id": "ar"})
            return self.reply(200, {"output": {"choices": [{"message": {"content": [{"image": address}]}}]}, "request_id": "ar", "usage": {"image_count": 1}})
        if path == "/minimax/v1/image_generation":
            if body.get("prompt") == "blocked":
                return self.reply(200, {"base_resp": {"status_code": 1026, "status_msg": "content policy"}})
            return self.reply(200, {"id": "m1", "data": {"image_base64": [base64.b64encode(PNG).decode()]}, "metadata": {"success_count": 1, "failed_count": "0"}, "base_resp": {"status_code": 0}})
        if path == "/meta/v1/images/generations":
            return self.reply(200, {"data": [{"b64_json": base64.b64encode(PNG).decode()}], "output_format": "png", "usage": {"input_tokens": 1, "output_tokens": 2}})
        if path == "/cf/client/v4/accounts/acc/ai/run/flux-1-schnell":
            return self.reply(200, {"result": {"image": base64.b64encode(PNG).decode(), "usage": {"neurons": 1}}})
        return self.reply(404, {"error": "no route"})

    def do_GET(self):
        self.record(None)
        if self.path == "/asset/result":
            return self.reply(200, None, PNG, "image/png")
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
    deadline = time.monotonic() + 120
    expected = {(case["provider"], case["model"]) for case in CASES} | {("xai-overlay", "overlay-image")}
    chat_expected = {("chat-overlay", "chat-model"), ("responses-overlay", "responses-model"), ("bedrock-fixture", "fixture-model"), ("bedrock-bearer", "fixture-model"), ("bedrock-env", "fixture-model")}
    query = urllib.parse.urlencode({"types": "image", "location[directory]": str(config_dir)})
    chat_query = urllib.parse.urlencode({"types": "chat", "location[directory]": str(config_dir)})
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"Server exited with status {process.returncode}")
        try:
            if request(base, password, "/api/info")[0] == 200:
                status, models = request(base, password, "/api/model?" + query)
                listed = models.get("data", []) if status == 200 else []
                status, chat = request(base, password, "/api/model?" + chat_query)
                chats = chat.get("data", []) if status == 200 else []
                if expected <= {(model.get("providerID"), model.get("id")) for model in listed} and chat_expected <= {(model.get("providerID"), model.get("id")) for model in chats}:
                    return
        except (OSError, ValueError):
            pass
        time.sleep(0.2)
    raise RuntimeError("Server startup timed out")


def freeze(value):
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, dict):
        return tuple(sorted((key, freeze(item)) for key, item in value.items()))
    if isinstance(value, list):
        return tuple(freeze(item) for item in value)
    return value


CASES = [
    {"label": "xai", "provider": "xai", "model": "grok-image", "package": "@opencode/ai/providers/xai/images", "path": "/xai/v1", "body": {"prompt": "a fox", "n": 2, "aspect": "16:9", "resolution": "2K", "images": [{"mime": "image/png", "data": base64.b64encode(PNG).decode()}]}},
    {"label": "google", "provider": "google", "model": "gemini-image", "package": "@opencode/ai/providers/google/images", "path": "/google/v1beta", "body": {"prompt": "a kite", "aspect": "4:3", "resolution": "2K", "images": [{"mime": "image/png", "data": base64.b64encode(PNG).decode()}]}},
    {"label": "zai", "provider": "zai", "model": "glm-image", "package": "@opencode/ai/providers/zai/images", "path": "/zai/api/paas/v4", "body": {"prompt": "a garden", "aspect": "1:1", "resolution": "1K"}},
    {"label": "alibaba", "provider": "alibaba", "model": "qwen-image", "package": "@opencode/ai/providers/alibaba/images", "path": "/alibaba", "body": {"prompt": "waves", "n": 2, "aspect": "4:3", "resolution": "2K", "images": [{"mime": "image/png", "data": base64.b64encode(PNG).decode()}]}},
    {"label": "minimax", "provider": "minimax", "model": "image-01", "package": "@opencode/ai/providers/minimax/images", "path": "/minimax/v1", "body": {"prompt": "sea", "n": 1, "aspect": "16:9", "resolution": "1K"}},
    {"label": "meta", "provider": "meta", "model": "meta-image", "package": "@opencode/ai/providers/meta/images", "path": "/meta/v1", "body": {"prompt": "a crane", "n": 2, "aspect": "1:1"}},
    {"label": "cloudflare", "provider": "cloudflare-workers-ai", "model": "flux-1-schnell", "package": "@opencode/ai/providers/cloudflare-workers-ai/images", "path": "/cf/client/v4/accounts/acc/ai/v1", "body": {"prompt": "a shell", "aspect": "16:9", "resolution": "2K"}},
]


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
    with tempfile.TemporaryDirectory(prefix="image-parity-", dir=str(args.log_dir) if args.log_dir else None) as temporary:
        root = pathlib.Path(temporary)
        config_dir = root / "config" / "opencode"
        config_dir.mkdir(parents=True)
        fixture = root / "project"
        fixture.mkdir()
        base_url = f"http://127.0.0.1:{provider.server_port}"
        providers = {}
        for case in CASES:
            entry = providers.setdefault(case["provider"], {
                "package": case["package"],
                "settings": {"baseURL": base_url + case["path"], "apiKey": "fixture-key"},
                "models": {},
            })
            entry["models"][case["model"]] = {"type": "image", "name": case["model"], "package": case["package"]}
        providers["minimax"]["models"]["image-01-live"] = {"type": "image", "name": "image-01-live", "package": "@opencode/ai/providers/minimax/images"}
        providers["xai-overlay"] = {
            "package": "@opencode/ai/providers/xai/images",
            "settings": {"baseURL": base_url + "/xai/v1", "apiKey": "fixture-key"},
            "headers": {"x-base": "provider", "x-shared": "provider"},
            "body": {"seed": 7, "nested": {"provider": True}},
            "models": {"overlay-image": {
                "type": "image", "name": "overlay-image", "package": "@opencode/ai/providers/xai/images",
                "headers": {"x-shared": "model"}, "body": {"nested": {"model": True}},
            }},
        }
        providers["responses-overlay"] = {
            "package": "@opencode/ai/providers/openai",
            "settings": {"baseURL": base_url + "/resp/v1", "apiKey": "fixture-key"},
            "headers": {"x-base": "provider", "x-shared": "provider"},
            "body": {"seed": 7, "nested": {"provider": True}},
            "models": {"responses-model": {
                "type": "chat", "name": "responses-model", "package": "@opencode/ai/providers/openai",
                "headers": {"x-shared": "model"}, "body": {"nested": {"model": True}},
            }},
        }
        providers["chat-overlay"] = {
            "package": "@opencode/ai/providers/openai/chat",
            "settings": {"baseURL": base_url + "/chat/v1", "apiKey": "fixture-key"},
            "headers": {"x-base": "provider", "x-shared": "provider"},
            "body": {"seed": 7, "nested": {"provider": True}},
            "models": {"chat-model": {
                "type": "chat", "name": "chat-model", "package": "@opencode/ai/providers/openai/chat",
                "headers": {"x-shared": "model"}, "body": {"nested": {"model": True}},
            }},
        }
        providers["bedrock-fixture"] = {
            "package": "@opencode/ai/providers/amazon-bedrock",
            "settings": {
                "baseURL": base_url + "/bedrock", "region": "us-east-1", "auth": "sigv4",
                "credentials": {"accessKeyId": "fixture-access", "secretAccessKey": "fixture-secret"},
            },
            "models": {"fixture-model": {"type": "chat", "name": "fixture-model"}},
        }
        providers["bedrock-bearer"] = {
            "package": "@opencode/ai/providers/amazon-bedrock",
            "settings": {"baseURL": base_url + "/bedrock", "apiKey": "fixture-bearer", "auth": "bearer"},
            "models": {"fixture-model": {"type": "chat", "name": "fixture-model"}},
        }
        providers["bedrock-env"] = {
            "package": "@opencode/ai/providers/amazon-bedrock",
            "settings": {"baseURL": base_url + "/bedrock"},
            "models": {"fixture-model": {"type": "chat", "name": "fixture-model"}},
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
                    "AWS_BEARER_TOKEN_BEDROCK": "fixture-ambient",
                })
                pathlib.Path(environment["HOME"]).mkdir(parents=True)
                if name == "ts":
                    environment["OPENCODE_CONFIG_DIR"] = str(config_dir)
                    environment["OPENCODE_SERVER_PASSWORD"] = passwords[name]
                    command = [args.bun, "run", str(args.source_root / "packages/cli/src/index.ts"), "serve", "--port", str(ports[name]), "--hostname", "127.0.0.1"]
                else:
                    command = [str(args.rust_bin), "--port", str(ports[name]), "--directory", str(fixture)]
                log_path = (args.log_dir or root) / f"image-{name}.log"
                log = open(log_path, "w")
                logs.append(log)
                process = subprocess.Popen(command, cwd=fixture, env=environment, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
                processes.append(process)
                ready(bases[name], passwords[name], process, config_dir)

            for case in CASES:
                values = {}
                wire = {}
                for name in ["rust", "ts"]:
                    with LOCK:
                        offset = len(REQUESTS)
                    body = {"model": {"providerID": case["provider"], "id": case["model"]}, **case["body"]}
                    status, response = request(bases[name], passwords[name], "/api/experimental/generate/image", body)
                    with LOCK:
                        wire[name] = REQUESTS[offset:].copy()
                    values[name] = {"status": status, "body": response}
                same_status = values["rust"]["status"] == values["ts"]["status"] == 200
                same_body = freeze(values["rust"]["body"]) == freeze(values["ts"]["body"])
                rust_submit = [item for item in wire["rust"] if item["method"] == "POST"]
                ts_submit = [item for item in wire["ts"] if item["method"] == "POST"]
                same_submit = bool(rust_submit) and bool(ts_submit) and freeze(rust_submit[0]) == freeze(ts_submit[0])
                similar_download = [item["path"] for item in wire["rust"] if item["method"] == "GET"] == [item["path"] for item in wire["ts"] if item["method"] == "GET"]
                ok = same_status and same_body and same_submit and similar_download
                print(f"{case['label']:12} rust={values['rust']['status']} ts={values['ts']['status']} body={'same' if same_body else 'DIFF'} submit={'same' if same_submit else 'DIFF'} {'PASS' if ok else 'FAIL'}")
                if not ok:
                    failures += 1
                    print(json.dumps({"wire": wire, "values": values}, sort_keys=True, default=str)[:3000])
            overlay = {}
            for name in ["rust", "ts"]:
                with LOCK:
                    offset = len(REQUESTS)
                status, response = request(bases[name], passwords[name], "/api/experimental/generate/image", {"model": {"providerID": "xai-overlay", "id": "overlay-image"}, "prompt": "a fox"})
                with LOCK:
                    overlay[name] = {"status": status, "body": response, "wire": REQUESTS[offset:].copy()}
            rust_submit = [item for item in overlay["rust"]["wire"] if item["method"] == "POST"]
            ts_submit = [item for item in overlay["ts"]["wire"] if item["method"] == "POST"]
            same = bool(rust_submit) and bool(ts_submit) and freeze(rust_submit[0]) == freeze(ts_submit[0])
            ok = overlay["rust"]["status"] == overlay["ts"]["status"] == 200 and freeze(overlay["rust"]["body"]) == freeze(overlay["ts"]["body"]) and same
            print(f"{'overlays':12} rust={overlay['rust']['status']} ts={overlay['ts']['status']} body={'same' if freeze(overlay['rust']['body']) == freeze(overlay['ts']['body']) else 'DIFF'} submit={'same' if same else 'DIFF'} {'PASS' if ok else 'FAIL'}")
            if not ok:
                failures += 1
                print(json.dumps(overlay, sort_keys=True, default=str)[:3000])
            chat = {}
            for name in ["rust", "ts"]:
                with LOCK:
                    offset = len(REQUESTS)
                status, response = request(bases[name], passwords[name], "/api/experimental/generate/text", {"model": {"providerID": "chat-overlay", "id": "chat-model"}, "prompt": "hello"})
                with LOCK:
                    chat[name] = {"status": status, "body": response, "wire": REQUESTS[offset:].copy()}
            rust_submit = [item for item in chat["rust"]["wire"] if item["method"] == "POST"]
            ts_submit = [item for item in chat["ts"]["wire"] if item["method"] == "POST"]
            same = bool(rust_submit) and bool(ts_submit) and freeze(rust_submit[0]) == freeze(ts_submit[0])
            same_body = freeze(chat["rust"]["body"]) == freeze(chat["ts"]["body"])
            ok = chat["rust"]["status"] == chat["ts"]["status"] == 200 and same and same_body
            print(f"{'chat-overlays':12} rust={chat['rust']['status']} ts={chat['ts']['status']} body={'same' if same_body else 'DIFF'} submit={'same' if same else 'DIFF'} {'PASS' if ok else 'FAIL'}")
            if not ok:
                failures += 1
                print(json.dumps(chat, sort_keys=True, default=str)[:3000])
            responses = {}
            for name in ["rust", "ts"]:
                with LOCK:
                    offset = len(REQUESTS)
                status, response = request(bases[name], passwords[name], "/api/experimental/generate/text", {"model": {"providerID": "responses-overlay", "id": "responses-model"}, "prompt": "hello"})
                with LOCK:
                    responses[name] = {"status": status, "body": response, "wire": REQUESTS[offset:].copy()}
            rust_submit = [item for item in responses["rust"]["wire"] if item["method"] == "POST"]
            ts_submit = [item for item in responses["ts"]["wire"] if item["method"] == "POST"]
            same = bool(rust_submit) and bool(ts_submit) and freeze(rust_submit[0]) == freeze(ts_submit[0])
            same_body = freeze(responses["rust"]["body"]) == freeze(responses["ts"]["body"])
            ok = responses["rust"]["status"] == responses["ts"]["status"] == 200 and same and same_body
            print(f"{'responses':12} rust={responses['rust']['status']} ts={responses['ts']['status']} body={'same' if same_body else 'DIFF'} submit={'same' if same else 'DIFF'} {'PASS' if ok else 'FAIL'}")
            if not ok:
                failures += 1
                print(json.dumps(responses, sort_keys=True, default=str)[:3000])
            bedrock = {}
            for name in ["rust", "ts"]:
                with LOCK:
                    offset = len(REQUESTS)
                status, response = request(bases[name], passwords[name], "/api/experimental/generate/text", {
                    "model": {"providerID": "bedrock-fixture", "id": "fixture-model"}, "prompt": "hello",
                })
                with LOCK:
                    wire = REQUESTS[offset:].copy()
                submitted = len(wire) == 1 and wire[0]["path"] == "/bedrock/model/fixture-model/converse-stream"
                signed = submitted and (wire[0]["authorization"] or "").startswith("AWS4-HMAC-SHA256 Credential=fixture-access/")
                converse = submitted and wire[0]["body"].get("messages") == [{"role": "user", "content": [{"text": "hello"}]}]
                bedrock[name] = {"status": status, "body": response, "signed": signed, "converse": converse}
            ok = all(value == {"status": 200, "body": {"data": {"text": "hello"}}, "signed": True, "converse": True} for value in bedrock.values())
            print(f"{'bedrock':12} rust={bedrock['rust']['status']} ts={bedrock['ts']['status']} signed-converse={'PASS' if ok else 'FAIL'}")
            if not ok:
                failures += 1
                print(json.dumps(bedrock, sort_keys=True, default=str)[:3000])
            for provider_id, token in [("bedrock-bearer", "fixture-bearer"), ("bedrock-env", "fixture-ambient")]:
                bearer = {}
                for name in ["rust", "ts"]:
                    with LOCK:
                        offset = len(REQUESTS)
                    status, response = request(bases[name], passwords[name], "/api/experimental/generate/text", {
                        "model": {"providerID": provider_id, "id": "fixture-model"}, "prompt": "hello",
                    })
                    with LOCK:
                        wire = REQUESTS[offset:].copy()
                    authorized = len(wire) == 1 and wire[0]["authorization"] == f"Bearer {token}"
                    converse = len(wire) == 1 and wire[0]["path"] == "/bedrock/model/fixture-model/converse-stream" and wire[0]["body"].get("messages") == [{"role": "user", "content": [{"text": "hello"}]}]
                    bearer[name] = {"status": status, "body": response, "authorized": authorized, "converse": converse}
                ok = all(value == {"status": 200, "body": {"data": {"text": "hello"}}, "authorized": True, "converse": True} for value in bearer.values())
                print(f"{provider_id:14} rust={bearer['rust']['status']} ts={bearer['ts']['status']} bearer-converse={'PASS' if ok else 'FAIL'}")
                if not ok:
                    failures += 1
                    print(json.dumps(bearer, sort_keys=True, default=str)[:3000])
            error_cases = [
                ("google-n", "google", "gemini-image", {"prompt": "x", "n": 2}),
                ("zai-n", "zai", "glm-image", {"prompt": "x", "n": 1}),
                ("zai-images", "zai", "glm-image", {"prompt": "x", "images": [{"mime": "image/png", "data": base64.b64encode(PNG).decode()}]}),
                ("minimax-images", "minimax", "image-01", {"prompt": "x", "images": [{"mime": "image/png", "data": base64.b64encode(PNG).decode()}, {"mime": "image/png", "data": base64.b64encode(PNG).decode()}]}),
                ("minimax-aspect", "minimax", "image-01-live", {"prompt": "x", "aspect": "21:9", "resolution": "2K"}),
                ("cloudflare-n", "cloudflare-workers-ai", "flux-1-schnell", {"prompt": "x", "n": 2}),
                ("google-filtered", "google", "gemini-image", {"prompt": "blocked"}),
                ("minimax-filtered", "minimax", "image-01", {"prompt": "blocked"}),
                ("alibaba-empty", "alibaba", "qwen-image", {"prompt": "empty"}),
            ]
            keys = ["_tag", "providerID", "modelID", "field", "reason", "status", "retryAfterMs"]
            for label, provider_id, model, extra in error_cases:
                values = {}
                for name in ["rust", "ts"]:
                    body = {"model": {"providerID": provider_id, "id": model}, **extra}
                    values[name] = request(bases[name], passwords[name], "/api/experimental/generate/image", body)
                rust_fields = {key: values["rust"][1].get(key) for key in keys if isinstance(values["rust"][1], dict) and key in values["rust"][1]}
                ts_fields = {key: values["ts"][1].get(key) for key in keys if isinstance(values["ts"][1], dict) and key in values["ts"][1]}
                ok = values["rust"][0] == values["ts"][0] and rust_fields == ts_fields and values["rust"][0] >= 400
                print(f"{label:20} rust={values['rust'][0]} ts={values['ts'][0]} fields={'same' if rust_fields == ts_fields else 'DIFF'} {'PASS' if ok else 'FAIL'}")
                if not ok:
                    failures += 1
                    print(json.dumps(values, sort_keys=True, default=str)[:2000])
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
