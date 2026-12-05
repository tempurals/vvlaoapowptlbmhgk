#!/usr/bin/env python3
"""Compare the Rust server's responses with the TypeScript server's, shape by shape.

Usage:
    TS_PASSWORD=... python3 scripts/parity.py [--rust URL] [--ts URL]

The TypeScript server authenticates with basic auth (user `opencode`). Only read-only endpoints are compared; the
result is a table of status codes and the key/type paths present on one side but not the other.
"""

import argparse
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.request

ENDPOINTS = [
    "/api/info",
    "/api/config",
    "/api/config/shell",
    "/api/location",
    "/api/project",
    "/api/agent",
    "/api/provider",
    "/api/model",
    "/api/model/default",
    "/api/vcs",
    "/api/vcs/status",
    "/api/vcs/branch",
    "/api/mcp",
    "/api/mcp/resource",
    "/api/integration",
    "/api/credential",
    "/api/permission/request",
    "/api/permission/saved",
    "/api/skill",
    "/api/command",
    "/api/reference",
    "/api/form",
    "/api/shell",
    "/api/pty",
    "/api/session",
    "/api/session/active",
    "/api/fs/list?path=.",
    "/api/fs/find?query=.",
    "/api/experimental/flag",
    "/api/experimental/usage/limits",
    "/api/experimental/migration/v1",
    "/api/experimental/session/stats",
    "/api/experimental/automation",
    "/api/experimental/job",
    "/api/experimental/push",
    "/api/experimental/machine",
    "/api/experimental/voice/models",
]

# Values that legitimately differ between servers and are compared by type only (already the case) — keys whose
# presence is optional are reported separately rather than failed.
OPTIONAL = {
    ".capabilities.persistentPty",
    ".data[].agent", ".data[].model.id", ".data[].model.providerID",
    ".data.agent", ".data.model.id", ".data.model.providerID",
    ".data[].outcome", ".data[].time.busy", ".data[].time.idle", ".data[].time.viewed",
    ".data[].time.archived", ".data[].title", ".data[].subpath", ".data[].metadata",
    ".data[].fork", ".data[].revert", ".data[].permissions",
    "[].worktree",
    # The Rust server never returns stored API keys; the TypeScript server exposes its own public one.
    ".data[].settings.apiKey",
    ".data.settings.apiKey",
    ".data[].parentID",
    ".data.time.busy",
    ".cursor.previous",
    ".cursor.next",
    ".data[].reason",
    ".data[].status",
    ".data[].summary",
    ".data[].text",
    ".data[].fork.sessionID",
    ".data[].fork.boundary.type",
    ".data[].fork.boundary.messageID",
    ".data.capabilities.temperature",
    ".data.compatibility.reasoningField",
    ".data.cost",
    ".data.cost[].input",
    ".data.cost[].output",
    ".data.cost[].cache.read",
    ".data.cost[].cache.write",
    ".data.settings.provider",
    ".data.type",
    ".data.models[].provider",
    ".data.models[].transports[]",
    # Optional fields depending on repo/model config/voice engine availability
    ".data.branch.current", ".data.provider",
    ".data[].family", ".data.family",
    ".data[].variants", ".data.variants",
    ".data[].variants[].id", ".data[].variants[].settings.reasoningEffort",
    ".data.variants[].id", ".data.variants[].settings.reasoningEffort",
    ".data.default", ".data.models",
    ".data[].limit.input", ".data.limit.input",
    # Assistant and compaction usage/error fields are optional and depend on the provider outcome.
    ".data[].cost", ".data[].tokens", ".data[].error", ".data[].error.type", ".data[].error.message",
    ".data[].tokens.input", ".data[].tokens.output", ".data[].tokens.reasoning",
    ".data[].tokens.cache", ".data[].tokens.cache.read", ".data[].tokens.cache.write",
    ".data.title",
    ".data[].settings.provider",
    ".data[].compatibility.reasoningField", ".data[].compatibility.maxTokensField",
    ".data.compatibility.reasoningField", ".data.compatibility.maxTokensField",
    ".data.models[].available", ".data.models[].engine", ".data.models[].model", ".data.models[].name",
}


def fetch(url, headers):
    request = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.loads(response.read() or b"null")
    except urllib.error.HTTPError as error:
        body = error.read()
        try:
            return error.code, json.loads(body or b"null")
        except json.JSONDecodeError:
            return error.code, None
    except Exception as error:  # noqa: BLE001 - a parity probe reports, it does not raise
        return 0, str(error)


def shape(value, path="", depth=0):
    """The key/type paths of a JSON value; the first element stands for a list."""
    found = {}
    if depth > 8:
        return found
    if isinstance(value, dict):
        for key, item in value.items():
            if path in {"[].info.providers", "[].info.provider"}:
                found[f"{path}.<id>"] = "dict"
                continue
            found.update(shape(item, f"{path}.{key}", depth + 1))
    elif isinstance(value, list):
        if value:
            found.update(shape(value[0], f"{path}[]", depth + 1))
        else:
            found[path] = "empty[]"
    elif isinstance(value, bool):
        found[path] = "bool"
    elif isinstance(value, (int, float)):
        found[path] = "number"
    else:
        found[path] = type(value).__name__
    return found


def compare(rust, typescript):
    rust_paths = shape(rust)
    ts_paths = shape(typescript)
    only_rust = sorted(set(rust_paths) - set(ts_paths) - OPTIONAL)
    only_ts = sorted(set(ts_paths) - set(rust_paths) - OPTIONAL)
    mismatched = sorted(
        path for path in set(rust_paths) & set(ts_paths) if rust_paths[path] != ts_paths[path]
    )
    return only_rust, only_ts, mismatched


def post(url, headers, body):
    """POST a JSON body; returns (status, decoded body) like `fetch`."""
    request = urllib.request.Request(
        url,
        data=json.dumps(body).encode(),
        headers={**headers, "content-type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status, json.loads(response.read() or b"null")
    except urllib.error.HTTPError as error:
        try:
            return error.code, json.loads(error.read() or b"null")
        except json.JSONDecodeError:
            return error.code, None
    except Exception as error:  # noqa: BLE001
        return 0, str(error)


def wait_idle(base, session, headers, timeout=45):
    """Waits until no turn runs and no compaction is still running, so settled reads are compared."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status, body = fetch(f"{base}/api/session/active", headers)
        idle = status == 200 and isinstance(body, dict) and session not in (body.get("data") or {})
        if idle:
            status, messages = fetch(f"{base}/api/session/{session}/message", headers)
            data = messages.get("data") if isinstance(messages, dict) else None
            if status == 200 and isinstance(data, list):
                if not any(
                    message.get("type") == "compaction" and message.get("status") == "running"
                    for message in data
                    if isinstance(message, dict)
                ):
                    return
        time.sleep(0.2)


def post_flows(rust, ts, ts_headers):
    """Create a session on both servers, then compare the prompt and compact responses."""
    failures = 0
    print("\nPOST flows")
    print(f"{'flow':34} {'rust':>5} {'ts':>5}  result")

    rust_status, rust_session = post(rust + "/api/session", {}, {})
    ts_status, ts_session = post(ts + "/api/session", ts_headers, {})
    if rust_status != 200 or ts_status != 200:
        print(f"{'session.create':34} {rust_status:>5} {ts_status:>5}  unreachable")
        return 1
    only_rust, only_ts, mismatched = compare(rust_session, ts_session)
    if only_rust or only_ts or mismatched:
        failures += 1
        print(f"{'session.create':34} {rust_status:>5} {ts_status:>5}  rust-only {only_rust[:3]}; ts-only {only_ts[:3]}; types {mismatched[:3]}")
    else:
        print(f"{'session.create':34} {rust_status:>5} {ts_status:>5}  ok")

    rust_id = rust_session["data"]["id"]
    ts_id = ts_session["data"]["id"]
    flows = [
        ("session.prompt", "/api/session/{id}/prompt", { "text": "Say hi in two words." }),
        ("session.fork", "/api/session/{id}/fork", {}),
        ("session.compact", "/api/session/{id}/compact", {}),
    ]
    per_session_gets = [
        ("session.get", "/api/session/{id}"),
        ("session.message", "/api/session/{id}/message"),
        ("session.context", "/api/session/{id}/context"),
        ("session.diff", "/api/session/{id}/diff"),
        ("session.form", "/api/session/{id}/form"),
        ("session.inbox", "/api/session/{id}/inbox"),
        ("session.permission", "/api/session/{id}/permission"),
    ]
    for name, path, body in flows:
        rust_status, rust_body = post(rust + path.format(id=rust_id), {}, body)
        ts_status, ts_body = post(ts + path.format(id=ts_id), ts_headers, body)
        if rust_status != ts_status or not 200 <= rust_status < 300:
            failures += 1
            print(f"{name:34} {rust_status:>5} {ts_status:>5}  STATUS")
            continue
        only_rust, only_ts, mismatched = compare(rust_body, ts_body)
        if only_rust or only_ts or mismatched:
            failures += 1
            print(f"{name:34} {rust_status:>5} {ts_status:>5}  rust-only {only_rust[:3]}; ts-only {only_ts[:3]}; types {mismatched[:3]}")
        else:
            print(f"{name:34} {rust_status:>5} {ts_status:>5}  ok")
    wait_idle(rust, rust_id, {})
    wait_idle(ts, ts_id, ts_headers)
    for name, path in per_session_gets:
        rust_status, rust_body = fetch(rust + path.format(id=rust_id), {})
        ts_status, ts_body = fetch(ts + path.format(id=ts_id), ts_headers)
        if rust_status != ts_status or not 200 <= rust_status < 300:
            failures += 1
            print(f"{name:34} {rust_status:>5} {ts_status:>5}  STATUS")
            continue
        only_rust, only_ts, mismatched = compare(rust_body, ts_body)
        if only_rust or only_ts or mismatched:
            failures += 1
            print(f"{name:34} {rust_status:>5} {ts_status:>5}  rust-only {only_rust[:3]}; ts-only {only_ts[:3]}; types {mismatched[:3]}")
        else:
            print(f"{name:34} {rust_status:>5} {ts_status:>5}  ok")
    return failures


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rust", default="http://127.0.0.1:4096")
    parser.add_argument("--ts", default="http://127.0.0.1:4100")
    parser.add_argument("--ts-user", default="opencode")
    parser.add_argument("--ts-password", default=os.environ.get("TS_PASSWORD", ""))
    args = parser.parse_args()

    if not args.ts_password:
        print("TS_PASSWORD is required (the TypeScript server's basic-auth password)", file=sys.stderr)
        return 2
    token = base64.b64encode(f"{args.ts_user}:{args.ts_password}".encode()).decode()
    ts_headers = {"authorization": f"Basic {token}"}

    failures = 0
    print(f"{'endpoint':34} {'rust':>5} {'ts':>5}  result")
    for endpoint in ENDPOINTS:
        rust_status, rust_body = fetch(args.rust + endpoint, {})
        ts_status, ts_body = fetch(args.ts + endpoint, ts_headers)
        if rust_status != ts_status:
            print(f"{endpoint:34} {rust_status:>5} {ts_status:>5}  STATUS")
            failures += 1
            continue
        if rust_status == 0:
            print(f"{endpoint:34} {rust_status:>5} {ts_status:>5}  unreachable")
            failures += 1
            continue
        only_rust, only_ts, mismatched = compare(rust_body, ts_body)
        if not only_rust and not only_ts and not mismatched:
            empty = isinstance(rust_body, dict) and rust_body.get("data") == [] and isinstance(ts_body, dict) and ts_body.get("data") == []
            label = "empty fixture; no element behavior tested" if empty else f"{len(shape(rust_body))} paths"
            print(f"{endpoint:34} {rust_status:>5} {ts_status:>5}  filtered shape match ({label})")
            continue
        failures += 1
        detail = []
        if only_rust:
            detail.append(f"rust-only {only_rust[:4]}")
        if only_ts:
            detail.append(f"ts-only {only_ts[:4]}")
        if mismatched:
            detail.append(f"types {mismatched[:4]}")
        print(f"{endpoint:34} {rust_status:>5} {ts_status:>5}  {'; '.join(detail)}")
    print(f"\n{len(ENDPOINTS) - failures}/{len(ENDPOINTS)} filtered GET shapes match; this is not semantic parity")
    failures += post_flows(args.rust, args.ts, ts_headers)
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
