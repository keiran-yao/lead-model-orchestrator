"""Real DSH CLI host test against an isolated loopback-only synthetic gateway.

Run after npm run build --prefix plugins/dsh-lmo. Set DSH_INSTALL_DIR to the
installed @deepseek-ai/dsh directory. No real model credentials or calls.
"""
import hashlib
import json
import os
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LEAD, WORKER = "mock-lead", "qwen-mock-worker"
READ_TOOLS = {"read", "grep", "glob", "list_directory", "lmo_inspect_source"}
PRIVATE = "SYNTHETIC_PRIVATE_PAIRED_REASONING"


def run_case(root, home, dsh, label, mode, delay, hostile=False):
    folder = root / label
    folder.mkdir()
    fixture = folder / "fixture"
    fixture.mkdir()
    (fixture / "health.txt").write_text("status=READY_824\n", encoding="utf-8")
    observations = []
    active = peak = 0
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            data = json.dumps({"object": "list", "data": [{"id": m, "object": "model"} for m in (LEAD, WORKER)]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_POST(self):
            nonlocal active, peak
            if not self.path.endswith("/chat/completions"):
                self.send_error(404)
                return
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            model = body["model"]
            tools = [r["function"]["name"] for r in body.get("tools", [])]
            with lock:
                active += 1
                peak = max(peak, active)
                ordinal = len(observations) + 1
                observations.append({"model": model, "tools": tools, "prefillBytes": len(json.dumps({"messages": body["messages"], "tools": body.get("tools")}, ensure_ascii=False, separators=(",", ":")).encode()) + 256 + 16 * len(body["messages"]),
                    "paired": any(m.get("role") == "tool" and m.get("tool_call_id") == "read-1" for m in body["messages"]),
                    "private": any(PRIVATE in str(m.get("reasoning_content", "")) for m in body["messages"]), "history": [{"role": m.get("role"), "reasoning": bool(m.get("reasoning_content")), "toolId": m.get("tool_call_id"), "toolCalls": [{"id": c.get("id"), "name": c.get("function", {}).get("name")} for c in m.get("tool_calls", [])], "chars": len(str(m.get("content") or ""))} for m in body["messages"]]})
            try:
                if ordinal == 1:
                    time.sleep(delay)
                    delta = {"reasoning_content": PRIVATE, "tool_calls": [{"index": 0, "id": "read-1", "type": "function",
                        "function": {"name": "read", "arguments": json.dumps({"path": "health.txt"})}}]}
                    finish = "tool_calls"
                elif hostile and model == WORKER:
                    # A disallowed fabricated call must be rejected without execution.
                    delta = {"tool_calls": [{"index": 0, "id": "bad-1", "type": "function", "function": {"name": "lmo_apply_patch", "arguments": "{}"}}]}
                    finish = "tool_calls"
                else:
                    delta, finish = {"content": "READY_824"}, "stop"
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Connection", "close")
                self.end_headers()
                packet = {"id": "mock", "model": model, "object": "chat.completion.chunk",
                          "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
                          "usage": {"prompt_tokens": 700, "completion_tokens": 10, "total_tokens": 710}}
                self.wfile.write(("data: " + json.dumps(packet) + "\n\ndata: [DONE]\n\n").encode())
                self.wfile.flush()
            finally:
                with lock:
                    active -= 1

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    port = server.server_port
    endpoints = [{"id": f"api{i}", "name": f"Mock {i}", "baseURL": f"http://127.0.0.1:{port}/api{i}/v1",
                  "protocol": "openai-completions", "gatewayGroup": "shared", "computeGroup": "shared"} for i in range(2)]
    patches = [{"id": "credentials", "disabled": False}, {"id": "agent-default-model", "config": {"provider": "lmo", "model": "lmo"}},
        {"id": "tool-fs", "config": {"read": True, "readImage": False, "write": False, "edit": False, "applyPatch": False}}]
    patches += [{"id": i, "disabled": True} for i in ("tool-bash", "tool-pwsh", "tool-jobs", "tool-skill", "tool-agent-team",
        "tool-subagent-control", "tool-subagent", "tool-subagent-fork", "tool-workflow", "tool-web", "tool-plugin-manager", "tool-todo", "tool-goal", "session-title-llm", "llm-retry")]
    pool = {"strategy": "adaptive", "deadlineMs": 90_000, "primaryMaxTokens": 2048, "parallel": 1,
            "endpoints": endpoints, "primary": {"id": LEAD, "endpoint": "api0", "contextWindow": 64_000},
            "workers": [{"id": WORKER, "endpoint": "api1", "contextWindow": 64_000, "capabilities": ["read", "analysis"]}]}
    patches.append({"insert": [{"id": "lmo", "name": str(ROOT / "lib/index.js"), "config": {"pool": pool, "stateDirectory": str(folder / "state")}}]})
    patch = folder / "patch.json"
    patch.write_text(json.dumps(patches), encoding="utf-8")
    allowed = {"PATH", "PATHEXT", "SYSTEMROOT", "SYSTEMDRIVE", "WINDIR", "COMSPEC", "TEMP", "TMP", "USERPROFILE", "HOMEDRIVE", "HOMEPATH", "APPDATA", "LOCALAPPDATA", "USERNAME", "PROCESSOR_ARCHITECTURE", "NUMBER_OF_PROCESSORS", "PROGRAMFILES", "PROGRAMFILES(X86)", "PROGRAMDATA", "PSMODULEPATH", "HOME", "LANG"}
    env = {k: v for k, v in os.environ.items() if k.upper() in allowed}
    env.update(DSH_HOME=str(home), DSH_INSTALL_DIR=str(dsh), DSH_PERMISSION_MODE=mode, NO_PROXY="127.0.0.1,localhost")
    for e in endpoints:
        env["LMO_" + e["id"].upper() + "_" + hashlib.sha256(e["baseURL"].encode()).hexdigest()[:20].upper()] = "local-mock-only"
    try:
        cp = subprocess.run(["node", "--expose-internals", str(dsh / "lib/bin.js"), "headless", "--patch", str(patch), "--json",
            "--permission-mode", mode, "--approval-policy", "never", "只用 read 读取 health.txt 一次，读完只返回status值。不要调用其他工具。"],
            check=False, cwd=fixture, env=env, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=120)
        events = []
        for line in cp.stdout.splitlines():
            try:
                value = json.loads(line)
                if isinstance(value, dict):
                    events.append(value)
            except ValueError:
                pass
        calls = [e for e in events if e.get("type") == "tool_call"]
        receipts = [e for e in events if e.get("type") == "tool_result"]
        final = next((e for e in reversed(events) if e.get("type") == "final"), {})
        trace_files = list((folder / "state/turns").glob("*/*.json"))
        trace = json.loads(trace_files[0].read_text(encoding="utf-8")) if len(trace_files) == 1 else {}
        result = {"label": label, "mode": mode, "exit": cp.returncode, "observations": observations,
                  "peak": peak, "calls": [x.get("tool") for x in calls], "receipts": len(receipts),
                  "matched": len(calls) == len(receipts) == 1 and calls[0]["callId"] == receipts[0]["callId"],
                  "final": final.get("text", "") == "READY_824",
                  "attempts": [{k: a.get(k) for k in ("phase", "step", "requestedModel", "elapsedMs", "error")} for a in trace.get("attempts", [])]}
        print(json.dumps(result), flush=True)
        (folder / "result.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
        assert len(observations) == 2 and peak == 1 and result["calls"] == ["read"] and result["matched"], label
        expected = WORKER if mode == "read-only" and delay >= 5 else LEAD
        assert [a["model"] for a in observations] == [LEAD, expected], label
        assert observations[1]["paired"], label
        if expected == WORKER:
            assert set(observations[1]["tools"]) <= READ_TOOLS and "read" in observations[1]["tools"] and not observations[1]["private"], label
        else:
            assert "lmo_apply_patch" in observations[1]["tools"], label
        if hostile:
            assert not result["final"] and any(a.get("error") == "UNEXPECTED_TOOL" for a in result["attempts"]), label
        else:
            assert cp.returncode == 0 and result["final"], label
        return result
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


def main():
    dsh = Path(os.environ["DSH_INSTALL_DIR"])
    assert (dsh / "lib/bin.js").is_file() and (ROOT / "lib/index.js").is_file()
    root = Path(tempfile.mkdtemp(prefix="lmo-headless-health-"))
    home = root / "home"
    home.mkdir()
    print("synthetic test workspace created", flush=True)
    results = [run_case(root, home, dsh, "healthy", "read-only", 0.05),
               run_case(root, home, dsh, "slow", "read-only", 6.0),
               run_case(root, home, dsh, "writable-pinned", "workspace-write", 6.0),
               run_case(root, home, dsh, "rejected-write", "read-only", 6.0, True)]
    print(f"DSH host acceptance: {len(results)}/4 passed", flush=True)


if __name__ == "__main__":
    main()
