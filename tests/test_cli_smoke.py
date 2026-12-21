"""Runs the real ``orchestrate`` entry point (chris_plugin wiring, argument parsing, exit
codes) against a tiny HTTP stub of CUBE. The stub's response shapes are *our assumptions*
about CUBE, so this checks plumbing, not CUBE compatibility; see the README."""

import json
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import pytest

pytest.importorskip("chris_plugin")

PIPE = 7
TITLES = {1: "PACS-query", 2: "PACS-retrieve", 3: "verify-registration"}


def items(*rows):
    return {"collection": {"items": [{"data": [{"name": k, "value": v} for k, v in r.items()]}
                                     for r in rows]}}


class Stub(BaseHTTPRequestHandler):
    server_version = "stub"

    def log_message(self, *a):
        pass

    def _send(self, code, body=None):
        data = json.dumps(body or {}).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        st, path = self.server.state, self.path.split("?")[0]
        if path == "/api/v1/":
            return self._send(200)
        if path == "/api/v1/pipelines/search/":
            return self._send(200, items({"id": PIPE, "name": "good-pipeline"}))
        if path == f"/api/v1/pipelines/{PIPE}/pipings/":
            return self._send(200, items(*({"id": i, "title": t, "previous_id": i - 1 or None}
                                           for i, t in TITLES.items())))
        if path == f"/api/v1/pipelines/{PIPE}/parameters/":
            return self._send(200, items(*(
                {"plugin_piping_id": i, "previous_plugin_piping_id": i - 1 or None,
                 "plugin_piping_title": t, "param_name": "PACSdirective", "value": None}
                for i, t in TITLES.items())))
        if path == "/api/v1/plugins/instances/search/":
            # Like CUBE: substring title match, any user's workflows; the anchor of a
            # workflow is only visible as the previous_id of its first node.
            query = parse_qs(urlparse(self.path).query)
            wanted, anchor = query["title"][0], int(query["previous_id"][0])
            with st["lock"]:
                return self._send(200, items(*(
                    {"id": w * 10, "title": t, "previous_id": 1, "workflow_id": w}
                    for w, t in st["workflows"].items()
                    if wanted.lower() in t.lower() and anchor == 1)))
        if path.startswith("/api/v1/pipelines/workflows/") and path.endswith("/plugininstances/"):
            wid = int(path.split("/")[-3])
            return self._send(200, items(*({"id": wid * 10 + n, "status": "finishedSuccessfully"}
                                           for n in range(3))))
        if path.startswith("/api/v1/pipelines/workflows/"):
            wid = int(path.rstrip("/").split("/")[-1])
            with st["lock"]:
                polls = st["polls"][wid] = st["polls"].get(wid, 0) + 1
            done = polls >= 2
            return self._send(200, items({"finished_jobs": 3 if done else 1,
                                          "started_jobs": 0 if done else 2}))
        self._send(404)

    def do_POST(self):
        st = self.server.state
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
        nodes = json.loads(body["nodes_info"])
        first = next(n["title"] for n in nodes if n["previous_piping_id"] is None)
        with st["lock"]:
            st["posts"] += 1
            wid = 100 + len(st["workflows"]) + 1
            st["workflows"][wid] = first
            if st["posts"] == 1:          # created server-side, but the client sees a 500
                return self._send(500)
        self._send(200, items({"id": wid}))


def test_cli_end_to_end_survives_a_post_that_failed_after_creating_the_workflow(tmp_path):
    server = ThreadingHTTPServer(("127.0.0.1", 0), Stub)
    server.state = {"lock": threading.Lock(), "workflows": {}, "posts": 0, "polls": {}}
    threading.Thread(target=server.serve_forever, daemon=True).start()
    inp, out = tmp_path / "in", tmp_path / "out"
    inp.mkdir()
    out.mkdir()
    (inp / "jobs.csv").write_text("name,PACS-query.PACSdirective\na,x\nb,y\n")
    try:
        proc = subprocess.run(
            [sys.executable, "-m", "orchestrate.cli",
             "--CUBEurl", f"http://127.0.0.1:{server.server_port}/api/v1/",
             "--CUBEtoken", "t", "--pluginInstanceID", "1", "--pipelineName", "good-pipeline",
             "--pollInterval", "0.05", "--retryBackoff", "0.01", "--maxThreads", "1",
             str(inp), str(out)],
            capture_output=True, text=True, timeout=60)
    finally:
        server.shutdown()
    assert proc.returncode == 0, proc.stderr[-2000:]
    st = server.state
    assert st["posts"] == 2 and len(st["workflows"]) == 2   # no duplicate of the 500'd POST
    results = (out / "_orchestrate" / "results.csv").read_text()
    assert results.count("SUCCEEDED") == 2
    assert (out / "_orchestrate" / "terminal.log").exists()


def test_cli_second_run_on_the_same_node_finds_the_first_runs_workflows_in_cube(tmp_path):
    """Nothing is carried between runs in files: the second run has a fresh output folder and
    reads the first run's workflows from CUBE by the title of their first node."""
    server = ThreadingHTTPServer(("127.0.0.1", 0), Stub)
    server.state = {"lock": threading.Lock(), "workflows": {}, "posts": 0, "polls": {}}
    threading.Thread(target=server.serve_forever, daemon=True).start()
    inp = tmp_path / "in"
    inp.mkdir()
    (inp / "jobs.csv").write_text("name,PACS-query.PACSdirective\na,x\nb,y\n")

    def run(out):
        out.mkdir()
        return subprocess.run(
            [sys.executable, "-m", "orchestrate.cli",
             "--CUBEurl", f"http://127.0.0.1:{server.server_port}/api/v1/",
             "--CUBEtoken", "t", "--pluginInstanceID", "1", "--pipelineName", "good-pipeline",
             "--pollInterval", "0.05", "--retryBackoff", "0.01", "--maxThreads", "1",
             str(inp), str(out)],
            capture_output=True, text=True, timeout=60)
    try:
        first = run(tmp_path / "out1")
        second = run(tmp_path / "out2")
    finally:
        server.shutdown()
    assert first.returncode == 0 and second.returncode == 0, second.stderr[-2000:]
    assert server.state["posts"] == 2                       # the second run submitted nothing
    results = (tmp_path / "out2" / "_orchestrate" / "results.csv").read_text()
    assert results.count("CACHED") == 2
    assert all(" [orch-" in t for t in server.state["workflows"].values())
