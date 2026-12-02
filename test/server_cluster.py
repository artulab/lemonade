"""
Cluster mode tests. Each test starts its own lemond processes, in the
standalone, coordinator or worker role, on free ports with temporary cache and
config directories, so no server needs to be running and nothing touches the
user's Lemonade setup.

Usage:
    python test/server_cluster.py [--lemond-binary PATH] [--cli-binary PATH]
"""

import argparse
import ctypes
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

import requests

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HOST = "127.0.0.1"
NODE_NAME_RULE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
STARTUP_TIMEOUT = 60
EXIT_TIMEOUT = 30
_LEMOND_BINARY = None
_CLI_BINARY = None

# Stripped from every lemond's environment unless a test passes it explicitly,
# so a key exported in the developer's shell cannot change the results.
ISOLATED_ENV_VARS = (
    "LEMONADE_API_KEY",
    "LEMONADE_ADMIN_API_KEY",
    "LEMONADE_CLUSTER_JOIN_TOKEN",
)


def resolve_binary(path):
    # lemond runs with its temporary dir as the working directory, so a relative
    # path must be made absolute first; a bare name is looked up on PATH.
    if os.path.dirname(path):
        return os.path.abspath(path)
    return shutil.which(path) or path


def find_lemond_binary():
    if _LEMOND_BINARY:
        return resolve_binary(_LEMOND_BINARY)
    env = os.environ.get("LEMOND_BINARY")
    if env:
        return resolve_binary(env)
    for candidate in (
        "build/lemond",
        "build-debug/lemond",
        "build-release/lemond",
        "build/Release/lemond.exe",
        "build/lemond.exe",
    ):
        path = os.path.join(REPO_ROOT, candidate)
        if os.path.isfile(path):
            return path
    raise FileNotFoundError(
        "could not locate the lemond binary; build it or pass --lemond-binary"
    )


def find_cli_binary():
    if _CLI_BINARY:
        return resolve_binary(_CLI_BINARY)
    lemond = find_lemond_binary()
    name = "lemonade.exe" if lemond.endswith(".exe") else "lemonade"
    return os.path.join(os.path.dirname(lemond), name)


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind((HOST, 0))
        return s.getsockname()[1]


def isolated_env(extra=None):
    env = {k: v for k, v in os.environ.items() if k not in ISOLATED_ENV_VARS}
    env.update(extra or {})
    return env


def process_alive(pid):
    if os.name == "nt":
        kernel32 = ctypes.windll.kernel32
        # SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION
        handle = kernel32.OpenProcess(0x00100000 | 0x1000, False, pid)
        if not handle:
            return False
        alive = kernel32.WaitForSingleObject(handle, 0) == 0x102  # WAIT_TIMEOUT
        kernel32.CloseHandle(handle)
        return alive
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def lemond_version():
    out = subprocess.run(
        [find_lemond_binary(), "--version"],
        capture_output=True,
        text=True,
        timeout=EXIT_TIMEOUT,
        check=True,
    ).stdout
    return out.strip().split()[-1]


class LemondProcess:
    """One lemond on a free port with its own temporary cache and config dirs."""

    def __init__(
        self,
        args=None,
        env=None,
        broadcast=False,
        label="lemond",
        port=None,
        root=None,
        bin_dir=None,
    ):
        self.label = label
        self.port = port or free_port()
        self.admin_key = (env or {}).get("LEMONADE_ADMIN_API_KEY")
        # Reusing a stopped server's root restarts it with its saved state.
        self.root = root or tempfile.mkdtemp(prefix=f"lemonade-cluster-{label}-")
        cache_dir = os.path.join(self.root, "cache")
        config_dir = os.path.join(self.root, "config")
        os.makedirs(cache_dir, exist_ok=True)
        os.makedirs(config_dir, exist_ok=True)
        # Backends installed once serve every lemond of the run. Without the
        # link (no symlink permission on Windows) each installs its own copy.
        link = os.path.join(cache_dir, "bin")
        if bin_dir and not os.path.exists(link):
            try:
                os.symlink(bin_dir, link, target_is_directory=True)
            except OSError:
                pass
        self.log_path = os.path.join(
            self.root, f"lemond-{self.port}-{time.time_ns()}.log"
        )
        command = [find_lemond_binary(), cache_dir, config_dir]
        command += ["--port", str(self.port), "--host", HOST]
        if not broadcast:
            command.append("--no-broadcast")
        command += list(args or [])
        self._log = open(self.log_path, "wb")
        # Backends that inherit lemond's working directory write relative paths there.
        self.proc = subprocess.Popen(
            command,
            cwd=self.root,
            env=isolated_env(env),
            stdout=self._log,
            stderr=subprocess.STDOUT,
        )
        self._wait_until_live()

    def url(self, path):
        return f"http://{HOST}:{self.port}{path}"

    def headers(self, key=None):
        return {"Authorization": f"Bearer {key}"} if key else {}

    def get(self, path, key=None, timeout=10):
        return requests.get(self.url(path), headers=self.headers(key), timeout=timeout)

    def post(self, path, body=None, key=None, timeout=10):
        return requests.post(
            self.url(path), json=body, headers=self.headers(key), timeout=timeout
        )

    def log_text(self):
        if not self._log.closed:
            self._log.flush()
        with open(self.log_path, "r", encoding="utf-8", errors="replace") as f:
            return f.read()

    def _wait_until_live(self):
        deadline = time.time() + STARTUP_TIMEOUT
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(
                    f"{self.label} exited with {self.proc.returncode} during "
                    f"startup:\n{self.log_text()}"
                )
            try:
                if self.get("/live", timeout=2).status_code == 200:
                    return
            except requests.RequestException:
                pass
            time.sleep(0.1)
        self.stop()
        raise RuntimeError(
            f"{self.label} did not become live in time:\n{self.log_text()}"
        )

    def stop(self):
        """Stops lemond through /internal/shutdown and returns its exit code."""
        if self.proc.poll() is None:
            try:
                requests.post(
                    self.url("/internal/shutdown"),
                    headers=self.headers(self.admin_key),
                    timeout=5,
                )
            except requests.RequestException:
                pass
            try:
                self.proc.wait(timeout=EXIT_TIMEOUT)
            except subprocess.TimeoutExpired:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait(timeout=10)
        self._log.close()
        return self.proc.returncode

    def cleanup(self):
        self.stop()
        shutil.rmtree(self.root, ignore_errors=True)


class ClusterTestCase(unittest.TestCase):
    """Starts lemond processes and cleans them up; shared by the cluster tests."""

    def setUp(self):
        self.servers = []
        self._problems_before = self._problem_count()

    def tearDown(self):
        failed = self._failed()
        for server in self.servers:
            if failed:
                print(f"\n--- {server.label} log ---\n{server.log_text()}")
            server.cleanup()

    def _problem_count(self):
        result = getattr(getattr(self, "_outcome", None), "result", None)
        return len(result.errors) + len(result.failures) if result else 0

    def _failed(self):
        # Python 3.10 keeps the test's errors on the outcome until after tearDown;
        # 3.11+ has already added them to the result.
        outcome = getattr(self, "_outcome", None)
        if outcome is None:
            return False
        if any(exc for _, exc in getattr(outcome, "errors", [])):
            return True
        return (
            not getattr(outcome, "success", True)
            or self._problem_count() > self._problems_before
        )

    def start(
        self,
        args=None,
        env=None,
        broadcast=False,
        label="lemond",
        port=None,
        root=None,
        bin_dir=None,
    ):
        server = LemondProcess(
            args,
            env=env,
            broadcast=broadcast,
            label=label,
            port=port,
            root=root,
            bin_dir=bin_dir,
        )
        self.servers.append(server)
        return server

    def start_coordinator(self, port=None, fast=True, bin_dir=None):
        args = ["--role", "coordinator", "--name", "node-a"]
        if fast:
            args += ["--cluster-poll-seconds", "1", "--cluster-lease-seconds", "3"]
        return self.start(args, label="coordinator", port=port, bin_dir=bin_dir)

    def start_worker(self, coordinator, token, name="node-b", bin_dir=None):
        return self.start(
            [
                "--role",
                "worker",
                "--controller",
                coordinator.url(""),
                "--name",
                name,
            ],
            env={"LEMONADE_CLUSTER_JOIN_TOKEN": token},
            label=name,
            bin_dir=bin_dir,
        )

    def wait_for(self, condition, timeout=15, message="condition"):
        deadline = time.time() + timeout
        while time.time() < deadline:
            value = condition()
            if value:
                return value
            time.sleep(0.2)
        self.fail(f"timed out after {timeout}s waiting for {message}")

    def wait_for_log(self, server, text, timeout=15):
        self.wait_for(
            lambda: text in server.log_text(), timeout, f"{text!r} in {server.label}"
        )

    def wait_for_state(self, coordinator, name, state, timeout=15):
        def node_in_state():
            node = self.node_named(coordinator, name)
            return node if node and node["state"] == state else None

        return self.wait_for(node_in_state, timeout, f"{name} {state}")

    def route_ids(self, server, key=None):
        r = server.get("/internal/routes", key=key)
        self.assertEqual(r.status_code, 200, r.text)
        return {route["id"]: route for route in r.json()}

    def create_token(self, server, ttl_seconds=None, key=None):
        body = {} if ttl_seconds is None else {"ttl_seconds": ttl_seconds}
        r = server.post("/internal/cluster/tokens", body, key=key)
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    def enroll(self, server, token, name, version=None):
        return server.post(
            "/cluster/enroll",
            {
                "token": token,
                "name": name,
                "lemonade_version": version or lemond_version(),
            },
        )

    def enroll_ok(self, server, token, name):
        r = self.enroll(server, token, name)
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    def poll(self, server, node, body=None, token=None, timeout=10):
        return server.post(
            f"/cluster/nodes/{node['node_id']}/poll",
            {"wait_seconds": 0} if body is None else body,
            key=node["node_token"] if token is None else token,
            timeout=timeout,
        )

    def node_named(self, server, name):
        nodes = server.get("/internal/cluster/nodes").json()["nodes"]
        return next((n for n in nodes if n["name"] == name), None)

    def cli(self, server, *args, timeout=60):
        return subprocess.run(
            [find_cli_binary(), "--host", HOST, "--port", str(server.port)]
            + ["--no-discovery", "cluster"]
            + list(args),
            env=isolated_env(),
            capture_output=True,
            text=True,
            timeout=timeout,
        )

    def cli_ok(self, server, *args, timeout=60):
        result = self.cli(server, *args, timeout=timeout)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return result.stdout

    def cli_fails(self, server, *args, message):
        result = self.cli(server, *args)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn(message, result.stderr)


class ClusterTests(ClusterTestCase):
    def test_coordinator_lists_its_local_node(self):
        server = self.start(["--role", "coordinator", "--name", "node-a"])
        r = server.get("/internal/cluster/nodes")
        self.assertEqual(r.status_code, 200, r.text)
        nodes = r.json()["nodes"]
        self.assertEqual(len(nodes), 1, nodes)
        node = nodes[0]
        self.assertEqual(node["id"], "local")
        self.assertEqual(node["name"], "node-a")
        self.assertEqual(node["address"], HOST)
        self.assertEqual(node["state"], "online")
        self.assertTrue(node["local"])
        self.assertEqual(node["lemonade_version"], lemond_version())
        self.assertEqual(node["seconds_since_heartbeat"], 0)
        self.assertEqual(node["status"], {})
        self.assertIn("Cluster role: coordinator", server.log_text())

    def test_coordinator_names_itself_after_the_hostname(self):
        hostname = socket.gethostname()
        if not NODE_NAME_RULE.match(hostname):
            self.skipTest(f"hostname {hostname!r} is not a valid node name")
        server = self.start(["--role", "coordinator"])
        nodes = server.get("/internal/cluster/nodes").json()["nodes"]
        self.assertEqual(nodes[0]["name"], hostname)

    def test_standalone_serves_no_cluster_routes(self):
        server = self.start()
        self.assertEqual(server.get("/internal/cluster/nodes").status_code, 404)
        cluster_ids = [i for i in self.route_ids(server) if i.startswith("cluster.")]
        self.assertEqual(cluster_ids, [])
        self.assertNotIn("Cluster role", server.log_text())

    def test_coordinator_adds_only_the_cluster_routes(self):
        standalone = self.start(label="standalone")
        coordinator = self.start(["--role", "coordinator"], label="coordinator")
        standalone_routes = self.route_ids(standalone)
        coordinator_routes = self.route_ids(coordinator)
        added = set(coordinator_routes) - set(standalone_routes)
        removed = set(standalone_routes) - set(coordinator_routes)
        self.assertEqual(
            added,
            {
                "cluster.nodes",
                "cluster.tokens_create",
                "cluster.tokens_revoke",
                "cluster.enroll",
                "cluster.poll",
                "cluster.deployments_get",
                "cluster.deployments_create",
                "cluster.deployments_delete",
            },
        )
        self.assertEqual(removed, set())
        for route_id in added:
            self.assertTrue(coordinator_routes[route_id]["experimental"], route_id)
        for route_id, route in standalone_routes.items():
            self.assertEqual(coordinator_routes[route_id], route, route_id)

    def test_admin_key_guards_the_cluster_routes(self):
        key = "cluster-test-admin-key"
        server = self.start(
            ["--role", "coordinator"], env={"LEMONADE_ADMIN_API_KEY": key}
        )
        self.assertEqual(server.get("/internal/cluster/nodes").status_code, 401)
        self.assertEqual(
            server.get("/internal/cluster/nodes", key="wrong-key").status_code, 401
        )
        self.assertEqual(
            server.get("/internal/cluster/nodes", key=key).status_code, 200
        )

    def test_worker_serves_no_cluster_routes_and_does_not_broadcast(self):
        # The worker does not contact its coordinator yet, so the URL is never used.
        worker = self.start(
            ["--role", "worker", "--controller", "http://127.0.0.1:9"],
            env={"LEMONADE_CLUSTER_JOIN_TOKEN": "unused-token"},
            broadcast=True,
            label="worker",
        )
        self.assertEqual(worker.get("/internal/cluster/nodes").status_code, 404)
        log = worker.log_text()
        self.assertIn("Cluster role: worker", log)
        self.assertNotIn("Broadcasting on", log)

    def test_invalid_cluster_flags_exit_with_an_error(self):
        cases = [
            (["--role", "leader"], "leader not in"),
            (["--role", "worker"], "--role worker requires --controller"),
            (
                ["--role", "worker", "--controller", "10.0.0.1:13305"],
                "--controller must start with http:// or https://",
            ),
            (
                ["--role", "coordinator", "--controller", "http://10.0.0.1:1"],
                "--controller is only valid with --role worker",
            ),
            (["--role", "coordinator", "--name", "a,b"], "--name must be"),
            (["--name", "node-a"], "--name requires --role coordinator or worker"),
        ]
        for args, message in cases:
            with self.subTest(args=args):
                result = subprocess.run(
                    [find_lemond_binary()] + args,
                    capture_output=True,
                    text=True,
                    timeout=EXIT_TIMEOUT,
                    env=isolated_env(),
                    check=False,
                )
                output = result.stdout + result.stderr
                self.assertNotEqual(result.returncode, 0, output)
                self.assertIn(message, output)

    def test_standalone_serves_no_worker_routes(self):
        server = self.start()
        self.assertEqual(server.post("/cluster/enroll", {}).status_code, 404)
        self.assertEqual(server.post("/cluster/nodes/x/poll", {}).status_code, 404)

    def test_join_tokens(self):
        server = self.start(["--role", "coordinator"])
        forever = self.create_token(server)
        self.assertRegex(forever["token"], r"^[0-9a-f]{64}$")
        self.assertIsNone(forever["expires_in_seconds"])
        self.assertEqual(self.create_token(server, 600)["expires_in_seconds"], 600)
        r = server.post("/internal/cluster/tokens", {"ttl_seconds": -1})
        self.assertEqual(r.status_code, 400, r.text)

    def test_enrolled_worker_appears_in_the_node_list(self):
        server = self.start(["--role", "coordinator", "--name", "node-a"])
        token = self.create_token(server)["token"]
        node = self.enroll_ok(server, token, "node-b")
        self.assertRegex(node["node_token"], r"^[0-9a-f]{64}$")
        self.assertGreater(node["poll_seconds"], 0)
        self.assertGreater(node["lease_seconds"], node["poll_seconds"])
        listed = self.node_named(server, "node-b")
        self.assertIsNotNone(listed)
        self.assertEqual(listed["id"], node["node_id"])
        self.assertEqual(listed["address"], HOST)
        self.assertEqual(listed["state"], "online")
        self.assertFalse(listed["local"])
        self.assertEqual(listed["lemonade_version"], lemond_version())

    def test_enrollment_errors(self):
        server = self.start(["--role", "coordinator", "--name", "node-a"])
        token = self.create_token(server)["token"]
        self.enroll_ok(server, token, "node-b")
        self.enroll_ok(server, token, "node-c")  # one token admits many nodes
        cases = [
            ("0" * 64, "node-d", None, 401),
            (token, "node-d", "0.0.0-other", 409),
            (token, "node-b", None, 409),  # held by an online node
            (token, "node-a", None, 409),  # the coordinator's own name
            (token, "a,b", None, 400),
        ]
        for case_token, name, version, status in cases:
            with self.subTest(name=name, version=version):
                r = self.enroll(server, case_token, name, version)
                self.assertEqual(r.status_code, status, r.text)

    def test_revoked_token(self):
        server = self.start(["--role", "coordinator"])
        token = self.create_token(server)["token"]
        node = self.enroll_ok(server, token, "node-b")
        revoke = "/internal/cluster/tokens/revoke"
        self.assertEqual(server.post(revoke, {"token": token}).status_code, 204)
        self.assertEqual(self.enroll(server, token, "node-c").status_code, 401)
        self.assertEqual(server.post(revoke, {"token": token}).status_code, 404)
        self.assertEqual(self.poll(server, node).status_code, 200)

    def test_token_with_a_ttl_expires(self):
        server = self.start(["--role", "coordinator"])
        token = self.create_token(server, ttl_seconds=1)["token"]
        time.sleep(2)
        self.assertEqual(self.enroll(server, token, "node-b").status_code, 401)

    def test_poll(self):
        server = self.start(["--role", "coordinator"])
        node = self.enroll_ok(server, self.create_token(server)["token"], "node-b")
        status = {"processes": [{"type": "rpc_start", "pid": 42, "running": True}]}

        started = time.time()
        r = self.poll(server, node, {"status": status, "wait_seconds": 0})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json(), {"operations": []})
        self.assertLess(time.time() - started, 2)
        self.assertEqual(self.node_named(server, "node-b")["status"], status)

        started = time.time()
        r = self.poll(server, node, {"wait_seconds": 1})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertGreaterEqual(time.time() - started, 0.9)

        r = self.poll(server, node, {"results": [{"id": "op-1"}]})
        self.assertEqual(r.status_code, 400, r.text)
        r = self.poll(server, node, {"wait_seconds": -1})
        self.assertEqual(r.status_code, 400, r.text)

    def test_poll_requires_the_node_token(self):
        server = self.start(["--role", "coordinator"])
        token = self.create_token(server)["token"]
        node_b = self.enroll_ok(server, token, "node-b")
        node_c = self.enroll_ok(server, token, "node-c")
        self.assertEqual(self.poll(server, node_b, token="0" * 64).status_code, 401)
        self.assertEqual(self.poll(server, node_b, token="").status_code, 401)
        self.assertEqual(
            self.poll(server, node_b, token=node_c["node_token"]).status_code, 401
        )
        unknown = {"node_id": "node-unknown", "node_token": node_b["node_token"]}
        self.assertEqual(self.poll(server, unknown).status_code, 401)

    def test_admin_key_guards_token_routes_but_not_worker_routes(self):
        key = "cluster-test-admin-key"
        server = self.start(
            ["--role", "coordinator"], env={"LEMONADE_ADMIN_API_KEY": key}
        )
        self.assertEqual(server.post("/internal/cluster/tokens", {}).status_code, 401)
        r = server.post("/internal/cluster/tokens/revoke", {"token": "x"})
        self.assertEqual(r.status_code, 401)
        token = self.create_token(server, key=key)["token"]
        node = self.enroll_ok(server, token, "node-b")
        self.assertEqual(self.poll(server, node).status_code, 200)

    def test_shutdown_is_not_delayed_by_a_waiting_poll(self):
        server = self.start(["--role", "coordinator"])
        node = self.enroll_ok(server, self.create_token(server)["token"], "node-b")
        outcome = {}

        def long_poll():
            try:
                outcome["status"] = self.poll(
                    server, node, {"wait_seconds": 20}, timeout=60
                ).status_code
            except requests.RequestException as e:
                outcome["error"] = str(e)

        poller = threading.Thread(target=long_poll)
        poller.start()
        time.sleep(1)
        started = time.time()
        self.assertEqual(server.stop(), 0, server.log_text())
        poller.join(timeout=30)
        self.assertFalse(poller.is_alive())
        self.assertLess(time.time() - started, 15)

    def test_worker_joins_its_coordinator(self):
        coordinator = self.start_coordinator()
        token = self.create_token(coordinator)["token"]
        worker = self.start_worker(coordinator, token)
        node = self.wait_for_state(coordinator, "node-b", "online")
        self.assertEqual(node["address"], HOST)
        self.assertEqual(node["lemonade_version"], lemond_version())
        self.assertEqual(node["status"], {"processes": []})
        log = worker.log_text()
        self.assertIn("Enrolled with the coordinator", log)
        self.assertIn("plain HTTP", log)
        self.assertNotIn(token, log)

    def test_stopped_worker_goes_offline_and_a_restart_rejoins(self):
        coordinator = self.start_coordinator()
        token = self.create_token(coordinator)["token"]
        worker = self.start_worker(coordinator, token)
        first = self.wait_for_state(coordinator, "node-b", "online")
        worker.stop()
        self.wait_for_state(coordinator, "node-b", "offline")

        restarted = self.start_worker(coordinator, token)
        second = self.wait_for_state(coordinator, "node-b", "online")
        self.assertNotEqual(second["id"], first["id"])
        self.assertIn("Enrolled with the coordinator", restarted.log_text())

    def test_restarted_worker_waits_for_its_old_entry(self):
        coordinator = self.start_coordinator()
        token = self.create_token(coordinator)["token"]
        worker = self.start_worker(coordinator, token)
        first = self.wait_for_state(coordinator, "node-b", "online")
        worker.proc.kill()
        worker.proc.wait(timeout=10)

        restarted = self.start_worker(coordinator, token)
        self.wait_for_log(restarted, "is still held by an online node")
        second = self.wait_for(
            lambda: (lambda n: n if n and n["id"] != first["id"] else None)(
                self.node_named(coordinator, "node-b")
            ),
            message="the restarted worker to take over node-b",
        )
        self.assertEqual(second["state"], "online")

    def test_worker_with_a_revoked_token_never_joins(self):
        coordinator = self.start_coordinator()
        token = self.create_token(coordinator)["token"]
        r = coordinator.post("/internal/cluster/tokens/revoke", {"token": token})
        self.assertEqual(r.status_code, 204, r.text)
        worker = self.start_worker(coordinator, token)
        self.wait_for_log(worker, "rejected the join token")
        time.sleep(1)
        self.assertIsNone(self.node_named(coordinator, "node-b"))
        self.assertIsNone(worker.proc.poll(), "the worker keeps running")
        self.assertNotIn(token, worker.log_text())

    def test_worker_notices_a_coordinator_restart(self):
        coordinator = self.start_coordinator()
        port = coordinator.port
        token = self.create_token(coordinator)["token"]
        worker = self.start_worker(coordinator, token)
        self.wait_for_state(coordinator, "node-b", "online")
        coordinator.stop()

        self.start_coordinator(port=port)
        self.wait_for_log(worker, "no longer knows this node")
        self.wait_for_log(worker, "rejected the join token")

    def test_worker_stops_quickly_during_a_long_poll(self):
        coordinator = self.start_coordinator(fast=False)
        token = self.create_token(coordinator)["token"]
        worker = self.start_worker(coordinator, token)
        self.wait_for_state(coordinator, "node-b", "online")
        time.sleep(2)  # the worker is now inside a 20 s poll
        started = time.time()
        self.assertEqual(worker.stop(), 0, worker.log_text())
        self.assertLess(time.time() - started, 10)

    def test_unknown_deployment_is_404(self):
        coordinator = self.start(["--role", "coordinator"])
        r = coordinator.get("/internal/cluster/deployments/demo")
        self.assertEqual(r.status_code, 404, r.text)
        self.assertEqual(r.json()["error"]["code"], "deployment_not_found")
        standalone = self.start(label="standalone")
        self.assertEqual(
            standalone.get("/internal/cluster/deployments/demo").status_code, 404
        )

    def test_cli_tokens_and_nodes(self):
        coordinator = self.start_coordinator()
        printed = self.cli_ok(coordinator, "token", "create")
        self.assertIn("Expires:    never", printed)
        self.assertIn("LEMONADE_CLUSTER_JOIN_TOKEN=", printed)
        self.assertIn("--role worker --controller", printed)

        token = json.loads(self.cli_ok(coordinator, "token", "create", "--json"))
        self.assertIsNone(token["expires_in_seconds"])
        self.start_worker(coordinator, token["token"])
        self.wait_for_state(coordinator, "node-b", "online")

        table = self.cli_ok(coordinator, "nodes").splitlines()
        self.assertTrue(table[0].startswith("NAME"), table)
        rows = {line.split()[0]: line.split() for line in table[1:]}
        self.assertEqual(rows["node-a"][1:2], ["coordinator"])
        self.assertEqual(rows["node-b"][1:4], ["worker", HOST, "online"])
        nodes = json.loads(self.cli_ok(coordinator, "nodes", "--json"))["nodes"]
        self.assertEqual([n["name"] for n in nodes], ["node-a", "node-b"])

        timed = json.loads(
            self.cli_ok(coordinator, "token", "create", "--ttl", "60", "--json")
        )
        self.assertEqual(timed["expires_in_seconds"], 60)
        self.cli_ok(coordinator, "token", "revoke", token["token"])
        self.cli_fails(
            coordinator, "token", "revoke", token["token"], message="no live join token"
        )

    def test_cli_errors(self):
        coordinator = self.start_coordinator()
        for command in ("status", "stop"):
            with self.subTest(command=command):
                self.cli_fails(
                    coordinator, command, "nope", message="no deployment named 'nope'"
                )
        self.cli_fails(
            coordinator,
            "deploy",
            "owner/model",
            "--nodes",
            "node-b",
            "--ctx-size",
            "512",
            message="pass --name",
        )
        standalone = self.start(label="standalone")
        for args in (("nodes",), ("status", "demo"), ("token", "create")):
            with self.subTest(args=args):
                self.cli_fails(
                    standalone, *args, message="is not a cluster coordinator"
                )

    def test_admin_key_guards_the_deployment_route(self):
        key = "cluster-test-admin-key"
        server = self.start(
            ["--role", "coordinator"], env={"LEMONADE_ADMIN_API_KEY": key}
        )
        path = "/internal/cluster/deployments/demo"
        self.assertEqual(server.get(path).status_code, 401)
        self.assertEqual(server.get(path, key=key).status_code, 404)

    def aliases(self, server):
        r = server.get("/internal/aliases")
        self.assertEqual(r.status_code, 200, r.text)
        return {a["alias"]: a["target"] for a in r.json()["aliases"]}

    def add_alias(self, server, alias, target="Some-Model"):
        r = server.post("/internal/aliases", {"alias": alias, "target": target})
        self.assertEqual(r.status_code, 200, r.text)

    def test_coordinator_removes_leftover_cluster_aliases(self):
        first = self.start(["--role", "coordinator"], label="coordinator")
        self.add_alias(first, "cluster.old")
        self.add_alias(first, "keep-me")
        first.stop()
        restarted = self.start(
            ["--role", "coordinator"], label="coordinator", root=first.root
        )
        aliases = self.aliases(restarted)
        self.assertNotIn("cluster.old", aliases)
        self.assertEqual(aliases.get("keep-me"), "Some-Model")
        self.assertIn(
            "Removed the leftover cluster alias cluster.old", restarted.log_text()
        )

    def test_standalone_keeps_cluster_aliases(self):
        first = self.start(label="standalone")
        self.add_alias(first, "cluster.old")
        first.stop()
        restarted = self.start(label="standalone", root=first.root)
        self.assertIn("cluster.old", self.aliases(restarted))

    def test_coordinator_shuts_down_cleanly(self):
        server = self.start(["--role", "coordinator"])
        started = time.time()
        self.assertEqual(server.stop(), 0, server.log_text())
        self.assertLess(time.time() - started, EXIT_TIMEOUT)


# The tiny model and the backend download on first use; later deployments in
# the run reuse them.
DEPLOY_MODEL = "user.Cluster-Tiny-GGUF"
DEPLOY_CHECKPOINT = "ggml-org/tiny-llamas:stories15M-q4_0.gguf"
DEPLOY_TIMEOUT = 900
_shared_bin_dir = None


def deploy_backend():
    override = os.environ.get("LEMONADE_TEST_CLUSTER_BACKEND")
    if override:
        return override
    return "metal" if sys.platform == "darwin" else "cpu"


def shared_bin_dir():
    global _shared_bin_dir
    if _shared_bin_dir is None:
        _shared_bin_dir = os.environ.get("LEMONADE_TEST_BIN_DIR") or tempfile.mkdtemp(
            prefix="lemonade-cluster-bin-"
        )
    return _shared_bin_dir


def tearDownModule():
    if _shared_bin_dir and not os.environ.get("LEMONADE_TEST_BIN_DIR"):
        shutil.rmtree(_shared_bin_dir, ignore_errors=True)


class DeploymentTests(ClusterTestCase):
    """A coordinator and a worker on 127.0.0.1 run one model together."""

    def start_cluster(self):
        coordinator = self.start_coordinator(bin_dir=shared_bin_dir())
        token = self.create_token(coordinator)["token"]
        worker = self.start_worker(coordinator, token, bin_dir=shared_bin_dir())
        self.wait_for_state(coordinator, "node-b", "online")
        r = coordinator.post(
            "/api/v1/pull",
            {
                "model_name": DEPLOY_MODEL,
                "checkpoint": DEPLOY_CHECKPOINT,
                "recipe": "llamacpp",
                "stream": False,
            },
            timeout=DEPLOY_TIMEOUT,
        )
        self.assertEqual(r.status_code, 200, r.text)
        return coordinator, worker

    def request(self, name="e2e", nodes=("node-b",), **changes):
        body = {
            "name": name,
            "model": DEPLOY_MODEL,
            "nodes": list(nodes),
            "ctx_size": 512,
            "engine": "llamacpp-rpc",
            "engine_options": {
                "llamacpp_backend": deploy_backend(),
                # The tiny model has no chat template of its own.
                "llamacpp_args": "--no-warmup --chat-template chatml",
            },
        }
        body.update(changes)
        return body

    def deployment(self, coordinator, name="e2e"):
        r = coordinator.get(f"/internal/cluster/deployments/{name}")
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    def wait_deployment(self, coordinator, states, name="e2e", timeout=DEPLOY_TIMEOUT):
        def reached():
            status = self.deployment(coordinator, name)
            return status if status["state"] in states else None

        return self.wait_for(reached, timeout, f"deployment {name} to reach {states}")

    def deploy_and_serve(self, coordinator, name="e2e"):
        r = coordinator.post("/internal/cluster/deployments", self.request(name))
        self.assertEqual(r.status_code, 202, r.text)
        status = self.wait_deployment(coordinator, ("serving", "failed"), name)
        self.assertEqual(status["state"], "serving", status["error"])
        return status

    def delete(self, coordinator, name="e2e"):
        return requests.delete(
            coordinator.url(f"/internal/cluster/deployments/{name}"), timeout=10
        )

    def worker_processes(self, coordinator):
        return self.node_named(coordinator, "node-b")["status"].get("processes", [])

    def model_ids(self, coordinator):
        r = coordinator.get("/api/v1/models")
        self.assertEqual(r.status_code, 200, r.text)
        return {m["id"] for m in r.json()["data"]}

    def test_deploy_use_and_stop(self):
        coordinator, _ = self.start_cluster()
        status = self.deploy_and_serve(coordinator)
        endpoint = status["nodes"][0]["endpoint"]
        self.assertTrue(endpoint.startswith(HOST + ":"), status)
        self.assertIn("cluster.e2e", self.model_ids(coordinator))

        r = coordinator.post(
            "/api/v1/chat/completions",
            {
                "model": "cluster.e2e",
                "messages": [{"role": "user", "content": "Once upon a time"}],
                "max_tokens": 8,
            },
            timeout=120,
        )
        self.assertEqual(r.status_code, 200, r.text)
        self.assertTrue(r.json()["choices"][0]["message"]["content"])

        health = coordinator.get("/api/v1/health").json()
        args = [
            m["recipe_options"].get("llamacpp_args", "")
            for m in health["all_models_loaded"]
        ]
        self.assertTrue(any(f"--rpc {endpoint}" in a for a in args), args)

        processes = self.worker_processes(coordinator)
        self.assertEqual(len(processes), 1, processes)
        self.assertTrue(processes[0]["running"])
        self.assertEqual(processes[0]["endpoint"], endpoint)

        self.assertEqual(self.delete(coordinator).status_code, 202)
        status = self.wait_deployment(coordinator, ("stopped",))
        self.assertEqual(status["nodes"][0]["state"], "stopped")
        self.assertNotIn("cluster.e2e", self.model_ids(coordinator))
        self.wait_for(
            lambda: not self.worker_processes(coordinator),
            message="the worker to report no RPC server",
        )
        self.assertEqual(self.delete(coordinator).status_code, 202)

    def test_refused_requests(self):
        coordinator, worker = self.start_cluster()
        path = "/internal/cluster/deployments"
        for change in [
            {"engine": "vllm"},
            {"model": "No-Such-Model"},
            {"nodes": ["node-z"]},
            {"nodes": ["node-a"]},
        ]:
            with self.subTest(change=change):
                r = coordinator.post(path, self.request(**change))
                self.assertEqual(r.status_code, 400, r.text)
        missing = self.request()
        del missing["ctx_size"]
        self.assertEqual(coordinator.post(path, missing).status_code, 400)
        self.assertEqual(self.delete(coordinator, "nope").status_code, 404)

        self.deploy_and_serve(coordinator)
        r = coordinator.post(path, self.request(name="second"))
        self.assertEqual(r.status_code, 409, r.text)
        self.delete(coordinator)
        self.wait_deployment(coordinator, ("stopped",))

        worker.stop()
        self.wait_for_state(coordinator, "node-b", "offline")
        r = coordinator.post(path, self.request())
        self.assertEqual(r.status_code, 409, r.text)

    def test_cli_deploy_status_and_stop(self):
        coordinator, _ = self.start_cluster()
        deploy = [
            "deploy",
            DEPLOY_MODEL,
            "--nodes",
            "node-b",
            "--ctx-size",
            "512",
            "--llamacpp",
            deploy_backend(),
            "--llamacpp-args",
            "--no-warmup --chat-template chatml",
        ]
        printed = self.cli_ok(coordinator, *deploy, timeout=DEPLOY_TIMEOUT)
        alias = f"cluster.{DEPLOY_MODEL}"
        self.assertIn("  serving", printed)
        self.assertIn(alias, printed)
        self.assertIn(alias, self.model_ids(coordinator))

        status = json.loads(self.cli_ok(coordinator, "status", DEPLOY_MODEL, "--json"))
        self.assertEqual(status["state"], "serving")
        self.assertIn("--no-warmup", status["head_args"])
        shown = self.cli_ok(coordinator, "status", DEPLOY_MODEL)
        self.assertIn(f"Serves as: {alias}", shown)
        self.assertRegex(shown, r"node-b\s+worker\s+ready\s+" + re.escape(HOST))

        self.cli_fails(coordinator, *deploy, "--name", "second", message="active")

        printed = self.cli_ok(coordinator, "stop", DEPLOY_MODEL)
        self.assertIn("  stopped", printed)
        self.assertNotIn("  serving", printed)
        self.assertNotIn(alias, self.model_ids(coordinator))
        self.assertIn("Stopped.", self.cli_ok(coordinator, "stop", DEPLOY_MODEL))

        self.cli_fails(
            coordinator,
            "deploy",
            "No-Such-Model",
            "--nodes",
            "node-b",
            "--ctx-size",
            "512",
            message="No-Such-Model",
        )

    def rpc_pid(self, worker):
        pid_file = os.path.join(worker.root, "cache", "cluster", "rpc-server.pid")
        with open(pid_file, encoding="utf-8") as f:
            return int(f.readline())

    def chat(self, coordinator, max_tokens=8, timeout=120, stream=False):
        return requests.post(
            coordinator.url("/api/v1/chat/completions"),
            json={
                "model": "cluster.e2e",
                "messages": [{"role": "user", "content": "Once upon a time"}],
                "max_tokens": max_tokens,
                "stream": stream,
            },
            timeout=timeout,
            stream=stream,
        )

    def assert_failed_cleanly(self, coordinator, cause):
        status = self.wait_deployment(coordinator, ("failed",), timeout=30)
        self.assertIn(cause, status["error"])
        self.assertNotIn("cluster.e2e", self.model_ids(coordinator))
        started = time.time()
        r = self.chat(coordinator, timeout=30)
        self.assertNotEqual(r.status_code, 200, r.text)
        self.assertLess(time.time() - started, 10)
        health = coordinator.get("/api/v1/health").json()
        self.assertEqual(health["all_models_loaded"], [], "the head is still loaded")
        return status

    def test_killed_worker_fails_the_deployment(self):
        coordinator, worker = self.start_cluster()
        self.deploy_and_serve(coordinator)
        rpc_pid = self.rpc_pid(worker)
        self.assertTrue(process_alive(rpc_pid))

        worker.proc.kill()
        worker.proc.wait(timeout=EXIT_TIMEOUT)
        self.wait_for(
            lambda: not process_alive(rpc_pid),
            message="the RPC server to exit with its worker",
        )
        status = self.assert_failed_cleanly(coordinator, "went offline")
        self.assertEqual(status["nodes"][0]["state"], "cleanup_pending")
        self.assertEqual(self.delete(coordinator).status_code, 202)

    def test_exited_rpc_server_fails_the_deployment(self):
        coordinator, worker = self.start_cluster()
        self.deploy_and_serve(coordinator)
        os.kill(self.rpc_pid(worker), signal.SIGTERM)
        status = self.assert_failed_cleanly(coordinator, "exited")
        self.assertEqual(status["nodes"][0]["state"], "stopped")
        self.assertIsNone(worker.proc.poll(), "the worker keeps running")

    @unittest.skipUnless(os.name == "posix", "needs SIGSTOP")
    def test_frozen_worker_does_not_hang_requests(self):
        # A frozen worker keeps its sockets open, like a machine that lost power
        # or network: the head's request waits on it with no disconnect.
        coordinator, worker = self.start_cluster()
        self.deploy_and_serve(coordinator)
        frozen = [worker.proc.pid, self.rpc_pid(worker)]
        for pid in frozen:
            os.kill(pid, signal.SIGSTOP)
        try:
            outcome = {}

            def request():
                started = time.time()
                try:
                    outcome["status"] = self.chat(
                        coordinator, max_tokens=64
                    ).status_code
                except requests.RequestException as e:
                    outcome["error"] = str(e)
                outcome["seconds"] = time.time() - started

            caller = threading.Thread(target=request)
            caller.start()
            self.wait_deployment(coordinator, ("failed",), timeout=30)
            caller.join(timeout=60)
            self.assertFalse(
                caller.is_alive(), "the request still hangs after the failure"
            )
            self.assertNotEqual(outcome.get("status"), 200, outcome)
            self.assertLess(outcome["seconds"], 20, outcome)
        finally:
            for pid in frozen:
                os.kill(pid, signal.SIGCONT)

    def test_cancelled_request_leaves_the_deployment_serving(self):
        coordinator, _ = self.start_cluster()
        self.deploy_and_serve(coordinator)
        r = self.chat(coordinator, max_tokens=256, stream=True)
        self.assertEqual(r.status_code, 200)
        next(r.iter_lines())
        r.close()
        time.sleep(2)
        self.assertEqual(self.deployment(coordinator)["state"], "serving")
        r = self.chat(coordinator)
        self.assertEqual(r.status_code, 200, r.text)


@unittest.skipUnless(
    os.name == "posix", "Windows ties children to lemond with a job object"
)
class ChildSupervisorTests(unittest.TestCase):
    """lemond --supervise-child, which stops the RPC server when lemond exits on
    platforms without a parent-death signal (macOS)."""

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="lemonade-supervisor-")
        self.pid_file = os.path.join(self.tmp, "child.pid")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def supervise(self, *program):
        return [
            find_lemond_binary(),
            "--supervise-child",
            "--pid-file",
            self.pid_file,
            "--",
            *program,
        ]

    def child_pid(self):
        deadline = time.time() + 10
        while time.time() < deadline:
            if os.path.exists(self.pid_file):
                with open(self.pid_file, encoding="utf-8") as f:
                    first = f.readline().strip()
                if first:
                    return int(first)
            time.sleep(0.05)
        self.fail("the supervisor did not write its pid file")

    def wait_gone(self, pid, timeout=10):
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return True
            time.sleep(0.05)
        return False

    def test_passes_the_exit_code_on(self):
        result = subprocess.run(
            self.supervise("sh", "-c", "exit 3"), timeout=EXIT_TIMEOUT, check=False
        )
        self.assertEqual(result.returncode, 3)

    def test_unknown_program_exits_127(self):
        result = subprocess.run(
            self.supervise("/nonexistent/program"),
            capture_output=True,
            timeout=EXIT_TIMEOUT,
            check=False,
        )
        self.assertEqual(result.returncode, 127)

    def test_sigterm_stops_the_child(self):
        supervisor = subprocess.Popen(self.supervise("sleep", "300"))
        child = self.child_pid()
        supervisor.terminate()
        supervisor.wait(timeout=EXIT_TIMEOUT)
        self.assertTrue(self.wait_gone(child), "the child outlived its supervisor")
        self.assertFalse(os.path.exists(self.pid_file))

    def test_parent_death_stops_the_child(self):
        # A shell stands in for lemond. Killing it with SIGKILL gives the
        # supervisor no signal, so it must notice that its parent changed.
        command = " ".join(f"'{part}'" for part in self.supervise("sleep", "300"))
        parent = subprocess.Popen(["sh", "-c", f"{command} & wait"])
        child = self.child_pid()
        parent.kill()
        parent.wait(timeout=EXIT_TIMEOUT)
        self.assertTrue(self.wait_gone(child), "the child outlived lemond")


def parse_args():
    global _LEMOND_BINARY, _CLI_BINARY
    parser = argparse.ArgumentParser(description="Cluster mode tests")
    parser.add_argument("--lemond-binary", type=str, default=None)
    parser.add_argument(
        "--cli-binary",
        type=str,
        default=None,
        help="lemonade CLI (default: next to the lemond binary)",
    )
    args, unknown = parser.parse_known_args()
    _LEMOND_BINARY = args.lemond_binary
    _CLI_BINARY = args.cli_binary
    return unknown


if __name__ == "__main__":
    remaining = parse_args()
    sys.argv = [sys.argv[0]] + remaining
    unittest.main(verbosity=2)
