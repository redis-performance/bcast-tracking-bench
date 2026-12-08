#!/usr/bin/env python3
"""Real Redis/TLS tests. Build tests/Dockerfile.redis first; no public services used."""
import json
import os
from pathlib import Path
import queue
import socket
import subprocess
import tempfile
import threading
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
IMAGE = os.environ.get("BCAST_TEST_IMAGE", "bcast-tracking-tls-test:local")
BINARY = ROOT / "target/debug/bcast-listener"
RUN = "bcast-tls-" + uuid.uuid4().hex[:12]
RESOURCES = []
RESULTS = {}


def run(*args, **kwargs):
    return subprocess.check_output(args, text=True, **kwargs).strip()


def docker(*args):
    return run("docker", *args)


class Helper:
    def __init__(self):
        self.process = subprocess.Popen([str(BINARY)], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=subprocess.PIPE, text=True, cwd=ROOT)
        self.lines = queue.Queue()
        self.errors = []
        def reader():
            for line in self.process.stdout:
                self.lines.put(line)
        def errors():
            self.errors.extend(self.process.stderr)
        threading.Thread(target=reader, daemon=True).start()
        threading.Thread(target=errors, daemon=True).start()

    def command(self, value, status="ok"):
        self.process.stdin.write(json.dumps(value) + "\n")
        self.process.stdin.flush()
        try:
            line = self.lines.get(timeout=30)
        except queue.Empty:
            raise AssertionError(f"helper timeout: {self.errors}")
        response = json.loads(line)
        assert response["status"] == status, response
        return response

    def close(self):
        if self.process.poll() is None:
            try:
                self.command({"command": "shutdown"})
                self.process.wait(timeout=10)
                assert self.process.returncode == 0
            finally:
                self.process.kill()
                self.process.wait()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def wait_for(helper, predicate):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        response = helper.command({"command": "stats"})
        if predicate(response):
            return response
        time.sleep(0.05)
    raise AssertionError(response)


def redis(endpoint, *args):
    return docker("exec", endpoint["name"], "redis-cli", "-p", str(endpoint["port"]), *args)


SERVER_INDEX = 0


def server(name, groups, protocols="TLSv1.3"):
    global SERVER_INDEX
    port = 6379 + SERVER_INDEX * 2
    SERVER_INDEX += 1
    docker("exec", RUN, "redis-server", "--bind", "0.0.0.0", "--protected-mode", "no",
           "--daemonize", "yes", "--logfile", f"/tmp/{name}.log", "--dir", "/tmp",
           "--save", "", "--appendonly", "no", "--port", str(port), "--tls-port", str(port + 1),
           "--tls-cert-file", "/tmp/certs/server.crt", "--tls-key-file", "/tmp/certs/server.key",
           "--tls-ca-cert-file", "/tmp/certs/ca.crt", "--tls-auth-clients", "no",
           "--tls-protocols", protocols, "--tls-groups", groups,
           "--tls-ciphersuites", "TLS_AES_128_GCM_SHA256")
    endpoint = {"name": RUN, "port": port}
    for _ in range(100):
        try:
            if redis(endpoint, "ping") == "PONG":
                break
        except subprocess.CalledProcessError:
            pass
        time.sleep(0.05)
    else:
        raise AssertionError(docker("exec", RUN, "cat", f"/tmp/{name}.log"))
    actual = redis(endpoint, "--raw", "config", "get", "tls-groups")
    assert actual.splitlines() == ["tls-groups", groups], actual
    endpoint["plain"] = docker("port", RUN, f"{port}/tcp").rsplit(":", 1)[1]
    endpoint["tls"] = docker("port", RUN, f"{port + 1}/tcp").rsplit(":", 1)[1]
    return endpoint


def setup(server, ca, group=None, **extra):
    tls = {"cacert": str(ca), "provider": "aws-lc-rs"}
    if group:
        tls.update(protocols="TLSv1.3", groups=group, ciphersuites="TLS_AES_128_GCM_SHA256",
                   session_resumption="disabled")
    command = dict(command="setup", redis_url=f"rediss://localhost:{server['tls']}/0",
                   listener_count=2, tracking_prefix="bench:", tls=tls, reconnect_attempts=5,
                   print_percentiles=[50, 99, 99.9, 100], connection_timeout_ms=2000)
    command.update(extra)
    return command


def handshakes(response):
    return response["tls"]["measurements"]["handshakes"]


def set_key(server, key="bench:key"):
    assert redis(server, "SET", key, uuid.uuid4().hex) == "OK"


def assert_delivery(helper, server):
    before = helper.command({"command": "stats"})["invalidations_drained"]
    set_key(server)
    return wait_for(helper, lambda r: r["invalidations_drained"] >= before + 2)


def tests(ca, wrong_ca):
    classical = server("classical", "X25519")
    hybrid = server("hybrid", "X25519MLKEM768")
    ordinary = server("ordinary", "X25519:X25519MLKEM768", "TLSv1.2 TLSv1.3")
    RESULTS["environment"] = {
        "redis": docker("exec", classical["name"], "redis-server", "--version"),
        "openssl": docker("exec", classical["name"], "openssl", "version"),
        "revision": docker("exec", classical["name"], "cat", "/tmp/redis-source-revision"),
        "verified_server_policies": {
            name: redis(endpoint, "--raw", "CONFIG", "GET", "tls-groups", "tls-protocols", "tls-ciphersuites")
            for name, endpoint in [("classical", classical), ("hybrid", hybrid), ("ordinary", ordinary)]
        },
        "certificate": docker("exec", classical["name"], "openssl", "x509", "-in", "/tmp/certs/server.crt", "-noout", "-fingerprint", "-sha256"),
    }
    for endpoint, group in [(classical, "X25519"), (hybrid, "X25519MLKEM768")]:
        with Helper() as helper:
            response = helper.command(setup(endpoint, ca, group, acl_user_patterns=["bench:*"]))
            hs = handshakes(response)
            assert hs["started"] == hs["full"] == hs["latency"]["observations"] == 3, hs
            assert hs["resumed"] == hs["failed"] == 0, hs
            assert hs["latency"]["max_us"] > 0
            assert hs["latency"]["percentiles_us"]["99"] is None
            negotiated = response["tls"]["measurements"]["negotiated"]
            assert {row["role"] for row in negotiated} == {"admin", "listener"}
            assert all(row["group"] == group and row["protocol"] == "TLSv1_3"
                       and row["cipher_suite"] == "TLS13_AES_128_GCM_SHA256" for row in negotiated), negotiated
            assert all(row["certificate"]["public_key_algorithm_oid"] == "1.2.840.113549.1.1.1" for row in negotiated)
            assert_delivery(helper, endpoint)
            before = helper.command({"command": "stats"})["invalidations_drained"]
            set_key(endpoint, "outside:prefix")
            time.sleep(0.2)
            assert helper.command({"command": "stats"})["invalidations_drained"] == before
            response = helper.command({"command": "reconnect", "cycles": 3, "concurrency": 2})
            hs = handshakes(response)
            assert hs["started"] == hs["full"] == 9, hs
            assert hs["repeat_attempts"] == hs["reconnect_latency"]["observations"] == 6, hs
            assert response["connection_storm"]["tls_attempts"] == 6
            assert_delivery(helper, endpoint)
            # Drop only the listeners; recovery must register tracking again.
            assert int(redis(endpoint, "CLIENT", "KILL", "USER", "bcast_user_0")) == 2
            response = wait_for(helper, lambda r: r["tracking_registrations"] >= 10)
            assert_delivery(helper, endpoint)
            hs = handshakes(response)
            assert hs["full"] == 11 and hs["resumed"] == 0, hs
            assert sum(row["full"] for row in hs["intervals"]["seconds"]) == hs["full"]
            assert sum(row["repeat_attempts"] for row in hs["intervals"]["seconds"]) == hs["repeat_attempts"]
            RESULTS[group] = response

    with Helper() as helper:
        response = helper.command(setup(classical, ca, None))
        assert handshakes(response)["full"] + handshakes(response)["resumed"] == 2
        assert_delivery(helper, classical)
        RESULTS["ordinary_tls"] = response

    with Helper() as helper:
        command = setup(ordinary, ca, None)
        command["tls"]["protocols"] = "TLSv1.2"
        response = helper.command(command)
        assert all(row["protocol"] == "TLSv1_2" for row in response["tls"]["measurements"]["negotiated"])
        assert_delivery(helper, ordinary)
        RESULTS["tls12"] = response

    with Helper() as helper:
        command = setup(classical, ca, "X25519")
        command["tls"]["session_resumption"] = "enabled"
        helper.command(command)
        response = helper.command({"command": "reconnect", "cycles": 3, "concurrency": 1})
        hs = handshakes(response)
        assert hs["resumed"] > 0, hs
        assert hs["full"] + hs["resumed"] == hs["latency"]["observations"] == 8
        RESULTS["resumption"] = response

    for name, endpoint, group, change in [
        ("classical_against_hybrid", hybrid, "X25519", {}),
        ("hybrid_against_classical", classical, "X25519MLKEM768", {}),
        ("wrong_ca", classical, "X25519", {"cacert": str(wrong_ca)}),
    ]:
        with Helper() as helper:
            command = setup(endpoint, ca, group)
            command["tls"].update(change)
            response = helper.command(command, "error")
            hs = handshakes(response)
            assert hs["started"] == hs["failed"] == 1, hs
            assert hs["full"] == hs["resumed"] == hs["latency"]["observations"] == 0
            assert response["tls"]["measurements"]["negotiated"] == []
            RESULTS[name] = response

    with Helper() as helper:
        command = setup(classical, ca, "X25519")
        command["redis_url"] = command["redis_url"].replace("localhost", "127.0.0.1")
        response = helper.command(command, "error")
        assert handshakes(response)["failed"] == 1
        RESULTS["hostname_mismatch"] = response

    for change in [{"groups": "unknown"}, {"provider": "ring"}, {"protocols": "TLSv1"},
                   {"ciphersuites": "typo"}, {"session_resumption": "typo"}, {"cacert": "/missing/ca"}]:
        with Helper() as helper:
            command = setup(classical, ca, "X25519")
            command["tls"].update(change)
            response = helper.command(command, "error")
            assert response["tls"] is None, response

    with Helper() as helper:
        response = helper.command(dict(command="setup", redis_url=f"redis://127.0.0.1:{classical['plain']}/0",
                                       listener_count=2, tracking_prefix="bench:"))
        assert response["tls"]["enabled"] is False
        assert handshakes(response)["started"] == 0
        assert_delivery(helper, classical)
        RESULTS["plaintext"] = response

    with Helper() as helper:
        command = setup(classical, ca, "X25519")
        command["redis_url"] = f"rediss://nonexistent_test_user:incorrect@localhost:{classical['tls']}/0"
        response = helper.command(command, "error")
        assert handshakes(response)["full"] == 1 and handshakes(response)["failed"] == 0
        assert response["initial_connection_failures_by_stage"]["redis_initialization_or_tracking"] == 1
        assert "incorrect" not in json.dumps(response)
        RESULTS["redis_auth_failure"] = response

    with Helper() as helper:
        command = setup(classical, wrong_ca, "X25519")
        rejected = helper.command(command, "error")
        assert rejected["initial_connection_failures_by_stage"]["tls_handshake"] == 1
        response = helper.command(setup(classical, ca, "X25519"))
        assert handshakes(response)["full"] == 2 and handshakes(response)["failed"] == 0
        assert_delivery(helper, classical)
        RESULTS["retry_failed_setup"] = response

    with socket.socket() as refused:
        refused.bind(("127.0.0.1", 0))
        with Helper() as helper:
            command = setup(classical, ca, "X25519")
            command["redis_url"] = f"rediss://localhost:{refused.getsockname()[1]}/0"
            response = helper.command(command, "error")
            assert handshakes(response)["started"] == handshakes(response)["failed"] == 0
            assert response["initial_connection_failures_by_stage"]["dns_tcp_or_pre_tls"] == 1
            RESULTS["tcp_refusal"] = response

    with socket.socket() as stalled:
        stalled.bind(("127.0.0.1", 0))
        stalled.listen()
        accepted = []
        def accept():
            connection, _ = stalled.accept()
            accepted.append(connection)
        thread = threading.Thread(target=accept, daemon=True)
        thread.start()
        try:
            with Helper() as helper:
                command = setup(classical, ca, "X25519", connection_timeout_ms=200)
                command["redis_url"] = f"rediss://localhost:{stalled.getsockname()[1]}/0"
                response = helper.command(command, "error")
                hs = handshakes(response)
                assert hs["started"] == hs["cancelled"] == 1, hs
                assert hs["failed"] == hs["full"] == hs["in_progress"] == 0, hs
                assert response["initial_connection_failures_by_stage"]["tls_handshake"] == 1
                RESULTS["handshake_timeout"] = response
        finally:
            thread.join(timeout=1)
            for connection in accepted:
                connection.close()

    # Manual interface uses exactly the same policy and measurements.
    output = run(str(BINARY), "manual", "--redis-url", f"rediss://localhost:{hybrid['tls']}/0",
                 "--listener-count", "1", "--cacert", str(ca), "--tls-provider", "aws-lc-rs",
                 "--tls-protocols", "TLSv1.3", "--tls-groups", "X25519MLKEM768",
                 "--tls-ciphersuites", "TLS_AES_128_GCM_SHA256", "--tls-session-resumption", "disabled",
                 "--reconnect-cycles", "2", "--print-percentiles", "50,99,100")
    lines = [json.loads(line) for line in output.splitlines()]
    assert len(lines) == 3 and handshakes(lines[-1])["full"] == 3, lines
    RESULTS["manual"] = lines[-1]


def main():
    ports = [arg for port in range(6379, 6385) for arg in ["-p", f"127.0.0.1::{port}"]]
    docker("run", "-d", "--name", RUN, "--read-only", "--tmpfs", "/tmp:exec,size=1g",
           "--env", "PATH=/tmp/redis/src:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
           *ports, IMAGE, "sh", "-c", "sleep 3600")
    RESOURCES.append(RUN)
    try:
        archive = os.environ.get("BCAST_TEST_SOURCE_ARCHIVE")
        cached_build = os.environ.get("BCAST_TEST_BUILD_ARCHIVE")
        if cached_build and Path(cached_build).exists():
            subprocess.run(["docker", "exec", "-i", RUN, "tar", "-xz", "-C", "/tmp"], input=Path(cached_build).read_bytes(), check=True)
        elif archive:
            subprocess.run(["docker", "exec", "-i", RUN, "sh", "-c", "cat > /tmp/redis.tar.gz"], input=Path(archive).read_bytes(), check=True)
            subprocess.run(["docker", "exec", RUN, "sh", "-ec",
                "mkdir /tmp/redis; tar -xzf /tmp/redis.tar.gz --strip-components=1 -C /tmp/redis; "
                "make -C /tmp/redis -j2 BUILD_TLS=yes MALLOC=libc OPTIMIZATION=-O2 redis-server redis-cli > /tmp/build.log 2>&1 || { tail -60 /tmp/build.log; exit 1; }; "
                "echo 58954a2c900ad7456b1e65365e450a059faee9e4 > /tmp/redis-source-revision"], check=True)
        else:
            docker("exec", RUN, "cp", "/redis-source-revision", "/tmp/redis-source-revision")
        if cached_build and not Path(cached_build).exists():
            Path(cached_build).write_bytes(subprocess.check_output(["docker", "exec", RUN, "tar", "-cz", "-C", "/tmp", "redis/src/redis-server", "redis/src/redis-cli", "redis-source-revision"]))
        docker("exec", RUN, "sh", "-ec", """
            mkdir /tmp/certs
            cd /tmp/certs
            openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=bcast-test-ca -keyout ca.key -out ca.crt 2>/dev/null
            openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=wrong-ca -keyout wrong.key -out wrong.crt 2>/dev/null
            openssl req -newkey rsa:2048 -nodes -subj /CN=localhost -keyout server.key -out server.csr 2>/dev/null
            printf 'subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n' > extensions
            openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 2 -extfile extensions -out server.crt 2>/dev/null
            chmod 644 server.key
        """)
        with tempfile.TemporaryDirectory(prefix="tls-test-", dir=ROOT / "target") as directory:
            ca = Path(directory) / "ca.crt"
            wrong_ca = Path(directory) / "wrong.crt"
            ca.write_text(docker("exec", RUN, "cat", "/tmp/certs/ca.crt") + "\n")
            wrong_ca.write_text(docker("exec", RUN, "cat", "/tmp/certs/wrong.crt") + "\n")
            tests(ca, wrong_ca)
        path = ROOT / "target/tls-integration-results.json"
        path.write_text(json.dumps(RESULTS, indent=2) + "\n")
        print(f"PASS: {len(RESULTS) - 1} integration scenarios; evidence: {path}")
        print(json.dumps(RESULTS["environment"], indent=2))
    finally:
        for name in reversed(RESOURCES):
            subprocess.run(["docker", "rm", "-f", name], stdout=subprocess.DEVNULL, check=False)


if __name__ == "__main__":
    main()
