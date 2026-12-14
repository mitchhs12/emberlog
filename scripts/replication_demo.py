#!/usr/bin/env python3
"""Exercise mutual TLS, quorum changes and snapshot-only catch-up on loopback."""

import http.client
import json
import os
import secrets
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, closing
from pathlib import Path

from cluster_demo import BINARY, Cluster, batch, require


def certificates(directory, nodes, peers):
    """Create a throwaway CA and a different P-256 key for each peer."""
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=directory, check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=15)

    key = ("-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes")
    (directory / "ca.cnf").write_text(
        "[req]\ndistinguished_name=dn\nx509_extensions=ca\n[dn]\n[ca]\n"
        "basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n"
        "subjectKeyIdentifier=hash\n")
    openssl("req", "-x509", *key, "-config", "ca.cnf", "-sha256", "-days", "1",
            "-subj", "/CN=EmberLog demo CA", "-keyout", "ca.key", "-out", "ca.pem")
    for node in nodes:
        name = f"node-{node}.emberlog"
        ip = peers.get(node, "127.0.0.1").split(":")[0]
        (directory / "leaf.cnf").write_text(
            "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n"
            "extendedKeyUsage=clientAuth,serverAuth\nsubjectKeyIdentifier=hash\n"
            "authorityKeyIdentifier=keyid\n"
            f"subjectAltName=IP:{ip},DNS:{name}\n")
        openssl("req", *key, "-config", "ca.cnf", "-subj", f"/CN={name}",
                "-keyout", f"{node}.key", "-out", "leaf.csr")
        openssl("x509", "-req", "-in", "leaf.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
                "-days", "1", "-sha256", "-extfile", "leaf.cnf", "-set_serial", str(node),
                "-out", f"{node}.pem")


class Replicas(Cluster):
    def __init__(self, directory, peers=None):
        # Reserve peer ports while the base class allocates the client listeners.
        with ExitStack() as stack:
            self.peers = peers or {}
            if not self.peers:
                for node in range(1, 6):
                    sock = stack.enter_context(socket.socket())
                    sock.bind(("127.0.0.1", 0))
                    self.peers[node] = f"127.0.0.1:{sock.getsockname()[1]}"
            super().__init__(directory, 5)
        self.token = secrets.token_hex(32)
        (directory / "admin").write_text(self.token)
        certificates(directory, self.nodes + (99,), self.peers)

    def start(self, *nodes):
        env = {k: v for k, v in os.environ.items() if not k.startswith("EMBERLOG_")}
        env.update(TMPDIR=str(self.directory), NO_PROXY="127.0.0.1", no_proxy="127.0.0.1")
        for node in nodes:
            require(node not in self.children, f"node {node} already started")
            cmd = [BINARY, "cluster", "--node-id", str(node), "--cluster-id", self.cluster_id,
                   "--members", ",".join(self.peers.values()), "--initial-voters", "3",
                   "--peer-bind", self.peers[node], "--client-bind", self.members[node],
                   "--data-dir", self.directory / str(node),
                   "--tls-ca", self.directory / "ca.pem", "--tls-cert", self.directory / f"{node}.pem",
                   "--tls-key", self.directory / f"{node}.key", "--snapshot-logs", "16",
                   "--retain-logs", "2", "--admin-token-file", self.directory / "admin"]
            if node not in self.initialized:
                cmd.append("--init")
                self.initialized.add(node)
            with (self.directory / f"{node}.log").open("ab") as log:
                self.children[node] = subprocess.Popen(cmd, env=env, stdout=log,
                                                       stderr=subprocess.STDOUT)

    def peer_probe(self, target, client):
        context = ssl.create_default_context(cafile=str(self.directory / "ca.pem"))
        if client:
            context.load_cert_chain(str(self.directory / f"{client}.pem"),
                                    str(self.directory / f"{client}.key"))
        with closing(http.client.HTTPSConnection(self.peers[target], context=context,
                                                 timeout=4)) as conn:
            conn.request("GET", "/cluster/status")
            return conn.getresponse().status

    def check_tls(self):
        # Node 99 has a valid signature from the same CA, but no catalog entry.
        for client in (None, 99):
            try:
                self.peer_probe(1, client)
            except ssl.SSLCertVerificationError:
                raise  # A bad server certificate is not proof of client authentication.
            except (ssl.SSLError, ConnectionResetError, BrokenPipeError,
                    http.client.RemoteDisconnected):
                pass
            else:
                raise RuntimeError(f"unauthorized client {client} reached peer HTTP")
        require(self.peer_probe(1, 2) == 404, "peer listener must not serve client routes")

    def admin(self, node, action, payload, *, token=None, allowed=(200, 202)):
        headers = {"Content-Type": "application/json"}
        if token != "":
            headers["Authorization"] = "Bearer " + (self.token if token is None else token)
        with closing(http.client.HTTPConnection(self.members[node], timeout=30)) as conn:
            conn.request("POST", f"/cluster/{action}", json.dumps(payload), headers)
            response = conn.getresponse()
            require(response.status in allowed, f"{action} returned {response.status}, "
                    f"expected one of {allowed}")
            return response.status

    def wait_for(self, node, predicate, event):
        deadline = time.monotonic() + 30
        state = None
        while time.monotonic() < deadline:
            child = self.children[node]
            require(child.poll() is None, f"node {node} exited with {child.returncode}")
            try:
                _, state = self.request(node, "/cluster/status", timeout=1)
                if state and state["id"] == node and predicate(state):
                    return state
            except (OSError, http.client.HTTPException):
                pass
            time.sleep(0.05)
        raise RuntimeError(f"node {node} did not reach {event}: {state}")

    def settled(self, voters):
        for node in self.children:
            self.wait_for(node, lambda s: not s["joint"] and set(s["voters"]) == set(voters),
                          f"stable voters {voters}")
        leader = self.converge(caught_up=True)
        require(self.verify(leader["id"]) == len(self.expected), "unexpected extra records")
        return leader

    def large_batch(self, leader):
        # Require several snapshot RPC chunks while staying below HTTP body/query limits.
        records = batch("large", 16)
        for row in records:
            row["line"] += "x" * (32 * 1024)
        status, ack = self.request(leader, "/v1/records", records, timeout=15)
        require(status == 201 and ack["durability"] == "quorum"
                and ack["accepted"] == len(ack["positions"]) == len(records),
                "large batch was not durably acknowledged")
        for row, position in zip(records, ack["positions"]):
            self.expected[row["line"]] = {**row, **position}

    def exercise(self):
        original = (1, 2, 3)
        self.start(*original)
        leader = self.converge()["id"]
        self.check_tls()
        for invalid in ("", secrets.token_hex(32)):
            self.admin(leader, "snapshot", {}, token=invalid, allowed=(401,))
        self.admin(leader, "learners", {"id": 99}, allowed=(400,))
        self.admin(leader, "membership", {"voters": [1, 1, 2]}, allowed=(400,))
        self.admin(leader, "membership", {"voters": self.nodes}, allowed=(409,))
        self.admin(leader, "retire", {"id": leader}, allowed=(409,))
        self.append(leader, "initial")
        self.settled(original)

        print("Catching up two learners over mutual TLS", file=sys.stderr)
        for learner in (4, 5):
            self.start(learner)
            self.wait_for(learner, lambda _: True, "listener ready")
            self.admin(leader, "learners", {"id": learner})
            state = self.settled(original)
            require(learner in state["learners"], f"node {learner} is not a learner")
        # A stopped learner still has a matching log index on an idle cluster.
        self.crash(5)
        self.admin(leader, "membership", {"voters": self.nodes}, allowed=(409,))
        self.start(5)
        leader = self.settled(original)["id"]
        self.admin(leader, "membership", {"voters": self.nodes})
        leader = self.settled(self.nodes)["id"]
        self.append(leader, "five-voters")
        self.settled(self.nodes)

        lagging = 5 if leader != 5 else 4
        stopped = self.request(lagging, "/cluster/status")[1]["last_log"]
        self.crash(lagging)
        print(f"Compacting beyond offline voter {lagging} at index {stopped}", file=sys.stderr)
        self.large_batch(leader)
        for i in range(5):
            self.append(leader, f"gap-{i}")
        self.verify(leader)
        self.admin(leader, "snapshot", {})
        source = self.wait_for(leader, lambda s: (s["purged"] or 0) > stopped,
                               "purge beyond offline replica")
        self.append(leader, "suffix")
        self.verify(leader)
        self.start(lagging)
        restored = self.wait_for(lagging, lambda s: (s["snapshot"] or 0) > stopped,
                                 "installation of a newer snapshot")
        require(self.settled(self.nodes)["id"] == leader, "leader changed during transfer")

        # Keep the recovered voter in a group that differs from the bootstrap set.
        final = sorted({leader, lagging, next(n for n in self.nodes if n not in (leader, lagging))})
        self.admin(leader, "membership", {"voters": final})
        changed = self.settled(final)
        require(set(changed["learners"]) == set(self.nodes) - set(final), "lost demoted learners")
        self.admin(changed["id"], "membership", {"voters": final})  # Idempotent retry.
        # Retire one demoted learner, then admit the same persistent identity.
        retired = changed["learners"][0]
        self.admin(changed["id"], "retire", {"id": retired})
        self.wait_for(changed["id"], lambda s: retired not in s["learners"], "learner removal")
        self.admin(changed["id"], "learners", {"id": retired})
        self.settled(final)
        self.append(changed["id"], "three-voters")
        before = self.settled(final)
        print("Restarting all five processes from compacted journals", file=sys.stderr)
        self.crash(*self.nodes)
        self.start(*self.nodes)
        after = self.settled(final)
        require(after["partitions"] == before["partitions"], "offsets changed on restart")
        self.append(after["id"], "post-restart")
        ready = self.settled(final)
        return {"voter_history": [original, self.nodes, final],
                "rejected_clients": ["no_certificate", "unknown_peer_id"],
                "missing_and_wrong_token_rejected": True, "premature_promotion_rejected": True,
                "offline_promotion_rejected": True,
                "retired_and_rejoined": retired, "offline_node": lagging, "offline_last_log": stopped,
                "leader_purged": source["purged"], "installed_snapshot": restored["snapshot"],
                "restart_offsets": after["partitions"], "final_offsets": ready["partitions"],
                "verified_records": len(self.expected)}


def main(factory=Replicas):
    signal.signal(signal.SIGTERM, lambda signum, _frame: sys.exit(128 + signum))
    with tempfile.TemporaryDirectory(prefix="emberlog-replication-") as work:
        cluster = factory(Path(work))
        try:
            result = cluster.exercise()
        except Exception:
            for log in cluster.directory.glob("*.log"):
                print(log.name, log.read_bytes()[-1500:].decode(errors="replace"), file=sys.stderr)
            raise
        finally:
            for child in cluster.children.values():
                child.kill()
                child.wait(timeout=5)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
