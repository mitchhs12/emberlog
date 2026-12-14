#!/usr/bin/env python3
"""Optional isolated Linux test. Requires unprivileged user namespaces,
Python 3.12+, iproute2, OpenSSL and a prebuilt cluster binary.

Run on a disposable Linux runner as a non-root user from the repository root.

    unshare --user --map-root-user --net --pid --fork --mount-proc --kill-child \
        python3 -B scripts/peer_namespaces.py

The controller and its five hosts have no uplink. Nothing on the host needs
a route, an address, a namespace mount or a firewall change.
"""

import errno
import os
import socket
import subprocess
import sys
from contextlib import ExitStack, contextmanager
from pathlib import Path

from replication_demo import Replicas, main, require


def isolated_network(stack):
    # Refuse a host root shell, a shared PID namespace or any existing NIC.
    if sys.platform != "linux" or not hasattr(os, "setns") or not hasattr(os, "unshare"):
        raise SystemExit("Requires Linux and Python 3.12+")
    mapping = Path("/proc/self/uid_map").read_text().split()
    if not (os.getpid() == 1 and os.getuid() == 0 and len(mapping) == 3
            and mapping[0] == "0" and mapping[1] != "0" and mapping[2] == "1"
            and [name for _, name in socket.if_nameindex()] == ["lo"]):
        raise SystemExit("Use the isolated unshare command in this script's docstring")

    def ip(*args):
        subprocess.run(["ip", *args], check=True, timeout=5)

    def pin():
        fd = os.open("/proc/self/ns/net", os.O_RDONLY)
        stack.callback(os.close, fd)
        return fd

    ip("link", "set", "lo", "up")
    ip("link", "add", "fabric", "type", "bridge")
    ip("link", "set", "fabric", "up")
    spaces = {0: pin()}
    # iproute2 can move a veth endpoint to a namespace identified by PID.
    # Keep one process in the controller while this thread configures hosts.
    controller = stack.enter_context(subprocess.Popen(["sleep", "infinity"]))
    stack.callback(controller.kill)
    for node in range(1, 6):
        port = f"veth{node}"
        os.unshare(os.CLONE_NEWNET)
        try:
            spaces[node] = pin()
            ip("link", "add", "eth0", "type", "veth", "peer", "name", port,
               "netns", str(controller.pid))
            ip("addr", "add", f"10.80.0.{node}/24", "dev", "eth0")
            ip("link", "set", "lo", "up")
            ip("link", "set", "eth0", "up")
        finally:
            os.setns(spaces[0], os.CLONE_NEWNET)
        ip("link", "set", port, "master", "fabric")
        ip("link", "set", port, "up")
    return spaces


class Hosts(Replicas):
    def __init__(self, directory, spaces):
        self.spaces = spaces
        super().__init__(directory, {n: f"10.80.0.{n}:4100" for n in range(1, 6)})
        self.members = {n: "127.0.0.1:3100" for n in self.nodes}

    @contextmanager
    def inside(self, node):
        os.setns(self.spaces[node], os.CLONE_NEWNET)
        try:
            yield
        finally:
            os.setns(self.spaces[0], os.CLONE_NEWNET)

    def start(self, *nodes):
        for node in nodes:
            with self.inside(node):
                super().start(node)

    def request(self, node, *args, **kwargs):
        with self.inside(node):
            return super().request(node, *args, **kwargs)

    def admin(self, node, *args, **kwargs):
        with self.inside(node):
            return super().admin(node, *args, **kwargs)

    def check_tls(self):
        with self.inside(2):
            super().check_tls()

    def exercise(self):
        result = super().exercise()
        for node in self.nodes:
            with self.inside(node % 5 + 1), socket.socket() as probe:
                probe.settimeout(3)
                code = probe.connect_ex((f"10.80.0.{node}", 3100))
                require(code == errno.ECONNREFUSED, f"unexpected client port result on {node}: {code}")
        return dict(result, isolated_hosts=5, remote_client_ports_refused=5)


if __name__ == "__main__":
    # The shared harness reaps owned voters before descriptors are closed.
    # With no persistent namespace names, kernel cleanup also covers SIGKILL.
    with ExitStack() as resources:
        namespaces = isolated_network(resources)
        main(lambda directory: Hosts(directory, namespaces))
