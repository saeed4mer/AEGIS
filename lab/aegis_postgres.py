"""Control a dedicated, portable PostgreSQL cluster for the local M2 lab."""

import argparse
import csv
import json
import os
from pathlib import Path
from secrets import token_urlsafe
import socket
from subprocess import DEVNULL, STDOUT, run
from uuid import uuid4

from aegis.m2.source import ROLES, Source


class LocalPostgres:
    def __init__(self, bin_dir, root):
        self.bin_dir = Path(bin_dir).resolve(strict=True)
        self.root = Path(root).resolve()
        self.data = self.root / "data"
        self.credentials = self.root / "credentials.json"
        self.marker = self.root / ".aegis-m2-cluster"

    def _command(self, name, *args, check=True):
        executable = self.bin_dir / (name + (".exe" if os.name == "nt" else ""))
        # Windows descendants can retain inherited pipe handles after pg_ctl exits.
        with (self.root / "control.log").open("w+", encoding="utf-8", errors="replace") as output:
            # initdb launches postgres -V under a restricted Windows token. Keep the
            # child cwd outside the private cluster. Data, password and log paths are absolute.
            result = run([executable, *(str(arg) for arg in args)], cwd=self.bin_dir, stdin=DEVNULL,
                         stdout=output, stderr=STDOUT, timeout=45)
            output.seek(0)
            result.stdout = output.read()
        if check and result.returncode:
            raise RuntimeError(f"{name} failed ({result.returncode}):\n{result.stdout}")
        return result

    def initialize(self, port=None):
        # Binding briefly to port zero asks the OS for a free test port.
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", port or 0))
            port = probe.getsockname()[1]
        self.root.mkdir(mode=0o700)
        if os.name == "nt":
            # An elevated process can create a directory owned by Administrators.
            # PostgreSQL drops that group from its token. Grant this user access
            # to the private directory and the files created inside it.
            identity = run(["whoami.exe", "/user", "/fo", "csv", "/nh"],
                           capture_output=True, text=True, check=True, timeout=10)
            _, sid = next(csv.reader(identity.stdout.splitlines()))
            run(["icacls.exe", str(self.root), "/grant", f"*{sid}:(OI)(CI)M"],
                stdout=DEVNULL, check=True, timeout=10)
        passwords = {role: token_urlsafe(32) for role in ROLES}
        self._save_credentials(self.credentials, port, passwords)
        for account in ("writer", "auditor", "reader"):
            role = f"aegis_{account}"
            path = self.root / "access" / account / "credentials.json"
            path.parent.mkdir(mode=0o700, parents=True)
            self._save_credentials(path, port, {role: passwords[role]})
        initial_password = self.root / ".bootstrap-password"
        try:
            initial_password.write_text(passwords["aegis_admin"] + "\n", encoding="ascii")
            initial_password.chmod(0o600)
            self._command("initdb", "-D", self.data, "-U", "aegis_admin", "--auth=scram-sha-256",
                          "--locale=C", "--encoding=UTF8", "--pwfile", initial_password, "--no-instructions")
        finally:
            initial_password.unlink(missing_ok=True)
        with (self.data / "postgresql.conf").open("a", encoding="ascii") as conf:
            conf.write(f"\nlisten_addresses = '127.0.0.1'\nport = {port}\n"
                       "unix_socket_directories = ''\nmax_connections = 12\nshared_buffers = '32MB'\n"
                       "work_mem = '2MB'\nmaintenance_work_mem = '32MB'\ntimezone = 'UTC'\n")
        (self.data / "pg_hba.conf").write_text(
            "host postgres aegis_admin 127.0.0.1/32 scram-sha-256\n"
            "host aegis_m2 all 127.0.0.1/32 scram-sha-256\n", encoding="ascii")
        self.marker.touch()
        try:
            self.start()
            self.source().install(uuid4())
        except Exception:
            self.stop()
            raise

    def source(self):
        return Source.from_credentials(self.credentials)

    def start(self):
        self._require_cluster()
        self._command("pg_ctl", "start", "-D", self.data, "-l", self.root / "postgres.log", "-w", "-t", 25)

    def running(self):
        self._require_cluster()
        result = self._command("pg_ctl", "status", "-D", self.data, check=False)
        if result.returncode not in (0, 3):
            raise RuntimeError(f"pg_ctl status failed ({result.returncode}): {result.stdout}")
        return result.returncode == 0

    def stop(self):
        if self.running():
            self._command("pg_ctl", "stop", "-D", self.data, "-m", "fast", "-w", "-t", 25)

    def _require_cluster(self):
        if not self.marker.is_file():
            raise ValueError(f"Expected a dedicated AEGIS cluster at {self.root}")

    @staticmethod
    def _save_credentials(path, port, passwords):
        path.touch(mode=0o600, exist_ok=False)
        path.write_text(json.dumps({"port": port, "passwords": passwords}), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("init", "start", "stop", "status"))
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--cluster", type=Path, required=True)
    parser.add_argument("--port", type=int, default=55432)
    args = parser.parse_args()
    lab = LocalPostgres(args.pg_bin, args.cluster)
    if args.operation == "init":
        lab.initialize(args.port)
    elif args.operation == "start":
        lab.start()
    elif args.operation == "stop":
        lab.stop()
    print("PostgreSQL running" if lab.running() else "PostgreSQL stopped")


if __name__ == "__main__":
    main()
