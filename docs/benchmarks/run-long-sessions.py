#!/usr/bin/env python3
"""Run the long-session probe on fresh local fixtures. Builds offline."""

import argparse
import contextlib
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import tempfile
import time


def local_ports():
    with socket.socket() as a, socket.socket() as b:
        for sock in [a, b]:
            sock.bind(("127.0.0.1", 0))
        return a.getsockname()[1], b.getsockname()[1]


def stop(process, sig=signal.SIGTERM):
    if process.poll() is None:
        process.send_signal(sig)
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=10)


@contextlib.contextmanager
def service(argv, env, cwd, logfile, port, sig=signal.SIGTERM):
    with logfile.open("wb") as log:
        process = subprocess.Popen(argv, cwd=cwd, env=env, stdout=log,
                                   stderr=subprocess.STDOUT, start_new_session=True)
        try:
            deadline = time.monotonic() + 25
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError(f"{argv[0]} exited; see {logfile}")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.3):
                        break
                except OSError:
                    time.sleep(0.1)
            else:
                raise RuntimeError(f"{argv[0]} did not listen; see {logfile}")
            yield
        finally:
            stop(process, sig)


def run(temporal, pg, logs, incremental=False):
    workspace = Path(__file__).resolve().parents[2]
    pg_port, temporal_port = local_ports()
    with tempfile.TemporaryDirectory(prefix="services-", dir=logs) as owned:
        data = Path(owned)
        env = {"PATH": os.defpath, "HOME": owned, "TMPDIR": owned,
               "LC_ALL": "C", "TZ": "UTC"}
        password = secrets.token_urlsafe(24)
        pw_file = data / "pg-password"
        pw_file.touch(mode=0o600)
        pw_file.write_text(password + "\n")
        cluster = data / "pg"
        with (logs / "initdb.log").open("wb") as log:
            subprocess.run([pg / "initdb", "--pgdata", cluster, "--username", "rusty_load",
                            "--auth-local=trust", "--auth-host=scram-sha-256", "--encoding=UTF8",
                            "--pwfile", pw_file], env=env, cwd=data, stdout=log,
                           stderr=subprocess.STDOUT, timeout=30, check=True)
        pw_file.unlink()
        with service([pg / "postgres", "-D", cluster, "-p", str(pg_port), "-h", "127.0.0.1",
                      "-k", data, "-c", "rusty_bot.disposable_load_probe=on"],
                     env, data, logs / "postgres.log", pg_port, signal.SIGINT):
            # Private Unix socket; TCP auth remains password-protected.
            subprocess.run([pg / "createdb", "-h", data, "-p", str(pg_port),
                            "-U", "rusty_load", "rusty_long_session"],
                           env=env, cwd=data, timeout=10, check=True)
            with service([temporal, "server", "start-dev", "--headless", "--ip", "127.0.0.1",
                          "--port", str(temporal_port)],
                         env, data, logs / "temporal.log", temporal_port):
                child_env = {k: v for k, v in os.environ.items()
                             if not k.startswith(("PG", "TEMPORAL", "RUSTY_LOAD_"))}
                child_env.update({"RUSTY_LOAD_TEMPORAL_ADDRESS": f"http://127.0.0.1:{temporal_port}",
                                  "RUSTY_LOAD_PG_URL": f"postgresql://rusty_load:{password}@127.0.0.1:{pg_port}/rusty_long_session"})
                if incremental:
                    child_env["RUSTY_LOAD_INCREMENTAL"] = "1"
                probe = ["cargo", "test", "--locked", "--offline", "-p", "rusty-bot-engine-temporal",
                         "--lib", "long_session_probe::local_long_session_load", "--", "--ignored",
                         "--exact", "--nocapture"]
                with (logs / "probe.log").open("wb") as output:
                    process = subprocess.Popen(probe, cwd=workspace, env=child_env,
                                               stdout=output, stderr=subprocess.STDOUT,
                                               start_new_session=True)
                    try:
                        status = process.wait(timeout=720)
                    finally:
                        if process.poll() is None:
                            # Stop both Cargo and its test child on abort.
                            os.killpg(process.pid, signal.SIGKILL)
                            process.wait(timeout=10)
                    if status:
                        raise RuntimeError(f"probe exited {status}; see {logs / 'probe.log'}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--temporal", required=True, type=Path, help="path to Temporal CLI")
    parser.add_argument("--postgres-bin", required=True, type=Path, help="pg_config --bindir")
    parser.add_argument("--logs", type=Path, help="new directory for retained logs")
    parser.add_argument("--incremental", action="store_true", help="store new sessions per turn")
    args = parser.parse_args()
    logs = args.logs.resolve() if args.logs else Path(tempfile.mkdtemp(prefix="rusty-load-logs-"))
    if args.logs:
        logs.mkdir(mode=0o700)
    print(f"Benchmark logs: {logs}", flush=True)
    # Give SIGTERM the same cleanup path as Ctrl-C.
    signal.signal(signal.SIGTERM, lambda *_: signal.raise_signal(signal.SIGINT))
    run(args.temporal.resolve(), args.postgres_bin.resolve(), logs, args.incremental)
    for line in (logs / "probe.log").read_text().splitlines():
        if line.startswith(("sample ", "case ", "temporal ", "edge ", "activity_failure ", "test result:")):
            print(line)


if __name__ == "__main__":
    main()
