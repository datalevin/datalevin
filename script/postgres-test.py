"""Run a release test suite against its configured or a temporary PostgreSQL database."""

import os
from pathlib import Path
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile


def postgres_bin_dirs():
    if initdb := shutil.which("initdb"):
        yield Path(initdb).parent
    # Packaged installations may keep server programs off PATH.
    if shutil.which("pg_config"):
        bindir = subprocess.check_output(["pg_config", "--bindir"], text=True).strip()
        yield Path(bindir)
    if shutil.which("brew"):
        prefix = subprocess.check_output(["brew", "--prefix"], text=True).strip()
        yield from sorted((Path(prefix) / "opt").glob("postgresql*/bin"))


def run_tests(url_var):
    for key in (url_var, "POSTGRES_TEST_URL"):
        url = os.environ.get(key, "")
        if url.strip():
            os.environ[url_var] = url
            os.execlp("clojure", "clojure", "-M:test")

    for binaries in postgres_bin_dirs():
        if all(os.access(binaries / cmd, os.X_OK) for cmd in ("initdb", "pg_ctl")):
            break
    else:
        sys.exit("Install PostgreSQL server tools or set POSTGRES_TEST_URL to a disposable JDBC database.")
    with tempfile.TemporaryDirectory(prefix="datalevin-release-pg-") as tmp:
        data = Path(tmp) / "data"
        password = secrets.token_hex(24)
        pwfile = Path(tmp) / "password"
        pwfile.write_text(password + "\n")
        subprocess.run([binaries / "initdb", "-D", data, "-U", "postgres",
                        "--auth=scram-sha-256", "--pwfile", pwfile,
                        "--no-locale", "--encoding=UTF8"], check=True)
        pwfile.unlink()
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]

        ctl = [binaries / "pg_ctl", "-D", data, "-w"]
        log = Path(tmp) / "postgres.log"
        try:
            start = subprocess.run([*ctl, "-l", log, "-o",
                                    f"-h 127.0.0.1 -p {port} -c unix_socket_directories=''", "start"])
            if start.returncode and log.exists():
                print(log.read_text(), file=sys.stderr)
            start.check_returncode()
            url = f"jdbc:postgresql://127.0.0.1:{port}/postgres?user=postgres&password={password}"
            return subprocess.run(["clojure", "-M:test"], env={**os.environ, url_var: url}).returncode
        finally:
            if (data / "postmaster.pid").exists():
                subprocess.run([*ctl, "-m", "fast", "stop"], check=True)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda signum, _: sys.exit(128 + signum))
    sys.exit(run_tests(sys.argv[1]))
