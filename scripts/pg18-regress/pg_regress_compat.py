#!/usr/bin/env python3
"""Run PostgreSQL 18.4's own regression suite (src/test/regress) against a server.

This reproduces what `pg_regress` does for `make installcheck` with the schedule
`parallel_schedule`, except that every test runs serially, in schedule order:

* every test file runs as `psql -X -a -q -d regression < sql/<test>.sql > results/<test>.out 2>&1`
  using psql 18.4 (from the stock `postgres:18.4` image, so output formatting is that of the
  release whose expected files we compare against);
* the environment is the one pg_regress sets: PGTZ, PGDATESTYLE, LC_MESSAGES=C, PGOPTIONS
  `-c intervalstyle=postgres_verbose`, PG_ABS_SRCDIR / PG_ABS_BUILDDIR / PG_LIBDIR / PG_DLSUFFIX
  (read by the tests through `\\getenv`);
* the database `regression` is created fresh with the same CREATE/ALTER DATABASE commands;
* results are compared with expected/<test>.out and every alternative expected/<test>_N.out
  (a test passes when any of them matches exactly); the diff against the closest one is kept.

Outputs (in --out): results/<test>.out, diffs/<test>.diff, status.tsv, summary.json, summary.md.

Targets:
  --target ref      start a stock PostgreSQL 18.4 container (pgregress-ref, 127.0.0.1:57434, 1G)
  --target bicdb    start `<bin> serve --port <p> [server COPY, 2PC flags] <fresh dir>` under
                    systemd-run (MemoryMax, Nice)
  --target conn     use an already running server (--host/--port/--user/--admin-db)

The BicDB target can use --psql-client with a local stock 18.4 client and cached regress.so.
--managed-concurrent-indexes initializes fresh stores as ServerPaged.
--stock-role uses a real postgres superuser and a fresh loopback cluster with stock database names.

Adaptations applied only for BicDB are listed in ADAPTATIONS below and written to summary.json.
Expected output is never edited.
"""
import argparse
import datetime
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
CACHE = os.environ.get("PG18_REGRESS_CACHE", "/root/pg18-regress-cache")
PG_VERSION = "18.4"
IMAGE = "postgres:18.4"
SRC_URL = "https://ftp.postgresql.org/pub/source/v18.4/postgresql-18.4.tar.bz2"
CLIENT = "pgregress-client"

# Adaptations the harness makes when the target is BicDB. Each one is reported.
ADAPTATIONS = {
    "server_settings": (
        "the server runs with --copy-server-files-dir for the regression sources and the run "
        "directory, --allow-copy-program and --max-prepared-transactions 2 (pg_regress's own "
        "setting), so server-side COPY and two-phase commit run as under pg_regress."),
}
# Only with --adapt (servers without server-side COPY).
CLIENT_SIDE_COPY = (
    "single-line server-side `COPY ... FROM/TO :'var'` statements (fixture loads in test_setup and "
    "elsewhere) are sent as psql `\\copy` with the variable resolved; the echoed line in the result "
    "file is restored to the original statement, so expected output is compared unchanged.")
STOCK_ROLE_SETUP = "CREATE ROLE postgres SUPERUSER LOGIN"
MANAGED_CLUSTER_SETUP = (
    "After the stock CREATE DATABASE command, initialize its empty physical store as ServerPaged "
    "and restart the owned cluster before setting database defaults or loading fixtures. "
    "Retain the database manifest and restore shared role and database catalogs on server open."
)
SESSION_IDENTITY_SQL = (
    "SELECT session_user, current_user, current_database(), "
    "current_setting('server_version_num'), rolsuper "
    "FROM pg_catalog.pg_roles WHERE rolname = current_user"
)

SET_RE = re.compile(r"^\\set\s+(\w+)\s+(.*)$")
COPY_FILE_RE = re.compile(r"^(COPY|copy)\s+(.*?)\s+(FROM|from|TO|to)\s+:'(\w+)'(.*?);\s*$")


def resolve_psql_value(expr, env, vars_):
    """Value of a simple `\\set` right-hand side: concatenation of :var and 'literal' pieces."""
    out = []
    for m in re.finditer(r":(\w+)|'((?:[^']|'')*)'|(\S+)", expr):
        if m.group(1):
            if m.group(1) not in vars_:
                return None
            out.append(vars_[m.group(1)])
        elif m.group(2) is not None:
            out.append(m.group(2).replace("''", "'"))
        else:
            out.append(m.group(3))
    return "".join(out)


def adapt_client_side_copy(sql_text, env):
    """Rewrite single-line server-side file COPY into psql \\copy. Returns (text, [(adapted, original)])."""
    vars_ = {"abs_srcdir": env["PG_ABS_SRCDIR"], "abs_builddir": env["PG_ABS_BUILDDIR"],
             "libdir": env["PG_LIBDIR"], "dlsuffix": env["PG_DLSUFFIX"]}
    lines = sql_text.split("\n")
    pairs = []
    for i, line in enumerate(lines):
        m = SET_RE.match(line)
        if m:
            v = resolve_psql_value(m.group(2), env, vars_)
            if v is not None:
                vars_[m.group(1)] = v
            else:
                vars_.pop(m.group(1), None)
            continue
        m = COPY_FILE_RE.match(line)
        if m and m.group(4) in vars_ and "'" not in vars_[m.group(4)]:
            new = f"\\copy {m.group(2)} {m.group(3)} '{vars_[m.group(4)]}'{m.group(5)}"
            lines[i] = new
            pairs.append((new, line))
    return "\n".join(lines), pairs


def restore_echo(result_path, pairs):
    if not pairs:
        return
    with open(result_path, "rb") as f:
        lines = f.read().decode("utf-8", errors="surrogateescape").split("\n")
    queue = list(pairs)
    for i, line in enumerate(lines):
        if queue and line == queue[0][0]:
            lines[i] = queue.pop(0)[1]
    with open(result_path, "wb") as f:
        f.write("\n".join(lines).encode("utf-8", errors="surrogateescape"))


def sh(cmd, check=True, **kw):
    r = subprocess.run(cmd, shell=isinstance(cmd, str), text=True, capture_output=True, **kw)
    if check and r.returncode != 0:
        raise SystemExit(f"command failed ({r.returncode}): {cmd}\n{r.stdout}\n{r.stderr}")
    return r


def ensure_source():
    regress = os.path.join(CACHE, "src", f"postgresql-{PG_VERSION}", "src", "test", "regress")
    if not os.path.isfile(os.path.join(regress, "parallel_schedule")):
        os.makedirs(os.path.join(CACHE, "src"), exist_ok=True)
        tarball = os.path.join(CACHE, f"postgresql-{PG_VERSION}.tar.bz2")
        if not os.path.isfile(tarball):
            sh(["curl", "-sfL", "-o", tarball + ".part", SRC_URL])
            os.rename(tarball + ".part", tarball)
        sh(["tar", "-xjf", tarball, "-C", os.path.join(CACHE, "src"),
            f"postgresql-{PG_VERSION}/src/test/regress"])
    return regress


def ensure_regress_so(regress):
    """Compile regress.c (the suite's C helper functions) against the 18.4 server headers."""
    lib = os.path.join(CACHE, "lib")
    so = os.path.join(lib, "regress.so")
    if os.path.isfile(so):
        return lib
    os.makedirs(lib, exist_ok=True)
    script = (
        "set -e; apt-get update -qq >/dev/null 2>&1; apt-get install -y -qq ca-certificates gcc make >/dev/null 2>&1; "
        "echo 'deb [ signed-by=/usr/local/share/keyrings/postgres.gpg.asc ] "
        "https://apt-archive.postgresql.org/pub/repos/apt trixie-pgdg-archive main' > /etc/apt/sources.list.d/pgdg.list; "
        "apt-get update -qq >/dev/null 2>&1; "
        "apt-get install -y -qq postgresql-server-dev-18=$(dpkg-query -W -f='${Version}' postgresql-18) >/dev/null 2>&1; "
        "mkdir /b; cp /src/regress.c /b/; cd /b; "
        "printf 'MODULES = regress\\nPG_CONFIG = pg_config\\nPGXS := $(shell $(PG_CONFIG) --pgxs)\\ninclude $(PGXS)\\n' > Makefile; "
        "make >/dev/null 2>&1; cp regress.so /out/"
    )
    r = sh(["docker", "run", "--rm", "--memory", "2g", "--cpus", "2", "-v", f"{regress}:/src:ro",
            "-v", f"{lib}:/out", IMAGE, "sh", "-c", script], check=False)
    if not os.path.isfile(so):
        print("WARNING: could not build regress.so; tests that load it will fail", r.stderr[-500:])
    return lib


def parse_schedule(path):
    groups = []
    with open(path) as f:
        for line in f:
            line = line.strip()
            if line.startswith("test:"):
                groups.append(line[5:].split())
    return groups


class Target:
    def __init__(self, args, builddir, regress, libdir):
        self.args = args
        self.builddir = builddir
        self.regress = regress
        self.libdir = libdir
        self.kind = args.target
        self.host = args.host
        self.port = args.port
        self.user = args.user
        self.admin_db = args.admin_db
        self.unit = None
        self.datadir = None
        self.label = args.label
        self.ref_name = f"pgregress-ref-{args.label}"

    # -- lifecycle ---------------------------------------------------------
    def start(self):
        if self.kind == "ref":
            self.user = self.user or "postgres"
            self.admin_db = self.admin_db or "postgres"
            running = sh(["docker", "inspect", "-f", "{{.State.Running}}", self.ref_name], check=False)
            if running.stdout.strip() == "true":
                raise SystemExit(f"container {self.ref_name} is running: another run uses label "
                                 f"{self.label!r}; choose another --label")
            sh(["docker", "rm", "-f", self.ref_name], check=False)
            # Same absolute paths inside the container so server-side COPY and LOAD see the files.
            sh(["docker", "run", "-d", "--name", self.ref_name, "--memory", "1g", "--cpus", "2",
                "-e", "POSTGRES_PASSWORD=regress", "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
                "-e", "POSTGRES_INITDB_ARGS=--locale=C --encoding=UTF8",
                "-v", f"{self.regress}:{self.regress}:ro", "-v", f"{self.builddir}:{self.builddir}",
                "-v", f"{self.libdir}:{self.libdir}:ro",
                "-p", f"127.0.0.1:{self.port}:5432", IMAGE,
                "-c", "max_prepared_transactions=2", "-c", "fsync=off"])
            # The bind mounts live under /root; let the server's `postgres` user traverse it.
            sh(["docker", "exec", "-u", "0", self.ref_name, "chmod", "o+x", "/root"])
        elif self.kind == "bicdb":
            self.user = self.user or "bicdb"
            self.admin_db = self.admin_db or ("postgres" if self.args.stock_role else "bicdb")
            self.datadir = os.path.join(self.builddir, "bicdb-data")
            # The unit is named by the run label, never by port, so runs cannot stop each other.
            self.unit = f"pgregress-bicdb-{self.label}"
            if unit_state(self.unit) not in ("not-found", "inactive", "failed"):
                raise SystemExit(f"unit {self.unit} is already running: another run uses label "
                                 f"{self.label!r}; choose another --label")
            shutil.rmtree(self.datadir, ignore_errors=True)
            self.initialize_bicdb_store()
            self._start_bicdb()
        else:
            self.user = self.user or "postgres"
            self.admin_db = self.admin_db or "postgres"
        self.wait_ready(120)

    def initialize_bicdb_store(self):
        if self.args.stock_role:
            # Every fresh replacement store needs its own real login. A
            # restart on the same store retains the configured postgres user.
            self.user = "bicdb"
            self.initialize_bicdb_cluster()
        elif self.args.managed_concurrent_indexes:
            sh([self.args.bicdb_bin, "init", self.datadir, "--postgres-concurrent-indexes"])

    def initialize_bicdb_cluster(self):
        root = Path(self.datadir)
        databases = root / "databases"
        databases.mkdir(parents=True, exist_ok=False)
        entries = {}
        for name in ("postgres", "template0", "template1"):
            directory = str(uuid.uuid4())
            path = databases / directory
            if self.args.managed_concurrent_indexes:
                sh([self.args.bicdb_bin, "init", str(path), "--postgres-concurrent-indexes"])
            else:
                path.mkdir()
            entries[name] = {"directory": directory, "owner": "bicdb", "branch": None}
        manifest = {"version": 1, "default_database": "postgres", "databases": entries}
        (root / "bicdb-cluster.json").write_text(json.dumps(manifest), encoding="utf-8")

    def configure_managed_regression_store(self, log):
        if not (self.args.stock_role and self.args.managed_concurrent_indexes):
            return
        self.require_owned_loopback_listener()
        root = Path(self.datadir)
        manifest = json.loads((root / "bicdb-cluster.json").read_text())
        directory = manifest["databases"]["regression"]["directory"]
        if str(uuid.UUID(directory)) != directory:
            raise SystemExit("invalid physical directory for the new regression database")
        path = root / "databases" / directory
        sh(["systemctl", "stop", self.unit])
        scratch = Path(tempfile.mkdtemp(prefix="managed-regression-", dir=path.parent))
        original = scratch / "original"
        replacement = scratch / "replacement"
        try:
            sh([self.args.bicdb_bin, "init", str(replacement), "--postgres-concurrent-indexes"])
            store_format = json.loads((replacement / "format.json").read_text())
            if (store_format.get("storage_mode") != "server_paged"
                    or "local_namespace_identity_v1" not in store_format.get("feature_flags", [])):
                raise SystemExit("the fresh regression store does not support managed indexes")
            path.rename(original)
            try:
                replacement.rename(path)
            except OSError:
                original.rename(path)
                raise
        finally:
            if not original.exists():
                shutil.rmtree(scratch, ignore_errors=True)
        self._start_bicdb()
        if not self.wait_ready(120):
            raise SystemExit("the cluster could not reopen the managed regression store")
        shutil.rmtree(scratch)
        log.append({"regression_store_format": store_format})

    def _start_bicdb(self):
        # A restart must wait until the previous unit is fully gone, or systemd-run refuses the
        # name ("already loaded").
        deadline = time.time() + 60
        while time.time() < deadline:
            sh(["systemctl", "reset-failed", self.unit], check=False)
            if unit_state(self.unit) == "not-found":
                break
            sh(["systemctl", "stop", self.unit], check=False)
            time.sleep(1)
        # Server-side COPY reads the regression data files and writes results/ in the run
        # directory, as PostgreSQL's server does. max_prepared_transactions=2 is
        # pg_regress's own setting, so prepared_xacts uses its enabled variant.
        cluster = ["--cluster", "--default-database", "postgres"] if self.args.stock_role else []
        sh(["systemd-run", "--quiet", f"--unit={self.unit}", "--collect", "-p",
            f"MemoryMax={self.args.memory_max}", "-p", "Nice=15", "-p", "CPUWeight=20", "-p",
            "CPUQuota=100%", self.args.bicdb_bin, "serve", *cluster, "--host", "127.0.0.1", "--port", str(self.port),
            "--copy-server-files-dir", self.regress, "--copy-server-files-dir", self.builddir,
            "--allow-copy-program", "--max-prepared-transactions", "2", self.datadir])

    def restart_after_crash(self):
        if self.kind == "bicdb":
            sh(["systemctl", "stop", self.unit], check=False)
            self._start_bicdb()
            return self.wait_ready(120)
        if self.kind == "ref":
            sh(["docker", "start", self.ref_name], check=False)
            return self.wait_ready(120)
        return self.wait_ready(30)

    def stop(self):
        if self.kind == "ref" and not self.args.keep:
            sh(["docker", "rm", "-f", self.ref_name], check=False)
        if self.kind == "bicdb":
            if self.unit:
                sh(["systemctl", "stop", self.unit], check=False)
            if not self.args.keep and self.datadir:
                shutil.rmtree(self.datadir, ignore_errors=True)

    def alive(self, db=None):
        r = self.psql_cmd(db or self.admin_db, "SELECT 1", timeout=20)
        return r.returncode == 0

    def wait_ready(self, secs):
        t0 = time.time()
        while time.time() - t0 < secs:
            if self.alive():
                return True
            if self.unit and time.time() - t0 > 5 and \
                    sh(["systemctl", "is-active", "--quiet", self.unit], check=False).returncode != 0:
                return False  # the server process exited (e.g. could not open its store)
            time.sleep(2)
        return False

    def bootstrap_stock_role(self, log):
        if not self.args.stock_role or self.user != "bicdb":
            return
        pid = self.require_owned_loopback_listener()
        result = self.psql_cmd(self.admin_db, STOCK_ROLE_SETUP)
        output = result.stdout.decode(errors="replace").strip()
        log.append({"stmt": STOCK_ROLE_SETUP, "rc": result.returncode, "out": output,
                    "unit": self.unit, "server_pid": pid})
        if result.returncode != 0:
            raise SystemExit(f"could not create the stock regression login: {output}")
        self.user = "postgres"

    def require_owned_loopback_listener(self):
        """Bind the role setup to this run's process, binary and local socket."""
        pid = sh(["systemctl", "show", "--property=MainPID", "--value", self.unit]).stdout.strip()
        process = Path("/proc") / pid
        try:
            if not pid.isdecimal() or int(pid) == 0:
                raise ValueError("test unit has no main process")
            if not os.path.samefile(process / "exe", self.args.bicdb_bin):
                raise ValueError("test unit is running a different executable")
            # Linux stores IPv4 loopback as 0100007F and TCP LISTEN as 0A.
            address = f"0100007F:{self.port:04X}"
            listeners = set()
            for entry in Path("/proc/net/tcp").read_text().splitlines()[1:]:
                columns = entry.split()
                if columns[1] == address and columns[3] == "0A":
                    listeners.add(f"socket:[{columns[9]}]")
            if len(listeners) == 1:
                for fd in (process / "fd").iterdir():
                    try:
                        if os.readlink(fd) in listeners:
                            return int(pid)
                    except FileNotFoundError:
                        continue
            raise ValueError("the test unit does not own the loopback listener")
        except (OSError, ValueError) as error:
            raise SystemExit(f"could not verify the fresh BicDB server: {error}") from error

    # -- client ------------------------------------------------------------
    def env(self, db):
        e = {
            "PGHOST": self.host, "PGPORT": str(self.port), "PGUSER": self.user, "PGDATABASE": db,
            "PGTZ": "America/Los_Angeles", "PGDATESTYLE": "Postgres, MDY", "LC_MESSAGES": "C",
            "LANG": "C", "PGOPTIONS": " -c intervalstyle=postgres_verbose",
            "PG_ABS_SRCDIR": self.regress, "PG_ABS_BUILDDIR": self.builddir,
            "PG_LIBDIR": self.libdir, "PG_DLSUFFIX": ".so", "PGAPPNAME": "pg_regress",
            "PGPASSWORD": "regress", "PGSSLMODE": "disable",
        }
        return e

    def docker_exec(self, db, argv, stdin=None, timeout=None, appname=None):
        cmd = ["docker", "exec", "-i", "-w", self.builddir]
        env = self.env(db)
        if appname:
            env["PGAPPNAME"] = appname
        for k, v in env.items():
            cmd += ["-e", f"{k}={v}"]
        cmd += [CLIENT] + argv
        return subprocess.run(cmd, stdin=stdin, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                              timeout=timeout)

    def native_psql(self, db, argv, stdin=None, stdout=subprocess.PIPE, timeout=None, appname=None):
        env = {"PATH": os.environ["PATH"], "TZ": "UTC", **self.env(db)}
        if appname:
            env["PGAPPNAME"] = appname
        return subprocess.run([self.args.psql_client, *argv], cwd=self.builddir, env=env,
                              stdin=stdin, stdout=stdout, stderr=subprocess.STDOUT, timeout=timeout)

    def psql_cmd(self, db, sql, timeout=60, *, unaligned=False):
        try:
            argv = ["-X", "-q"]
            if unaligned:
                argv += ["-A", "-t", "-F", "\t"]
            argv += ["-c", sql]
            r = (self.native_psql(db, argv, timeout=timeout) if self.args.psql_client
                 else self.docker_exec(db, ["psql", *argv], timeout=timeout))
        except subprocess.TimeoutExpired:
            return subprocess.CompletedProcess([], 124, b"timeout", b"")
        return r


def unit_state(unit):
    """LoadState/ActiveState of a systemd unit: 'not-found' when it does not exist."""
    load = sh(["systemctl", "show", "-p", "LoadState", "--value", unit], check=False).stdout.strip()
    if load in ("", "not-found"):
        return "not-found"
    return sh(["systemctl", "show", "-p", "ActiveState", "--value", unit],
              check=False).stdout.strip() or "unknown"


def free_port():
    """A TCP port nobody listens on now (bind-tested on 127.0.0.1)."""
    import socket
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def port_in_use(port):
    import socket
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        try:
            probe.bind(("127.0.0.1", port))
        except OSError:
            return True
    return False


def start_client(regress, builddir, libdir, target):
    sh(["docker", "rm", "-f", CLIENT], check=False)
    # pg_regress and its server share an owner for files overwritten by both `\o`
    # and server-side COPY TO. The local BicDB systemd service runs as uid 0.
    client_user = "0" if target == "bicdb" else "postgres"
    sh(["docker", "run", "-d", "--name", CLIENT, "--network", "host", "--memory", "1g", "--cpus", "2",
        "--user", client_user, "--entrypoint", "sleep", "-v", f"{regress}:{regress}:ro", "-v", f"{builddir}:{builddir}",
        "-v", f"{libdir}:{libdir}:ro", IMAGE, "infinity"])
    sh(["docker", "exec", "-u", "0", CLIENT, "chmod", "o+x", "/root"])


def create_database(t, log):
    """The statements pg_regress issues for installcheck (create_database in pg_regress.c)."""
    t.bootstrap_stock_role(log)
    stmts = [
        'DROP DATABASE IF EXISTS "regression"',
        'CREATE DATABASE "regression" TEMPLATE=template0',
        'ALTER DATABASE "regression" SET lc_messages TO \'C\';'
        'ALTER DATABASE "regression" SET lc_monetary TO \'C\';'
        'ALTER DATABASE "regression" SET lc_numeric TO \'C\';'
        'ALTER DATABASE "regression" SET lc_time TO \'C\';'
        'ALTER DATABASE "regression" SET bytea_output TO \'hex\';'
        'ALTER DATABASE "regression" SET timezone_abbreviations TO \'Default\';',
    ]
    for s in stmts:
        r = t.psql_cmd(t.admin_db, s)
        out = r.stdout.decode(errors="replace").strip()
        log.append({"stmt": s, "rc": r.returncode, "out": out})
        print(f"  setup: {s[:70]!r} rc={r.returncode} {out[:200]}")
        if s == stmts[1] and r.returncode == 0:
            t.configure_managed_regression_store(log)
    if not t.alive("regression"):
        raise SystemExit("database regression is not reachable after setup")
    witness_session_identity(t, log)


def witness_session_identity(target, log):
    result = target.psql_cmd("regression", SESSION_IDENTITY_SQL, timeout=20, unaligned=True)
    output = result.stdout.decode(errors="replace").rstrip("\r\n")
    fields = output.split("\t")
    role = None
    if (result.returncode == 0 and "\n" not in output and len(fields) == 5
            and fields[3].isdecimal() and fields[4] in {"t", "f"}):
        role = dict(zip(("session_user", "current_user", "database", "server_version_num",
                         "is_superuser"), (*fields[:3], int(fields[3]), fields[4] == "t")))
    log.append({"stmt": SESSION_IDENTITY_SQL, "rc": result.returncode, "out": output,
                "requested_user": target.user, "session_identity": role})
    if target.kind == "ref" or target.args.stock_role:
        major, minor = map(int, PG_VERSION.split("."))
        expected = {"session_user": "postgres", "current_user": "postgres", "database": "regression",
                    "server_version_num": major * 10000 + minor, "is_superuser": True}
        if role != expected:
            raise SystemExit(f"session identity does not match stock PostgreSQL {PG_VERSION}: {role!r}")


def candidate_expected(regress, test):
    exp = os.path.join(regress, "expected")
    c = [os.path.join(exp, f"{test}.out")]
    for i in range(1, 10):
        p = os.path.join(exp, f"{test}_{i}.out")
        if os.path.isfile(p):
            c.append(p)
    return [p for p in c if os.path.isfile(p)]


def compare(regress, test, result, diffdir):
    if not os.path.isfile(result):
        return "no-result", None, 0, 0
    cands = candidate_expected(regress, test)
    if not cands:
        return "no-expected", None, 0, 0
    best = None
    for p in cands:
        r = subprocess.run(["diff", "-U3", p, result], capture_output=True, text=True,
                           errors="replace")
        if r.returncode == 0:
            return "pass", os.path.basename(p), 0, 0
        if r.returncode != 1:
            raise RuntimeError(f"diff failed for {test} against {os.path.basename(p)}: {r.stderr.strip()}")
        d = r.stdout
        patch_lines = d.splitlines()
        nlines = sum(line.startswith(("+", "-")) for line in patch_lines[2:])
        if best is None or nlines < best[1]:
            best = (p, nlines, d)
    p, nlines, d = best
    with open(os.path.join(diffdir, f"{test}.diff"), "w") as f:
        f.write(d)
    hunks = sum(1 for l in d.splitlines() if l.startswith("@@"))
    return "fail", os.path.basename(p), hunks, nlines


def test_status(output_status, client_rc, server_interrupted):
    """An exact output match cannot hide an interrupted test execution."""
    if client_rc == 124:
        return "timeout"
    if server_interrupted:
        return "server-interrupted"
    if client_rc != 0:
        return "client-error"
    return output_status


def run_test_file(t, args, regress, builddir, test, res):
    """Run one test file through psql exactly as pg_regress does. Returns (rc, note, pairs)."""
    sql = os.path.join(regress, "sql", f"{test}.sql")
    note = ""
    pairs = []
    if args.target == "bicdb" and args.adapt:
        with open(sql, "rb") as f:
            text = f.read().decode("utf-8", errors="surrogateescape")
        text, pairs = adapt_client_side_copy(text, t.env("regression"))
        if pairs:
            os.makedirs(os.path.join(builddir, "adapted"), exist_ok=True)
            sql = os.path.join(builddir, "adapted", f"{test}.sql")
            with open(sql, "wb") as f:
                f.write(text.encode("utf-8", errors="surrogateescape"))
            note = f"adapted: {len(pairs)} COPY file statement(s) sent as \\copy"
    with open(sql, "rb") as fin, open(res, "wb") as fout:
        try:
            appname = f"pg_regress/{test}"
            psql_args = ["-X", "-a", "-q", "-d", "regression",
                         "-v", "HIDE_TABLEAM=on", "-v", "HIDE_TOAST_COMPRESSION=on"]
            if args.psql_client:
                rc = t.native_psql("regression", psql_args, stdin=fin, stdout=fout,
                                   timeout=args.timeout, appname=appname).returncode
            else:
                cmd = ["docker", "exec", "-i", "-w", builddir]
                env = t.env("regression")
                env["PGAPPNAME"] = appname
                for k, v in env.items():
                    cmd += ["-e", f"{k}={v}"]
                # Merge stderr in the container to preserve its order among echoed statements.
                cmd += [CLIENT, "sh", "-c", "exec psql " + " ".join(psql_args) + " 2>&1"]
                rc = subprocess.run(cmd, stdin=fin, stdout=fout, stderr=subprocess.STDOUT,
                                    timeout=args.timeout).returncode
        except subprocess.TimeoutExpired:
            rc = 124
            note = (note + "; " if note else "") + f"timeout after {args.timeout}s"
            if not args.psql_client:
                sh(["docker", "exec", CLIENT, "pkill", "-f", "psql"], check=False)
    restore_echo(res, pairs)
    return rc, note, pairs


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--target", choices=["ref", "bicdb", "conn"], required=True)
    ap.add_argument("--out", required=True, help="run directory (results, diffs, summary)")
    ap.add_argument("--bicdb-bin", default="/root/bicdb-handoff-prof-e/target/debug/bicdb")
    ap.add_argument("--managed-concurrent-indexes", action="store_true",
                    help="BicDB target: initialize fresh paged stores for managed concurrent index DDL")
    ap.add_argument("--stock-role", action="store_true",
                    help="BicDB target: create and verify postgres in a fresh loopback cluster")
    ap.add_argument("--psql-client", help="BicDB target: use a local PostgreSQL 18.4 psql executable")

    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int)
    ap.add_argument("--user")
    ap.add_argument("--admin-db")
    ap.add_argument("--memory-max", default="8G")
    ap.add_argument("--timeout", type=int, default=300, help="per-test timeout (seconds)")
    ap.add_argument("--only", help="comma-separated tests to run (still in schedule order; test_setup always first)")
    ap.add_argument("--keep", action="store_true", help="keep the server and its data after the run")
    ap.add_argument("--label", default="",
                    help="run name: names the server unit, psql/ref containers and must be unique "
                         "among running runs (default: the --out directory name)")
    ap.add_argument("--overwrite", action="store_true",
                    help="reuse an existing --out directory (it is deleted first)")
    ap.add_argument("--adapt", action="store_true",
                    help="BicDB target: send server-side file COPY as client-side \\copy (for "
                         "servers without server COPY); by default the SQL files run unchanged")
    ap.add_argument("--no-adapt", action="store_true",
                    help="accepted for older invocations; unchanged SQL is the default")
    args = ap.parse_args()
    if args.managed_concurrent_indexes and args.target != "bicdb":
        ap.error("--managed-concurrent-indexes requires --target bicdb")
    if args.stock_role and (args.target != "bicdb" or args.host != "127.0.0.1"
                            or args.user not in (None, "postgres")
                            or args.admin_db not in (None, "postgres")):
        ap.error("--stock-role requires the fresh loopback BicDB target and postgres login and admin database")
    if args.psql_client:
        if args.target != "bicdb":
            ap.error("--psql-client requires --target bicdb")
        args.psql_client = os.path.abspath(args.psql_client)
        client_version = sh([args.psql_client, "--version"]).stdout.strip()
        if not re.match(rf"^psql \(PostgreSQL\) {re.escape(PG_VERSION)}(?:\s|$)", client_version):
            ap.error(f"expected psql {PG_VERSION}; got {client_version}")
        if not os.path.isfile(os.path.join(CACHE, "lib", "regress.so")):
            ap.error("--psql-client requires the stock cached regress.so fixture")
    args.label = re.sub(r"[^a-zA-Z0-9_.-]", "-", args.label or os.path.basename(
        os.path.abspath(args.out).rstrip("/")))
    if args.target in ("ref", "bicdb"):
        if args.port is None:
            args.port = free_port()
        elif port_in_use(args.port):
            raise SystemExit(f"port {args.port} is in use; omit --port to get a free one")
    if os.path.exists(os.path.abspath(args.out)) and not args.overwrite:
        raise SystemExit(f"run directory {args.out} exists; choose another --out/--label or pass "
                         "--overwrite")
    print(f"run label={args.label} port={args.port} out={os.path.abspath(args.out)}", flush=True)
    global CLIENT
    # One psql container per run, so runs against different targets can proceed side by side.
    CLIENT = "pgregress-client-" + args.label
    if not args.psql_client and sh(["docker", "inspect", "-f", "{{.State.Running}}", CLIENT],
                                   check=False).stdout.strip() == "true":
        raise SystemExit(f"container {CLIENT} is running: another run uses label {args.label!r}")

    regress = ensure_source()
    libdir = ensure_regress_so(regress)
    builddir = os.path.abspath(args.out)
    shutil.rmtree(builddir, ignore_errors=True)
    for d in ("results", "diffs"):
        os.makedirs(os.path.join(builddir, d))
    os.chmod(builddir, 0o777)
    os.chmod(os.path.join(builddir, "results"), 0o777)

    groups = parse_schedule(os.path.join(regress, "parallel_schedule"))
    only = set(args.only.split(",")) | {"test_setup"} if args.only else None
    scheduled = [test for group in groups for test in group]
    if only:
        unknown = only.difference(scheduled)
        if unknown:
            ap.error(f"unknown scheduled tests: {', '.join(sorted(unknown))}")
    selected = [test for test in scheduled if only is None or test in only]
    with open(os.path.join(HERE, "scope.tsv")) as f:
        scope = {}
        for line in f:
            if line.startswith("#") or not line.strip():
                continue
            parts = line.rstrip("\n").split("\t")
            scope[parts[0]] = (parts[1], parts[2] if len(parts) > 2 else "")

    t = Target(args, builddir, regress, libdir)
    if not args.psql_client:
        start_client(regress, builddir, libdir, args.target)
    t.start()
    setup_log = []
    rows = []
    restarts = []
    fixture_generation = 0
    started = time.time()
    try:
        create_database(t, setup_log)
        for gi, group in enumerate(groups):
            for test in group:
                if only and test not in only:
                    continue
                res = os.path.join(builddir, "results", f"{test}.out")
                t0 = time.time()
                rc, note, pairs = run_test_file(t, args, regress, builddir, test, res)
                secs = time.time() - t0
                crashed = False
                test_fixture_generation = fixture_generation
                hung = rc == 124 and args.target == "bicdb"
                if hung or not t.alive():
                    crashed = True
                    restart = {"after": test}
                    restarts.append(restart)
                    if hung:
                        # A statement that outlives psql keeps running (and holding locks) on the
                        # server and would make the following tests time out too: restart it.
                        note += "; server restarted to stop the runaway statement"
                        sh(["systemctl", "kill", "--kill-whom=main", "-s", "KILL", t.unit], check=False)
                        time.sleep(2)
                    else:
                        note = (note + "; " if note else "") + "SERVER CRASHED or stopped responding during this test"
                    if t.restart_after_crash():
                        note += "; restarted on the same store"
                    elif args.target == "bicdb":
                        # The store could not be reopened: keep it for evidence, continue on a fresh
                        # store with test_setup replayed so later tests still find their fixtures.
                        keep = f"{t.datadir}.unrecoverable-after-{test}"
                        sh(["systemctl", "stop", t.unit], check=False)
                        os.rename(t.datadir, keep)
                        fixture_generation += 1
                        restart.update(unrecoverable_store=keep, fixture_generation=fixture_generation)
                        t.initialize_bicdb_store()
                        t._start_bicdb()
                        t.wait_ready(120)
                        create_database(t, setup_log)
                        replay_result = f"results/test_setup.replay-after-{test}.out"
                        replay_rc, replay_note, _ = run_test_file(
                            t, args, regress, builddir, "test_setup", os.path.join(builddir, replay_result))
                        restart.update(test_setup_rc=replay_rc, test_setup_note=replay_note,
                                       test_setup_result=replay_result)
                        if replay_rc:
                            note += f"; replacement test_setup exited with status {replay_rc}"
                        note += f"; STORE COULD NOT BE REOPENED (kept at {keep}); continued on a fresh store with test_setup replayed"
                    else:
                        note += " (restart FAILED)"
                output_status, matched, hunks, nlines = compare(
                    regress, test, res, os.path.join(builddir, "diffs"))
                status = test_status(output_status, rc, crashed)
                sc, why = scope.get(test, ("in", ""))
                rows.append({"test": test, "group": gi, "status": status,
                             "output_status": output_status, "matched": matched,
                             "hunks": hunks, "diff_lines": nlines, "seconds": round(secs, 2),
                             "psql_rc": rc, "crashed": crashed, "note": note, "scope": sc,
                             "fixture_generation": test_fixture_generation,
                             "scope_reason": why, "adapted_copy": len(pairs)})
                print(f"{test:28s} {status:8s} hunks={hunks:4d} lines={nlines:5d} {secs:6.1f}s {note}",
                      flush=True)
                if crashed and not t.alive():
                    raise SystemExit("server could not be restarted; stopping")
    finally:
        total = time.time() - started
        setup_log.append({"restarts": restarts})
        write_summary(args, builddir, rows, setup_log, total, scheduled, selected)
        t.stop()
        if not args.psql_client:
            sh(["docker", "rm", "-f", CLIENT], check=False)


def write_summary(args, builddir, rows, setup_log, total, scheduled, selected):
    setup_commands = [entry for entry in setup_log if "stmt" in entry]
    identities = [entry["session_identity"] for entry in setup_log if "session_identity" in entry]
    setup_passed = bool(identities) and all(identities) and all(
        entry["rc"] == 0 for entry in setup_commands)
    has_replacement = any("unrecoverable_store" in restart for entry in setup_log
                          for restart in entry.get("restarts", []))
    completed = [row["test"] for row in rows]
    with open(os.path.join(builddir, "status.tsv"), "w") as f:
        f.write("test\tstatus\tscope\thunks\tdiff_lines\tseconds\tmatched\tnote\tfixture_generation\n")
        for r in rows:
            f.write(f"{r['test']}\t{r['status']}\t{r['scope']}\t{r['hunks']}\t{r['diff_lines']}\t"
                    f"{r['seconds']}\t{r['matched'] or ''}\t{r['note']}\t{r['fixture_generation']}\n")
    def count(sel):
        sub = [r for r in rows if sel(r)]
        return {"tests": len(sub), "pass": sum(r["status"] == "pass" for r in sub),
                "fail": sum(r["status"] != "pass" for r in sub),
                "hunks": sum(r["hunks"] for r in sub)}
    summary = {
        "pg_version": PG_VERSION, "target": args.target, "label": args.label,
        "date": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "bicdb_bin": args.bicdb_bin if args.target == "bicdb" else None,
        "managed_concurrent_indexes": args.managed_concurrent_indexes,
        "managed_cluster_setup": MANAGED_CLUSTER_SETUP if args.stock_role and args.managed_concurrent_indexes else None,
        "stock_role": args.stock_role,
        "session_identities": identities,
        "setup_status": "pass" if setup_passed else "fail",
        "psql_client": args.psql_client,
        "adaptations": (dict(ADAPTATIONS, **({"client_side_copy": CLIENT_SIDE_COPY}
                                             if args.adapt else {}))
                        if args.target == "bicdb" else {}),
        "setup": setup_log, "seconds": round(total, 1),
        "schedule": {"total": len(scheduled), "selected": selected,
                     "complete": completed == selected, "full": completed == scheduled,
                     "continuous_store": not has_replacement},
        "all": count(lambda r: True),
        "in_scope": count(lambda r: r["scope"] == "in"),
        "out_of_scope": count(lambda r: r["scope"] != "in"),
        "tests": rows,
    }
    with open(os.path.join(builddir, "summary.json"), "w") as f:
        json.dump(summary, f, indent=1)
    with open(os.path.join(builddir, "summary.md"), "w") as f:
        f.write(f"# PostgreSQL {PG_VERSION} regression suite against `{args.target}` {args.label}\n\n")
        f.write(f"Ran {len(rows)}/{len(selected)} selected tests from the "
                f"{len(scheduled)}-test upstream schedule.\n\n")
        f.write(f"- Setup: {summary['setup_status']}\n")
        if has_replacement:
            f.write("- The run replaced the store. Later results use a new fixture generation.\n")
        for k in ("all", "in_scope", "out_of_scope"):
            c = summary[k]
            f.write(f"- {k}: {c['pass']}/{c['tests']} pass, {c['hunks']} failing diff hunks\n")
        f.write("\n| test | scope | status | hunks | diff lines | seconds | note |\n|---|---|---|---|---|---|---|\n")
        for r in rows:
            f.write(f"| {r['test']} | {r['scope']} | {r['status']} | {r['hunks']} | {r['diff_lines']} | "
                    f"{r['seconds']} | {r['note']} |\n")
    print(json.dumps({k: summary[k] for k in ("all", "in_scope", "out_of_scope")}))


if __name__ == "__main__":
    main()
