#!/usr/bin/env python3
"""
launch_nodes.py - start the parent and a whole chain of children in one go.

What it automates (the manual procedure):
  1. start the parent:                      python polaris_master.py
  2. start child 1 subscribed to 'parent', child 2 subscribed to child 1, ...
     every child in adaptive mode, no take profit, each one subscribing to the
     LATEST node that is running (the chain parent -> c01 -> c02 -> ...)
  3. switch the API credentials every 5 nodes (PAT_TOKEN + APP_ID) so no single
     credential set serves more than 5 nodes (Deriv rate limiting)

The credential sets are read straight from your .env, in file order, so the
format you already use works as it is: every PAT_TOKEN= line followed by its
APP_ID= line is one set, commented ('# PAT_TOKEN=...') or not. Nothing in .env
is modified. Each node gets its own set through the PAT_TOKEN / APP_ID
environment variables of ITS process only.

Usage:
    python launch_nodes.py                       parent + 19 children = 20 nodes
    python launch_nodes.py --total 12            12 nodes in all (parent included)
    python launch_nodes.py --dry-run             show the plan, start nothing
    python launch_nodes.py --skip-parent         the parent is already running
    python launch_nodes.py --logs                no new windows: one log file per node
                                                 (logs/<name>.log); Ctrl+C stops them all
    python launch_nodes.py --mode copy           another mode for the children

Options:
    --total N          nodes to run, parent included (default 20)
    --per-key N        nodes served by one credential set (default 5)
    --env FILE         file holding the credential sets (default .env)
    --python EXE       python to run the bots with (default: the one running this)
    --master FILE      parent script (default polaris_master.py)
    --child FILE       child script (default polaris_child_beta_a.py)
    --master-args S    extra arguments for the parent, as one quoted string
    --child-args S     extra arguments for every child, as one quoted string
    --prefix P         child names are P01, P02, ... (default c)
    --mode M           copy | adaptive | best for the children (default adaptive)
    --tp V             take profit for the children, a number or none (default none)
    --delay S          seconds to wait after each node is up (default 5)
    --timeout S        seconds to wait for a child to appear on the ladder (default 90)
    --parent-timeout S seconds to wait for the parent (default 180)
    --skip-parent      do not start the parent (it must already be running)
    --logs             run the nodes in the background with log files, not new windows
    --dry-run          print the plan only
"""
import argparse
import math
import os
import re
import shlex
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
PARENT_NAME = "parent"
IS_WINDOWS = os.name == "nt"

PAT_RE = re.compile(r"""^\s*#*\s*PAT_TOKEN\s*=\s*['"]?([^\s'"#]+)""")
APP_RE = re.compile(r"""^\s*#*\s*APP_ID\s*=\s*['"]?([^\s'"#]+)""")
LADDER_RE = re.compile(r"^\s*\[\d+\]\s+(\S+)\s+step\s+\d+", re.M)


# --------------------------------------------------------------- credentials
def read_credentials(path):
    """Every PAT_TOKEN= line followed by an APP_ID= line is one set (commented or not)."""
    try:
        lines = Path(path).read_text(encoding="utf-8").splitlines()
    except OSError as error:
        sys.exit(f"Cannot read {path}: {error}")
    sets, pat = [], None
    for line in lines:
        m = PAT_RE.match(line)
        if m:
            pat = m.group(1)
            continue
        m = APP_RE.match(line)
        if m and pat is not None:
            pair = (pat, m.group(1))
            if pair not in sets:
                sets.append(pair)
            pat = None
    return sets


def mask(value):
    return value[:8] + "..." if len(value) > 12 else "***"


# ------------------------------------------------------------------- helpers
def base_env():
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"  # live logs
    return env


def list_nodes(py, child):
    """Names currently on the ladder (via the child's own --list), or None if the parent is not reachable."""
    try:
        r = subprocess.run(
            [py, str(child), "--list"],
            capture_output=True, text=True, timeout=45, env=base_env(), cwd=HERE,
        )
    except (subprocess.TimeoutExpired, OSError):
        return None
    if r.returncode != 0:
        return None
    return set(LADDER_RE.findall(r.stdout))


def tail(path, lines=12):
    try:
        return "\n".join(Path(path).read_text(encoding="utf-8", errors="replace").splitlines()[-lines:])
    except OSError:
        return ""


def spawn(name, argv, env, use_logs, logs_dir):
    if use_logs:
        logs_dir.mkdir(exist_ok=True)
        log_path = logs_dir / f"{name}.log"
        log = open(log_path, "w", encoding="utf-8")
        proc = subprocess.Popen(
            argv, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT, env=env, cwd=HERE
        )
        proc.log_path = log_path
        return proc
    # one console window per node (Windows); the window stays open if the bot stops
    command = f"title {name} && {subprocess.list2cmdline(argv)}"
    proc = subprocess.Popen(
        f'cmd /s /k "{command}"', env=env, cwd=HERE, creationflags=subprocess.CREATE_NEW_CONSOLE
    )
    proc.log_path = None
    return proc


def wait_for(name, py, child, proc, timeout):
    """Wait until `name` shows up on the ladder."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None and proc.log_path is not None:
            sys.exit(
                f"\n'{name}' stopped before it appeared on the ladder (exit code {proc.returncode}).\n"
                f"Last lines of {proc.log_path}:\n{tail(proc.log_path)}"
            )
        names = list_nodes(py, child)
        if names is not None and name in names:
            return
        time.sleep(2)
    hint = f" See {proc.log_path}." if proc.log_path else " Check its window."
    sys.exit(f"\nTimed out after {timeout:.0f}s waiting for '{name}' to appear on the ladder.{hint}")


def preflight_auth():
    """auth.py must let the PAT_TOKEN / APP_ID of the process win over the .env file."""
    auth = HERE / "auth.py"
    if not auth.exists():
        print("  note: auth.py not found next to this script; could not check how credentials are read.")
        return
    text = auth.read_text(encoding="utf-8", errors="replace")
    if re.search(r"override\s*=\s*True", text):
        sys.exit(
            "auth.py calls load_dotenv(override=True): that makes the .env file override the credentials "
            "this launcher sets per node, so every node would use the same set.\n"
            "Change it to load_dotenv() (or override=False) and run again."
        )
    if "PAT_TOKEN" not in text or "APP_ID" not in text:
        print(
            "  note: auth.py does not mention PAT_TOKEN / APP_ID, so it may read the credentials another way.\n"
            "        If every node ends up with the same credentials, send me auth.py."
        )


# ---------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description="Start the parent and a chain of children.")
    ap.add_argument("--total", type=int, default=20)
    ap.add_argument("--per-key", type=int, default=5)
    ap.add_argument("--env", default=".env")
    ap.add_argument("--python", default=sys.executable)
    ap.add_argument("--master", default="polaris_master.py")
    ap.add_argument("--child", default="polaris_child_beta_a.py")
    ap.add_argument("--master-args", default="")
    ap.add_argument("--child-args", default="")
    ap.add_argument("--prefix", default="c")
    ap.add_argument("--mode", default="adaptive", choices=("copy", "adaptive", "best"))
    ap.add_argument("--tp", default="none")
    ap.add_argument("--delay", type=float, default=5.0)
    ap.add_argument("--timeout", type=float, default=90.0)
    ap.add_argument("--parent-timeout", type=float, default=180.0)
    ap.add_argument("--skip-parent", action="store_true")
    ap.add_argument("--logs", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    if a.total < 1 or a.per_key < 1:
        sys.exit("--total and --per-key must be at least 1.")
    master = (HERE / a.master) if not Path(a.master).is_absolute() else Path(a.master)
    child = (HERE / a.child) if not Path(a.child).is_absolute() else Path(a.child)
    env_file = (HERE / a.env) if not Path(a.env).is_absolute() else Path(a.env)
    for label, f in (("parent script", master), ("child script", child)):
        if not f.exists():
            sys.exit(f"{label} not found: {f}")

    creds = read_credentials(env_file)
    needed = math.ceil(a.total / a.per_key)
    if len(creds) < needed:
        sys.exit(
            f"{a.total} nodes at {a.per_key} per credential set need {needed} sets, but {env_file.name} "
            f"holds {len(creds)} (PAT_TOKEN= line followed by an APP_ID= line, commented or not)."
        )

    use_logs = a.logs or not IS_WINDOWS
    logs_dir = HERE / "logs"

    # the plan: (name, source, credential set index)
    plan = []
    for i in range(a.total):
        name = PARENT_NAME if i == 0 else f"{a.prefix}{i:02d}"
        source = None if i == 0 else plan[i - 1][0]
        plan.append((name, source, i // a.per_key))

    print(f"Plan: {a.total} nodes, {a.per_key} per credential set, {needed} sets used "
          f"({len(creds)} available), children in {a.mode.upper()} mode, TP {a.tp}")
    for name, source, k in plan:
        pat, app = creds[k]
        print(f"  {name:<8} {'(parent)' if source is None else '-> ' + source:<14} "
              f"set {k + 1}  APP_ID {app}  PAT {mask(pat)}")
    if a.dry_run:
        return

    preflight_auth()
    py = a.python
    procs = []
    last_set = -1

    def env_for(k):
        env = base_env()
        env["PAT_TOKEN"], env["APP_ID"] = creds[k]
        return env

    try:
        for index, (name, source, k) in enumerate(plan):
            if k != last_set:
                print(f"\n== credential set {k + 1}/{needed} (APP_ID {creds[k][1]}) ==")
                last_set = k
            if index == 0:
                if a.skip_parent:
                    names = list_nodes(py, child)
                    if not names or PARENT_NAME not in names:
                        sys.exit("--skip-parent was given but no running parent was found.")
                    print(f"  {name}: already running")
                    continue
                argv = [py, str(master)] + shlex.split(a.master_args, posix=not IS_WINDOWS)
                limit = a.parent_timeout
            else:
                argv = [py, str(child), name, a.tp, "-s", source, "-m", a.mode]
                argv += shlex.split(a.child_args, posix=not IS_WINDOWS)
                limit = a.timeout
            print(f"  starting {name}" + (f" (subscribes to {source})" if source else "") + " ...", end="", flush=True)
            proc = spawn(name, argv, env_for(k), use_logs, logs_dir)
            procs.append(proc)
            wait_for(name, py, child, proc, limit)
            print(" up")
            if index < a.total - 1:
                time.sleep(a.delay)
    except KeyboardInterrupt:
        print("\nInterrupted.")
        stop(procs, use_logs)
        return

    print(f"\nAll {a.total} nodes are up: " + " -> ".join(n for n, _, _ in plan))
    if not use_logs:
        print("Each node runs in its own window; close a window to stop that node.")
        return
    print(f"Logs: {logs_dir}{os.sep}<name>.log   |   Ctrl+C stops all nodes.")
    try:
        while True:
            time.sleep(5)
            for p in procs:
                if p.poll() is not None:
                    print(f"A node stopped (exit code {p.returncode}); see {p.log_path}")
                    procs.remove(p)
            if not procs:
                return
    except KeyboardInterrupt:
        print("\nStopping all nodes ...")
        stop(procs, use_logs)


def stop(procs, use_logs):
    if not use_logs:
        print("Windows stay open; close them to stop those nodes.")
        return
    for p in reversed(procs):  # leaves first, parent last
        if p.poll() is None:
            p.terminate()
    deadline = time.time() + 10
    for p in procs:
        try:
            p.wait(timeout=max(0.1, deadline - time.time()))
        except subprocess.TimeoutExpired:
            p.kill()


if __name__ == "__main__":
    main()
