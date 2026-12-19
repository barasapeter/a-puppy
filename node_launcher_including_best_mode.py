#!/usr/bin/env python3
"""
launch_nodes.py - start the parent and a whole chain of children in one go.

What it automates (the manual procedure):
  1. start the parent:                      python polaris_master.py
  2. start child 1 subscribed to 'parent', child 2 subscribed to child 1, ...
     no take profit, each non-best child subscribing to the LATEST node that is
     running (the chain parent -> c01 -> c02 -> ...). The children are split so
     that as many DIFFERENT configurations as possible run side by side:
       * the first half of the children: adaptive inversion (--mode)
       * then half of the remaining children: BEST mode, each with its own window
         N: the first gets N = 20 (--best-start) and every following best child
         N + 5 (--best-step): 20, 25, 30, ... Best children follow ALL running
         nodes (they take no source), so no two of them share a configuration
         and none of them ever ranks a clone of itself.
       * then LOCK-IN children over the SAME ranges: N = 20, 25, 30, ... again,
         as many as there are best children (--lock-count); each locks onto a
         leader for --lock-trades trades. A lock child differs from the best child
         with the same N (different mode), so they may copy each other
       * the rest, once both ranges have run out: --rest-mode (default adaptive)
     The plan is checked before anything starts: no two best / lock children may
     share a configuration (mode + window), and every window must be within the
     child's 1-200 limit, or the launcher refuses.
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
    python launch_nodes.py --mode copy           another mode for the first half
    python launch_nodes.py --best-share 1        ALL the remaining children in best mode
    python launch_nodes.py --best-share 0        no best children (all use --mode)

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
    --mode M           copy | adaptive for the first half of the children (default adaptive)
    --best-share F     fraction of the REMAINING children (after the first half) that
                       run best mode, 0 to 1 (default 0.5; rounded up)
    --best-start N     window N of the first best child (default 20)
    --best-step N      N grows by this much for each following best child (default 5)
    --best-min-rate P  minimum win rate in percent, 0-100, for the best children (default 60;
                       0 = no minimum). Passed on the command line so no child asks for it
    --lock-count N     lock-in children after the best ones, N = best-start, best-start +
                       best-step, ... again (default: as many as best children; 0 = none)
    --lock-trades K    trades copied per lock for the lock children (default 5)
    --rest-mode M      copy | adaptive for the children left over (default adaptive)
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
MAX_WINDOW = 200  # the child's limit for a best-mode window (BROADCAST_RECENT)


# ---------------------------------------------------------------- the split
def build_plan(total, per_key, prefix, mode, rest_mode, best_share, best_start, best_step,
               lock_count=None):
    """[(name, source, credential set, mode, window)], parent first.

    Children: first half = `mode`; of the remaining half, `best_share` (rounded up)
    run best mode with windows best_start, best_start + best_step, ...; then
    `lock_count` (default: as many as best children, limited to what is left) run
    LOCK-IN over the same windows; the rest run `rest_mode`. Best and lock children
    take no source (they follow every running node); every other child subscribes
    to the node launched just before it."""
    children = total - 1
    first = children // 2
    remaining = children - first
    n_best = min(remaining, math.ceil(remaining * best_share - 1e-9))
    n_lock = n_best if lock_count is None else lock_count
    n_lock = max(0, min(n_lock, remaining - n_best))
    plan = [(PARENT_NAME, None, 0, None, None)]
    for i in range(1, total):
        name = f"{prefix}{i:02d}"
        k = i // per_key
        if i <= first:
            plan.append((name, plan[i - 1][0], k, mode, None))
        elif i <= first + n_best:
            plan.append((name, None, k, "best", best_start + best_step * (i - first - 1)))
        elif i <= first + n_best + n_lock:  # the same range again, in lock-in mode
            plan.append((name, None, k, "lock", best_start + best_step * (i - first - n_best - 1)))
        else:
            plan.append((name, plan[i - 1][0], k, rest_mode, None))
    return plan


def check_plan(plan):
    """Refuse a plan in which two best / lock children could share a configuration (a
    child ignores a clone of itself, so a duplicate would be wasted) or whose window
    the child would reject. Best and lock children with the same window are fine: the
    mode is part of the configuration."""
    follow = [(m, w) for _, _, _, m, w in plan if m in ("best", "lock")]
    if len(set(follow)) != len(follow):
        sys.exit(f"Best / lock children must all differ in (mode, window), got {follow}.")
    bad = sorted({w for _, w in follow if not 1 <= w <= MAX_WINDOW})
    if bad:
        sys.exit(
            f"Best / lock window(s) {bad} outside 1-{MAX_WINDOW}: lower --best-step / "
            f"--best-start, or run fewer best / lock children."
        )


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
    ap.add_argument("--mode", default="adaptive", choices=("copy", "adaptive"))
    ap.add_argument("--rest-mode", default="adaptive", choices=("copy", "adaptive"))
    ap.add_argument("--best-share", type=float, default=0.5)
    ap.add_argument("--best-start", type=int, default=20)
    ap.add_argument("--best-step", type=int, default=5)
    ap.add_argument("--best-min-rate", default="60")
    ap.add_argument("--lock-count", type=int, default=None)
    ap.add_argument("--lock-trades", type=int, default=5)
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
    if not 0 <= a.best_share <= 1:
        sys.exit("--best-share must be between 0 and 1.")
    if a.best_step < 1:
        sys.exit("--best-step must be at least 1 (every best child needs its own window).")
    try:
        if not 0 <= float(a.best_min_rate) <= 100:
            raise ValueError
    except ValueError:
        sys.exit("--best-min-rate must be a number from 0 to 100.")
    if a.lock_count is not None and a.lock_count < 0:
        sys.exit("--lock-count cannot be negative.")
    if not 1 <= a.lock_trades <= 1000:
        sys.exit("--lock-trades must be a whole number from 1 to 1000.")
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

    # the plan: (name, source, credential set index, mode, best window)
    plan = build_plan(a.total, a.per_key, a.prefix, a.mode, a.rest_mode,
                      a.best_share, a.best_start, a.best_step, a.lock_count)
    check_plan(plan)
    counts = {}
    for _, _, _, m, _ in plan[1:]:
        counts[m] = counts.get(m, 0) + 1

    print(f"Plan: {a.total} nodes, {a.per_key} per credential set, {needed} sets used "
          f"({len(creds)} available), TP {a.tp}")
    print("Children: " + ", ".join(f"{n} {m.upper()}" for m, n in counts.items()))
    for name, source, k, m, window in plan:
        pat, app = creds[k]
        if source is not None:
            link = "-> " + source
        elif m in ("best", "lock"):
            link = "follows ALL"
        else:
            link = "(parent)"
        kind = "" if m is None else (f"{m} N={window}" if m in ("best", "lock") else m)
        print(f"  {name:<8} {link:<14} {kind:<13} "
              f"set {k + 1}  APP_ID {app}  PAT {mask(pat)}")
    if a.dry_run:
        return

    preflight_auth()
    py = a.python

    # A name that is already on the ladder belongs to a node from an earlier launch that
    # is still running. The new child with that name would refuse to start ("The name
    # ... is already on the ladder"), yet wait_for() would see the OLD node and report
    # the new one as up. So stop here, before anything is started.
    running = list_nodes(py, child)
    if running:
        planned = {p[0] for p in plan[1:]} | ({PARENT_NAME} if not a.skip_parent else set())
        clash = sorted(planned & running)
        if clash:
            sys.exit(
                "\nThese nodes are ALREADY running (left over from an earlier launch): "
                + ", ".join(clash)
                + ".\nClose their windows (or stop that launcher with Ctrl+C), check with "
                f"'python {child.name} --list' that the ladder is empty, then run again.\n"
                "To start a second set next to them instead, use another --prefix "
                "(and --skip-parent)."
            )
    procs = []
    last_set = -1

    def env_for(k):
        env = base_env()
        env["PAT_TOKEN"], env["APP_ID"] = creds[k]
        return env

    try:
        for index, (name, source, k, child_mode, window) in enumerate(plan):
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
            elif child_mode in ("best", "lock"):
                # no -s: a best / lock child follows EVERY running node (a -s would only
                # make that node its 'selected' one and add one more difference to its
                # config). -w, -r (and -k for lock) are ALWAYS given: a child that lacks
                # one asks for it on its console and the launcher would sit waiting.
                argv = [py, str(child), name, a.tp, "-m", child_mode, "-w", str(window),
                        "-r", a.best_min_rate]
                if child_mode == "lock":
                    argv += ["-k", str(a.lock_trades)]
                argv += shlex.split(a.child_args, posix=not IS_WINDOWS)
                limit = a.timeout
            else:
                argv = [py, str(child), name, a.tp, "-s", source, "-m", child_mode]
                argv += shlex.split(a.child_args, posix=not IS_WINDOWS)
                limit = a.timeout
            if child_mode in ("best", "lock"):
                what = f" ({child_mode} mode, N={window}, follows all nodes)"
            else:
                what = f" ({child_mode}, subscribes to {source})" if source else ""
            print(f"  starting {name}{what} ...", end="", flush=True)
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

    print(f"\nAll {a.total} nodes are up: " + " -> ".join(p[0] for p in plan))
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