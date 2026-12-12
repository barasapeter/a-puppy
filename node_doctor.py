#!/usr/bin/env python3
"""
node_doctor.py - check the running nodes, find the unhealthy ones, restart them.

Companion to launch_nodes.py (keep it in the same folder, it imports from it).
Use the SAME --per-key / --prefix / --mode / --tp / --child-args you launched
with: that is how each node's identity is rebuilt on restart:

    node i  -> name  parent, c01, c02, ...
            -> subscribes to node i-1
            -> credential set  i // per_key   (the same set it had at launch)

A restarted node comes back with its own name, source and PAT_TOKEN / APP_ID.
Nothing in .env is modified.

Needs:  pip install psutil      (websockets is already needed by the bots)

HOW A NODE IS JUDGED (all checks run together, ~10 s):
  1. process   a python process for the node exists
  2. ladder    the node is registered on the ladder
  3. output    the node's console / log is scanned: repeated
               "Deriv connection error" (e.g. 401 Unauthorized) with no
               "connected to Deriv" after it  ->  DERIV
  4. feed      the doctor listens to every node's own feed for --silent
               seconds (default 10). A node that broadcasts no signal while
               its source did  ->  SILENT

STATES
    OK       healthy
    DERIV    cannot connect to Deriv (output shows repeated connection errors)
    SILENT   broadcast no signal in --silent s although its source did
    HUNG     process running but NOT on the ladder
    ORPHAN   on the ladder but no process of ours found
    DOWN     no process and not on the ladder
    STARVED  silent only because a node upstream is silent/unhealthy (not its fault,
             not restarted by 'bad')
    QUIET    the parent itself broadcast nothing in the window (not restarted by 'bad')
    STALE    OK, but its log file (--logs mode) is older than --stale s

'bad' = DERIV, SILENT, HUNG, ORPHAN, DOWN.

USAGE
    python node_doctor.py                      interactive: table, then asks to restart the bad ones
    python node_doctor.py --check              print the table, exit code 1 if any node is bad
    python node_doctor.py --fix                check, then ask to restart the bad ones (-y: no asking)
    python node_doctor.py --restart "c35, c36, c37-c40"      restart exactly these, no health check
    python node_doctor.py --restart bad -y

SELECTORS (interactive 'r' and --restart; commas or spaces)
    c03 | 3 | parent       one node (number = position in the chain, parent = 0)
    c03-c06                a range
    c03+                   c03 and everything after it
    app:APP_ID             every node on that APP_ID
    set:N                  every node on credential set N (1-based, as in the table)
    bad | all

Where the output comes from: with --logs (or on Linux/macOS) from logs/<name>.log;
otherwise, on Windows, by reading each node's console window (a short helper process
attaches to the node's console and copies its text; nothing is sent to the node).
"""
import argparse
import asyncio
import json
import math
import os
import re
import shlex
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

try:
    import psutil
except ImportError:
    sys.exit("This tool needs psutil:   pip install psutil")

try:
    import websockets
except ImportError:
    websockets = None

from node_launcher import (  # noqa: E402  (reuse the launcher's own logic)
    HERE, IS_WINDOWS, PARENT_NAME, base_env, mask, preflight_auth, read_credentials,
)

LADDER_RE = re.compile(r"^\s*\[\d+\]\s+(\S+)\s+step\s+(\d+)", re.M)
BAD = {"DERIV", "SILENT", "HUNG", "ORPHAN", "DOWN"}
RESTART_MARK = "===== restarted by node_doctor"
CONSOLE_LINES = 300
DEFAULT_REASON = {
    "HUNG": "process running but not on the ladder",
    "ORPHAN": "on the ladder but no process of ours found",
    "DOWN": "no process and not on the ladder",
    "STARVED": "silent only because a node upstream is silent or unhealthy",
    "STALE": "log file not written for a long time",
}


# ----------------------------------------------------------------- helpers
def tail(path, lines=12):
    """Last `lines` lines of a text file, reading only the end of it."""
    try:
        with open(path, "rb") as f:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            f.seek(max(0, size - 262144))
            data = f.read().decode("utf-8", errors="replace")
        return "\n".join(data.splitlines()[-lines:])
    except OSError:
        return ""


def ranges(ctx, idxs):
    """[3,4,5,9] -> 'c03-c05, c09' (the result is also a valid selector list)."""
    idxs = sorted(idxs)
    out, i = [], 0
    while i < len(idxs):
        j = i
        while j + 1 < len(idxs) and idxs[j + 1] == idxs[j] + 1:
            j += 1
        out.append(ctx.names[idxs[i]] if i == j else f"{ctx.names[idxs[i]]}-{ctx.names[idxs[j]]}")
        i = j + 1
    return ", ".join(out)


def child_constants(child):
    """PARENT_URL and FEED_TOKEN as written in the child script (None if not found)."""
    try:
        text = child.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None, None

    def grab(name):
        m = re.search(rf'^{name}\s*=\s*["\']([^"\']*)["\']', text, re.M)
        return m.group(1) if m else None

    return grab("PARENT_URL"), grab("FEED_TOKEN")


# ------------------------------------------------------ ladder and feeds
def read_ladder(py, child):
    """Fallback: {name: step} from the child's own --list, or None."""
    try:
        r = subprocess.run(
            [py, str(child), "--list"],
            capture_output=True, text=True, timeout=45, env=base_env(), cwd=HERE,
        )
    except (subprocess.TimeoutExpired, OSError):
        return None
    if r.returncode != 0:
        return None
    return {name: int(step) for name, step in LADDER_RE.findall(r.stdout)}


async def _fetch_registry(url, token):
    async with websockets.connect(url, open_timeout=5) as ws:
        await ws.send(json.dumps({"token": token, "role": "registry", "op": "list"}))
        reply = json.loads(await asyncio.wait_for(ws.recv(), 5))
    if reply.get("type") != "nodes":
        raise RuntimeError(reply.get("message", "unexpected reply from the parent"))
    return reply["nodes"]


async def _watch(targets, token, seconds):
    """Listen to every feed at once for `seconds`; count the 'signal' events of each."""
    loop = asyncio.get_running_loop()
    t_end = loop.time() + seconds + 1.0  # +1s to cover the connect time
    res = {n: {"connected": False, "signals": 0, "error": ""} for n in targets}

    async def one(name, url):
        r = res[name]
        try:
            async with websockets.connect(url, open_timeout=5, ping_interval=None) as ws:
                await ws.send(json.dumps({"token": token, "name": "doctor"}))
                r["connected"] = True
                while True:
                    left = t_end - loop.time()
                    if left <= 0:
                        break
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=left)
                    except asyncio.TimeoutError:
                        break
                    try:
                        msg = json.loads(raw)
                    except ValueError:
                        continue
                    if isinstance(msg, dict) and msg.get("type") == "signal":
                        r["signals"] += 1
        except Exception as error:
            r["error"] = str(error) or type(error).__name__

    await asyncio.gather(*(one(n, u) for n, u in targets.items()))
    return res


def probe(ctx, do_feed):
    """Read the registry and (optionally) watch every feed. -> (nodes|None, feed, error)."""
    async def go():
        nodes = await asyncio.wait_for(_fetch_registry(ctx.parent_url, ctx.token), 15)
        feed = {}
        if do_feed:
            by = {n["name"]: n for n in nodes}
            targets = {}
            for name in ctx.names:
                if name == PARENT_NAME:
                    targets[name] = ctx.parent_url
                elif name in by and by[name].get("host") and by[name].get("port"):
                    targets[name] = f"ws://{by[name]['host']}:{by[name]['port']}"
            feed = await _watch(targets, ctx.token, ctx.a.silent)
        return nodes, feed

    try:
        nodes, feed = asyncio.run(go())
        return nodes, feed, ""
    except Exception as error:
        return None, {}, str(error) or type(error).__name__


# --------------------------------------------------------------- processes
def scan_procs(names, master, child):
    """{node name: [psutil.Process, ...]} for every node process currently running."""
    mbase, cbase = master.name.lower(), child.name.lower()
    found = {n: [] for n in names}
    for p in psutil.process_iter(["pid", "cmdline"]):
        cmd = p.info.get("cmdline") or []
        if len(cmd) < 2 or "python" not in os.path.basename(cmd[0]).lower():
            continue
        args = cmd[1:]
        bases = [os.path.basename(a).lower() for a in args]
        if mbase in bases:
            if PARENT_NAME in found:
                found[PARENT_NAME].append(p)
        elif cbase in bases:
            i = bases.index(cbase)
            if i + 1 < len(args) and args[i + 1] in found:
                found[args[i + 1]].append(p)
    return found


def kill_node(name, procs):
    """Stop a node: its python process(es), their children and, in window mode, its cmd window."""
    targets = set()
    for p in procs:
        targets.add(p)
        try:
            targets.update(p.children(recursive=True))
            parent = p.parent()
            if parent and "cmd" in parent.name().lower() \
                    and f"title {name} &&" in " ".join(parent.cmdline()):
                targets.add(parent)
        except psutil.Error:
            pass
    for p in targets:
        try:
            p.terminate()
        except psutil.Error:
            pass
    _, alive = psutil.wait_procs(list(targets), timeout=8)
    for p in alive:
        try:
            p.kill()
        except psutil.Error:
            pass
    psutil.wait_procs(alive, timeout=3)


def spawn(name, argv, env, use_logs, logs_dir):
    """Start a node detached from this tool, so quitting the doctor does not stop it."""
    if use_logs:
        logs_dir.mkdir(exist_ok=True)
        log_path = logs_dir / f"{name}.log"
        log = open(log_path, "a", encoding="utf-8")
        log.write(f"\n{RESTART_MARK} at {time.strftime('%Y-%m-%d %H:%M:%S')} =====\n")
        log.flush()
        kwargs = {}
        if IS_WINDOWS:
            kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP | 0x00000008  # DETACHED_PROCESS
        else:
            kwargs["start_new_session"] = True
        proc = subprocess.Popen(
            argv, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
            env=env, cwd=HERE, **kwargs,
        )
        proc.log_path = log_path
        return proc
    command = f"title {name} && {subprocess.list2cmdline(argv)}"
    proc = subprocess.Popen(
        f'cmd /s /k "{command}"', env=env, cwd=HERE, creationflags=subprocess.CREATE_NEW_CONSOLE
    )
    proc.log_path = None
    return proc


# ------------------------------------------------------------ node output
def _console_tail_main(pid, nlines=CONSOLE_LINES):
    """Helper process (Windows): attach to another process's console and print its last lines.
    Runs with no console of its own, so attaching never disturbs the doctor's window."""
    if not IS_WINDOWS:
        sys.exit(1)
    import ctypes
    from ctypes import wintypes

    class COORD(ctypes.Structure):
        _fields_ = [("X", wintypes.SHORT), ("Y", wintypes.SHORT)]

    class SMALL_RECT(ctypes.Structure):
        _fields_ = [("Left", wintypes.SHORT), ("Top", wintypes.SHORT),
                    ("Right", wintypes.SHORT), ("Bottom", wintypes.SHORT)]

    class CSBI(ctypes.Structure):
        _fields_ = [("dwSize", COORD), ("dwCursorPosition", COORD), ("wAttributes", wintypes.WORD),
                    ("srWindow", SMALL_RECT), ("dwMaximumWindowSize", COORD)]

    k = ctypes.WinDLL("kernel32", use_last_error=True)
    k.CreateFileW.restype = ctypes.c_void_p
    k.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, ctypes.c_void_p,
                              wintypes.DWORD, wintypes.DWORD, ctypes.c_void_p]
    k.GetConsoleScreenBufferInfo.argtypes = [ctypes.c_void_p, ctypes.POINTER(CSBI)]
    k.ReadConsoleOutputCharacterW.argtypes = [ctypes.c_void_p, wintypes.LPWSTR, wintypes.DWORD,
                                              COORD, ctypes.POINTER(wintypes.DWORD)]
    k.CloseHandle.argtypes = [ctypes.c_void_p]

    k.FreeConsole()
    if not k.AttachConsole(pid):
        sys.exit(2)
    handle = k.CreateFileW("CONOUT$", 0xC0000000, 3, None, 3, 0, None)  # read+write, share rw, open existing
    if handle in (None, ctypes.c_void_p(-1).value):
        sys.exit(3)
    info = CSBI()
    if not k.GetConsoleScreenBufferInfo(handle, ctypes.byref(info)):
        sys.exit(4)
    width = max(1, info.dwSize.X)
    last = info.dwCursorPosition.Y
    first = max(0, last - nlines + 1)
    buf = ctypes.create_unicode_buffer(width + 1)
    count = wintypes.DWORD(0)
    lines = []
    for y in range(first, last + 1):
        if k.ReadConsoleOutputCharacterW(handle, buf, width, COORD(0, y), ctypes.byref(count)):
            lines.append(buf.value[:count.value].rstrip())
    k.CloseHandle(handle)
    k.FreeConsole()
    sys.stdout.buffer.write("\n".join(lines).encode("utf-8", errors="replace"))
    sys.stdout.flush()


def read_console(pids):
    """Last lines shown in the console window the given node process(es) run in, or None."""
    for pid in pids:
        try:
            r = subprocess.run(
                [sys.executable, str(Path(__file__).resolve()), "--read-console", str(pid)],
                stdin=subprocess.DEVNULL, capture_output=True, timeout=20,
                creationflags=0x00000008,  # DETACHED_PROCESS: no console of its own
            )
        except (subprocess.TimeoutExpired, OSError):
            continue
        if r.returncode == 0:
            return r.stdout.decode("utf-8", errors="replace")
    return None


def read_output(ctx, name, procs):
    """Recent output of a node: its log file, or (Windows) its console window. None = unreadable."""
    if ctx.use_logs:
        path = ctx.logs_dir / f"{name}.log"
        return tail(path, CONSOLE_LINES) if path.exists() else None
    if IS_WINDOWS and procs:
        return read_console([p.pid for p in procs])
    return None


def analyse_output(text, min_fails):
    """Reason string if the output shows Deriv failing right now, else None.

    Counts the connection failures after the last 'connected to Deriv' line; a node in the
    middle of one quick reconnect (1 failure) is not flagged, a node failing repeatedly is."""
    if RESTART_MARK in text:
        text = text.rsplit(RESTART_MARK, 1)[1]
    fails, last = 0, ""
    for line in text.splitlines():
        if "[Child] connected to Deriv" in line:
            fails, last = 0, ""
        elif "Deriv connection error:" in line:
            fails += 1
            last = line.split("error:", 1)[1].strip()
        elif "Deriv connection closed" in line:
            fails += 1
            last = "connection closed"
    return last[:90] if fails >= min_fails else None


# ------------------------------------------------------------------ context
class Ctx:
    def __init__(self, a):
        def path(p):
            return Path(p) if Path(p).is_absolute() else HERE / p

        self.a = a
        self.py = a.python
        self.master = path(a.master)
        self.child = path(a.child)
        for label, f in (("parent script", self.master), ("child script", self.child)):
            if not f.exists():
                sys.exit(f"{label} not found: {f}")
        self.parent_url, self.token = child_constants(self.child)
        self.creds = read_credentials(path(a.env))
        needed = math.ceil(a.total / a.per_key)
        if len(self.creds) < needed:
            sys.exit(f"{a.total} nodes at {a.per_key} per set need {needed} credential sets, "
                     f"but {a.env} holds {len(self.creds)}.")
        self.use_logs = a.logs or not IS_WINDOWS
        self.logs_dir = HERE / "logs"
        # plan: (name, source, credential set index) - identical to launch_nodes.py
        self.plan = []
        for i in range(a.total):
            name = PARENT_NAME if i == 0 else f"{a.prefix}{i:02d}"
            source = None if i == 0 else self.plan[i - 1][0]
            self.plan.append((name, source, i // a.per_key))
        self.names = [p[0] for p in self.plan]


# ------------------------------------------------------------------- health
def check(ctx, full=True):
    """Judge every node. -> (rows, meta). full=False: processes only (no ladder/output/feed)."""
    a = ctx.a
    procs = scan_procs(ctx.names, ctx.master, ctx.child)
    meta = {"ladder": None, "feed_err": "", "unread": [], "feed_on": False}
    nodes, feed, problems = None, {}, {}

    if full:
        do_out = not a.no_output_check
        do_feed = (not a.no_feed_check) and websockets is not None and ctx.parent_url is not None
        meta["feed_on"] = do_feed
        with ThreadPoolExecutor(max_workers=8) as pool:
            futs = {}
            if do_out:
                for name in ctx.names:
                    if procs[name]:
                        futs[name] = pool.submit(read_output, ctx, name, procs[name])
            if websockets is not None and ctx.parent_url is not None:
                nodes, feed, err = probe(ctx, do_feed)  # takes ~--silent seconds when do_feed
                meta["feed_err"] = err
            else:
                meta["ladder"] = read_ladder(ctx.py, ctx.child)
            for name, fut in futs.items():
                text = fut.result()
                if text is None:
                    meta["unread"].append(ctx.names.index(name))
                else:
                    reason = analyse_output(text, a.deriv_fails)
                    if reason:
                        problems[name] = reason
        if nodes is not None:
            meta["ladder"] = {n["name"]: n.get("step", 0) for n in nodes}
        elif meta["ladder"] is None and websockets is not None:
            meta["ladder"] = None

    ladder = meta["ladder"]
    silent = {n: bool(feed.get(n)) and (not feed[n]["connected"] or feed[n]["signals"] == 0)
              for n in ctx.names}
    states, rows = {}, []
    for idx, (name, source, k) in enumerate(ctx.plan):
        ps = procs[name]
        on = None if ladder is None else (name in ladder)
        reason = ""
        if not full or ladder is None:
            state = "RUNNING?" if ps else "DOWN"
        elif ps and on:
            state = "OK"
        elif ps:
            state = "HUNG"
        elif on:
            state = "ORPHAN"
        else:
            state = "DOWN"

        if state == "OK":
            if name in problems:
                state, reason = "DERIV", f"Deriv connection failing: {problems[name]}"
            elif silent[name]:
                r = feed[name]
                if idx == 0:
                    state = "QUIET"
                    reason = f"broadcast no signal in {a.silent:g}s, so nothing downstream can either"
                elif not r["connected"]:
                    state, reason = "SILENT", f"its feed is unreachable ({r['error']})"
                elif silent[source] or states[source] in BAD or states[source] == "STARVED":
                    state, reason = "STARVED", f"{source} is silent or unhealthy too"
                else:
                    state = "SILENT"
                    reason = (f"broadcast no signal in {a.silent:g}s while {source} "
                              f"broadcast {feed[source]['signals']}")

        age = None
        log = ctx.logs_dir / f"{name}.log"
        if log.exists():
            age = time.time() - log.stat().st_mtime
            if state == "OK" and a.stale > 0 and age > a.stale:
                state = "STALE"

        states[name] = state
        rows.append({
            "idx": idx, "name": name, "source": source, "set": k, "state": state, "reason": reason,
            "step": None if not ladder else ladder.get(name),
            "pids": sorted(p.pid for p in ps), "procs": ps, "age": age,
        })
    return rows, meta


def fmt_age(sec):
    if sec is None:
        return "-"
    sec = int(sec)
    if sec < 90:
        return f"{sec}s"
    if sec < 5400:
        return f"{sec // 60}m"
    return f"{sec // 3600}h"


def credential_hints(ctx, rows):
    """Sets where EVERY node fails to reach Deriv: a restart cannot fix those."""
    hints = []
    for k in sorted({r["set"] for r in rows}):
        members = [r for r in rows if r["set"] == k]
        bad = [r for r in members if r["state"] == "DERIV"]
        if len(bad) >= 2 and len(bad) == len(members):
            hints.append(
                f"credential set {k + 1} (APP_ID {ctx.creds[k][1]}): all {len(members)} nodes "
                f"({ranges(ctx, [r['idx'] for r in members])}) fail to connect to Deriv - "
                f"that points at the PAT_TOKEN / APP_ID itself (expired, revoked, wrong pair). "
                f"Restarting will not fix it; fix the credentials in .env first.")
    return hints


def print_table(ctx, rows, meta):
    ladder = meta["ladder"]
    print()
    if ladder is None:
        print("!! Could not read the ladder (parent not reachable?) - ladder checks are unavailable.")
        if meta["feed_err"]:
            print(f"   ({meta['feed_err']})")
    else:
        extra = sorted(n for n in ladder if n not in set(ctx.names))
        if extra:
            print(f"!! {len(extra)} node(s) on the ladder are NOT covered by this plan: {' '.join(extra)}\n"
                  f"   Run with a larger --total so they are checked and bound to the right credentials.")
    if meta["feed_err"] and ladder is not None:
        print(f"!! feed check failed: {meta['feed_err']}")
    print(f"{'#':>2}  {'node':<8} {'follows':<8} {'set':>3} {'APP_ID':<8} {'state':<9} "
          f"{'step':>5} {'pid':>7} {'log age':>8}")
    print("-" * 70)
    for r in rows:
        pid = ",".join(map(str, r["pids"][:2])) if r["pids"] else "-"
        step = "-" if r["step"] is None else r["step"]
        app = ctx.creds[r["set"]][1]
        print(f"{r['idx']:>2}  {r['name']:<8} {(r['source'] or '-'):<8} {r['set'] + 1:>3} {app:<8} "
              f"{r['state']:<9} {step:>5} {pid:>7} {fmt_age(r['age']):>8}")
    print("-" * 70)

    groups = {}
    for r in rows:
        if r["state"] in ("OK", "RUNNING?"):
            continue
        key = (r["state"], "" if r["state"] == "STARVED" else r["reason"])
        groups.setdefault(key, []).append(r["idx"])
    if groups:
        print("Findings:")
        for (state, reason), idxs in groups.items():
            print(f"  {ranges(ctx, idxs):<16} {state:<8} {reason or DEFAULT_REASON.get(state, '')}")
    for hint in credential_hints(ctx, rows):
        print(f"  !! {hint}")
    if meta["unread"]:
        why = ("no logs/<name>.log file" if ctx.use_logs else
               "its console could not be read (try --logs, or run the doctor from a normal window)")
        print(f"  (output not readable for {ranges(ctx, meta['unread'])}: {why}; the Deriv check was "
              f"skipped for them, the feed check still applied)")

    count = lambda *s: sum(1 for r in rows if r["state"] in s)
    print(f"{count('OK')}/{len(rows)} healthy | bad: {count(*BAD)} | starved: {count('STARVED')}"
          + (f" | stale: {count('STALE')}" if count("STALE") else ""))


# ---------------------------------------------------------------- selectors
def split_selectors(items):
    """'c35, c36, c37-c40' or ['c35,', 'c36', 'c37-c40'] -> ['c35', 'c36', 'c37-c40']."""
    return [t for item in items for t in re.split(r"[,\s]+", item) if t]


def resolve(tokens, ctx, rows):
    tokens = split_selectors(tokens)
    names_l = [n.lower() for n in ctx.names]
    n = len(ctx.names)

    def one(t):
        t = t.strip().lower()
        if t in names_l:
            return names_l.index(t)
        if t.isdigit() and int(t) < n:
            return int(t)
        raise ValueError(f"unknown node '{t}'")

    out = set()
    for t in tokens:
        tl = t.lower()
        if tl == "all":
            out.update(range(n))
        elif tl == "bad":
            out.update(r["idx"] for r in rows if r["state"] in BAD)
        elif tl.startswith("app:"):
            wanted = tl[4:]
            sets = {k for k, (_, app) in enumerate(ctx.creds) if app.lower() == wanted}
            hit = [i for i, (_, _, k) in enumerate(ctx.plan) if k in sets]
            if not sets:
                known = ", ".join(app for _, app in ctx.creds)
                raise ValueError(f"no credential set with APP_ID '{t[4:]}' (known: {known})")
            if not hit:
                raise ValueError(f"APP_ID '{t[4:]}' exists in .env but no node uses it "
                                 f"with --total {ctx.a.total}")
            out.update(hit)
        elif tl.startswith("set:"):
            try:
                k = int(tl[4:]) - 1
            except ValueError:
                raise ValueError(f"bad selector '{t}' (use set:1, set:2, ...)")
            hit = [i for i, (_, _, kk) in enumerate(ctx.plan) if kk == k]
            if not hit:
                raise ValueError(f"no node uses credential set {k + 1}")
            out.update(hit)
        elif tl.endswith("+"):
            out.update(range(one(tl[:-1]), n))
        else:
            try:
                out.add(one(tl))
            except ValueError:
                if "-" not in tl:
                    raise
                a, b = tl.split("-", 1)
                i, j = one(a), one(b)
                out.update(range(min(i, j), max(i, j) + 1))
    return sorted(out)


# ------------------------------------------------------------------ restart
def env_for(ctx, k):
    env = base_env()
    env["PAT_TOKEN"], env["APP_ID"] = ctx.creds[k]
    return env


def build_argv(ctx, idx):
    a = ctx.a
    name, source, _ = ctx.plan[idx]
    if idx == 0:
        return [ctx.py, str(ctx.master)] + shlex.split(a.master_args, posix=not IS_WINDOWS)
    argv = [ctx.py, str(ctx.child), name, a.tp, "-s", source, "-m", a.mode]
    return argv + shlex.split(a.child_args, posix=not IS_WINDOWS)


def wait_ready(ctx, name, proc, timeout, grace=6.0):
    """True once `name` is on the ladder with a live process (after a short grace period)."""
    start = time.time()
    while time.time() - start < timeout:
        if proc.poll() is not None and proc.log_path is not None:
            print(f"\n    '{name}' exited (code {proc.returncode}). Last log lines:\n{tail(proc.log_path)}")
            return False
        ladder = read_ladder(ctx.py, ctx.child)
        if ladder is not None and name in ladder and time.time() - start >= grace:
            return True
        time.sleep(2)
    print(f"\n    timed out after {timeout:.0f}s waiting for '{name}' to appear on the ladder."
          + (f" See {proc.log_path}." if proc.log_path else " Check its window."))
    return False


def verify_deriv(ctx, name):
    """After a restart: does the fresh node reach Deriv? -> failure reason, or None if fine/unknown."""
    if ctx.a.no_output_check:
        return None
    procs = scan_procs([name], ctx.master, ctx.child)[name]
    text = read_output(ctx, name, procs)
    return analyse_output(text, ctx.a.deriv_fails) if text else None


def restart_nodes(ctx, indices, rows, assume_yes=False):
    if not indices:
        print("Nothing selected.")
        return
    by_idx = {r["idx"]: r for r in rows}
    print("\nWill restart (in chain order):")
    for i in indices:
        name, source, k = ctx.plan[i]
        pat, app = ctx.creds[k]
        print(f"  {name:<8} {'(parent)' if source is None else 'follows ' + source:<14} "
              f"set {k + 1}  APP_ID {app}  PAT {mask(pat)}   [{by_idx[i]['state']}]")
    for hint in credential_hints(ctx, rows):
        if any(by_idx[i]["set"] in {int(m.group(1)) - 1 for m in [re.match(r"credential set (\d+)", hint)] if m}
               for i in indices):
            print(f"  !! {hint}")
    if any(by_idx[i]["state"] == "ORPHAN" for i in indices):
        print("  note: ORPHAN = on the ladder but no process of ours found; if it is really running "
              "elsewhere, stop it there first or you will get a duplicate.")
    if 0 in indices and len(indices) < len(ctx.plan):
        print("  note: restarting the parent usually drops every child's feed; consider 'parent+'.")
    elif indices[-1] < len(ctx.plan) - 1 and indices[-1] + 1 not in indices:
        nxt = ctx.names[indices[-1] + 1]
        print(f"  note: {nxt} and the nodes after it follow the restarted node; if they stay "
              f"unhealthy, restart with '{ctx.names[indices[0]]}+'.")
    if not assume_yes and input("Proceed? [y/N] ").strip().lower() != "y":
        print("Cancelled.")
        return

    ok, still_bad = [], {}
    for n_done, i in enumerate(indices):
        name, source, k = ctx.plan[i]
        print(f"\n  {name}: stopping ...", end="", flush=True)
        kill_node(name, by_idx[i]["procs"])
        time.sleep(2)
        print(" starting ...", end="", flush=True)
        proc = spawn(name, build_argv(ctx, i), env_for(ctx, k), ctx.use_logs, ctx.logs_dir)
        limit = ctx.a.parent_timeout if i == 0 else ctx.a.timeout
        if wait_ready(ctx, name, proc, limit):
            print(" up", end="", flush=True)
            time.sleep(ctx.a.verify_wait)
            problem = verify_deriv(ctx, name)
            if problem:
                print(f" - BUT cannot reach Deriv: {problem}")
                if "401" in problem or "nauthor" in problem:
                    print(f"    credential set {k + 1} (APP_ID {ctx.creds[k][1]}) is being rejected; "
                          f"restarting cannot fix that - check its PAT_TOKEN / APP_ID in .env.")
                still_bad[name] = problem
            else:
                print(" and connected")
            ok.append(name)
        else:
            print(f"  {name}: FAILED to come back; continuing with the rest.")
        if n_done < len(indices) - 1:
            time.sleep(ctx.a.delay)
    failed = [ctx.names[i] for i in indices if ctx.names[i] not in ok]
    print(f"\nRestarted OK: {' '.join(n for n in ok if n not in still_bad) or 'none'}"
          + (f"   |   up but no Deriv: {' '.join(still_bad)}" if still_bad else "")
          + (f"   |   failed: {' '.join(failed)}" if failed else ""))


# --------------------------------------------------------------------- main
def detect_total(a):
    """Highest node number seen on the ladder or in running processes, plus the parent."""
    def path(p):
        return Path(p) if Path(p).is_absolute() else HERE / p

    child = path(a.child)
    pat = re.compile(rf"^{re.escape(a.prefix)}(\d+)$")
    found = set(read_ladder(a.python, child) or {}) if child.exists() else set()
    cbase = child.name.lower()
    for p in psutil.process_iter(["cmdline"]):
        cmd = p.info.get("cmdline") or []
        if len(cmd) < 2 or "python" not in os.path.basename(cmd[0]).lower():
            continue
        args = cmd[1:]
        bases = [os.path.basename(x).lower() for x in args]
        if cbase in bases and bases.index(cbase) + 1 < len(args):
            found.add(args[bases.index(cbase) + 1])
    nums = [int(m.group(1)) for n in found if (m := pat.match(n))]
    if not nums:
        sys.exit("Could not detect any nodes (ladder unreachable and no node processes found). "
                 "Pass --total N.")
    total = max(nums) + 1
    print(f"Detected {total} nodes (highest: {a.prefix}{max(nums):02d}). Pass --total to override.")
    return total


def main():
    ap = argparse.ArgumentParser(description="Check nodes and restart the unhealthy ones.")
    ap.add_argument("--total", type=int, default=None,
                    help="nodes in the chain, parent included (default: detect from ladder and processes)")
    ap.add_argument("--per-key", type=int, default=5)
    ap.add_argument("--env", default=".env")
    ap.add_argument("--python", default=sys.executable)
    ap.add_argument("--master", default="polaris_master.py")
    ap.add_argument("--child", default="polaris_child_beta.py")
    ap.add_argument("--master-args", default="")
    ap.add_argument("--child-args", default="")
    ap.add_argument("--prefix", default="c")
    ap.add_argument("--mode", default="adaptive", choices=("copy", "adaptive", "best"))
    ap.add_argument("--tp", default="none")
    ap.add_argument("--delay", type=float, default=5.0, help="seconds between restarts")
    ap.add_argument("--timeout", type=float, default=90.0)
    ap.add_argument("--parent-timeout", type=float, default=180.0)
    ap.add_argument("--logs", action="store_true",
                    help="nodes run with log files (read logs/<name>.log; restart in the background)")
    ap.add_argument("--stale", type=float, default=600.0,
                    help="flag OK nodes whose log is older than this many seconds (0 = off)")
    ap.add_argument("--silent", type=float, default=10.0,
                    help="a node that broadcasts no signal for this many seconds while its source did is SILENT")
    ap.add_argument("--deriv-fails", type=int, default=2,
                    help="Deriv connection failures in a row (no 'connected' after) that make a node DERIV")
    ap.add_argument("--verify-wait", type=float, default=8.0,
                    help="seconds to wait after a restart before checking the node reached Deriv")
    ap.add_argument("--no-output-check", action="store_true", help="do not read the nodes' console/log")
    ap.add_argument("--no-feed-check", action="store_true", help="do not listen to the nodes' feeds")
    ap.add_argument("--check", action="store_true", help="print the health table and exit (1 if any node is bad)")
    ap.add_argument("--fix", action="store_true", help="check, then ask to restart the bad nodes")
    ap.add_argument("--restart", nargs="+", metavar="SEL", help="restart these nodes and exit (no health check)")
    ap.add_argument("-y", "--yes", action="store_true", help="do not ask for confirmation")
    ap.add_argument("--read-console", type=int, help=argparse.SUPPRESS)  # internal helper
    a = ap.parse_args()

    if a.read_console is not None:  # helper mode: print that console's text and exit
        _console_tail_main(a.read_console)
        return
    if a.total is None:
        a.total = detect_total(a)
    if a.total < 1 or a.per_key < 1:
        sys.exit("--total and --per-key must be at least 1.")

    ctx = Ctx(a)
    if not a.no_feed_check and (websockets is None or ctx.parent_url is None):
        print("note: feed check disabled (needs the 'websockets' package and PARENT_URL in the child script).")

    if a.restart:
        preflight_auth()
        tokens = split_selectors(a.restart)
        # your own health check decided what to restart, so skip ours unless 'bad' is used
        rows, meta = check(ctx, full=any(t.lower() == "bad" for t in tokens))
        try:
            sel = resolve(tokens, ctx, rows)
        except ValueError as e:
            sys.exit(str(e))
        restart_nodes(ctx, sel, rows, a.yes)
        return

    if a.check or a.fix:
        rows, meta = check(ctx)
        print_table(ctx, rows, meta)
        bad = [r["idx"] for r in rows if r["state"] in BAD]
        if a.fix and bad:
            preflight_auth()
            print(f"\nUnhealthy: {ranges(ctx, bad)}")
            restart_nodes(ctx, bad, rows, a.yes)
        elif a.fix:
            print("\nNothing to restart.")
        if a.check and bad:
            sys.exit(1)
        return

    preflight_auth()
    help_text = ("\nCommands:  y  restart the unhealthy nodes   |   r <selectors>  restart those   |   "
                 "s  refresh   |   q  quit\n"
                 "Selectors: c03 | 3 | parent | c03-c06 | c03+ (and all after) | app:<APP_ID> | set:<N> | bad | all\n"
                 "           several at once: r c35, c36, c37-c40")
    print(help_text)
    while True:
        rows, meta = check(ctx)
        print_table(ctx, rows, meta)
        bad = [r["idx"] for r in rows if r["state"] in BAD]
        prompt = "\n> "
        if bad:
            print(f"\nUnhealthy: {ranges(ctx, bad)}")
            prompt = f"Restart these {len(bad)} node(s) now? [y = yes | n = no | or another command] > "
        while True:
            try:
                line = input(prompt).strip()
            except (EOFError, KeyboardInterrupt):
                print()
                return
            prompt = "\n> "
            if not line or line.lower() in ("s", "status", "refresh"):
                break
            cmd, *rest = line.split(None, 1)
            cmd = cmd.lower()
            if cmd in ("q", "quit", "exit"):
                return
            if cmd in ("n", "no"):
                print("Not restarting.")
                continue
            if cmd in ("y", "yes"):
                if not bad:
                    print("Nothing is unhealthy. Use 'r <selectors>' to restart specific nodes.")
                    continue
                try:
                    restart_nodes(ctx, bad, rows, assume_yes=True)
                except KeyboardInterrupt:
                    print("\nInterrupted.")
                break
            if cmd in ("r", "restart"):
                if not rest:
                    print("Say which nodes, e.g.  r c35, c36, c37-c40   or   r bad")
                    continue
                try:
                    sel = resolve(rest, ctx, rows)
                except ValueError as e:
                    print(e)
                    continue
                try:
                    restart_nodes(ctx, sel, rows)
                except KeyboardInterrupt:
                    print("\nInterrupted.")
                break
            print(help_text)


if __name__ == "__main__":
    main()
