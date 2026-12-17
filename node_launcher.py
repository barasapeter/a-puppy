#!/usr/bin/env python3
"""
launch_nodes_fast.py - run the parent and a whole chain of children INSIDE ONE
PROCESS (one asyncio event loop, one task per node). No extra windows, no extra
Python processes, no waiting for a process to boot between nodes.

Same chain as launch_nodes.py:  parent -> c01 -> c02 -> c03 -> ...
Every child subscribes to the node started just before it.

How it works
  * polaris_master.py and polaris_child_beta_a.py are imported as modules and not
    modified. The parent is Bot().run() and every child is Child(name, source).run(),
    each as its own asyncio task.
  * Credentials: every PAT_TOKEN= line followed by an APP_ID= line in .env is one
    set (commented or not), in file order; a set serves --per-key nodes. Each node
    task carries its set in a context variable, and auth.get_ws_url is wrapped so
    that, while it runs, PAT_TOKEN / APP_ID in the environment are that node's set
    (under a lock, restored afterwards). Nothing in .env is changed.
  * Output: the reports are exactly the originals. Every line a node prints is
    shown on the console with the node's name in front ("[c03] ...") and also saved
    unchanged in logs/<name>.log. --show picks which nodes appear on the console.

Limits
  * One mode for all children: copy or adaptive. (best / lock need per-node
    settings that the child file keeps as process-wide globals, so run those as
    separate processes with the child script itself.)
  * If the parent's account is blown / the parent stops, only the parent task ends.
  * This assumes auth.get_ws_url reads PAT_TOKEN / APP_ID from the environment each
    time it is called. If every node ends up on the same account, send me auth.py.

Usage
    python launch_nodes_fast.py                  parent + 19 children = 20 nodes
    python launch_nodes_fast.py --total 85       85 nodes
    python launch_nodes_fast.py --dry-run        show the plan, start nothing
    python launch_nodes_fast.py --skip-parent    the parent is already running
    python launch_nodes_fast.py --mode copy      another mode for the children
    python launch_nodes_fast.py --delay 2        seconds between nodes (default 7)
    python launch_nodes_fast.py --show c03,c07   console shows only those nodes (default: all;
                                                 "none" = logs only). Logs always have everything.
    python launch_nodes_fast.py --status 30      extra status table every 30 s (default off)
Ctrl+C stops everything.

Commands (type in this console while it runs, then Enter)
    stop c05            stop one node (c05 finishes cleanly and leaves the ladder)
    stop c05 c09 c12    stop several       (also: stop c05,c09)
    stop all            stop every node (the launcher exits)
    list                show which nodes are running
    show c03 c07        console shows only those nodes from now on (show all / show none;
                        "show" alone says what is shown). Nothing is lost: logs keep everything.
    tail c03 [N]        print the last N lines (default 40) of c03's output
    view c03 [c07 ...]  open a NEW WINDOW that follows c03's output live, like the
                        original one-window-per-node (Windows; elsewhere prints a tail -f line)
    help                show this list
    quit                stop everything and exit (same as Ctrl+C)
A stopped node cannot be restarted from here; start it again by hand with
polaris_child_beta_a.py. Children further down the chain from a stopped node keep
running but receive no signals until their source is back on the ladder.
"""
import argparse
import asyncio
import contextvars
import importlib.util
import math
import os
import re
import subprocess
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))  # so the bots can `from auth import get_ws_url`
PARENT_NAME = "parent"

PAT_RE = re.compile(r"""^\s*#*\s*PAT_TOKEN\s*=\s*['"]?([^\s'"#]+)""")
APP_RE = re.compile(r"""^\s*#*\s*APP_ID\s*=\s*['"]?([^\s'"#]+)""")

REAL_OUT = sys.stdout
_node = contextvars.ContextVar("node", default=None)  # which node is printing
_cred = contextvars.ContextVar("cred", default=None)  # (PAT_TOKEN, APP_ID) of the node
_env_lock = threading.Lock()


def say(*args):
    print(*args, file=REAL_OUT, flush=True)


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


def preflight_auth():
    auth = HERE / "auth.py"
    if not auth.exists():
        say("  note: auth.py not found next to this script; could not check how credentials are read.")
        return
    text = auth.read_text(encoding="utf-8", errors="replace")
    if re.search(r"override\s*=\s*True", text):
        sys.exit(
            "auth.py calls load_dotenv(override=True): that makes the .env file override the credentials "
            "this launcher sets per node, so every node would use the same set.\n"
            "Change it to load_dotenv() (or override=False) and run again."
        )
    if "PAT_TOKEN" not in text or "APP_ID" not in text:
        say(
            "  note: auth.py does not mention PAT_TOKEN / APP_ID, so it may read the credentials another way.\n"
            "        If every node ends up with the same credentials, send me auth.py."
        )


# ------------------------------------------------------------ output routing
class Router:
    """Replaces sys.stdout / sys.stderr. Every line a node prints is
      * written unchanged to logs/<name>.log, and
      * shown on the console exactly as the node printed it, with the node's name
        in front ("[c03] ..."), so you can see which node a report belongs to.
    `show` is None (all nodes) or a set of node names for the console."""

    def __init__(self, logs_dir, show=None):
        self.logs_dir = logs_dir
        self.show = show
        self.files = {}
        self.partial = {}  # node -> text of an unfinished line
        self.width = 8
        logs_dir.mkdir(exist_ok=True)

    def _file(self, name):
        f = self.files.get(name)
        if f is None:
            f = open(self.logs_dir / f"{name}.log", "w", encoding="utf-8", buffering=1)
            self.files[name] = f
        return f

    def write(self, text):
        name = _node.get() or "_other"
        try:
            self._file(name).write(text)
            if self.show is None or name in self.show:
                buf = self.partial.get(name, "") + text
                *lines, rest = buf.split("\n")
                self.partial[name] = rest
                if lines:
                    tag = f"[{name}]".ljust(self.width + 2)
                    out = "".join(f"{tag} {line}\n" for line in lines)
                    try:
                        REAL_OUT.write(out)
                    except UnicodeEncodeError:  # a console that cannot show emoji
                        enc = getattr(REAL_OUT, "encoding", None) or "ascii"
                        REAL_OUT.write(out.encode(enc, "replace").decode(enc))
                    REAL_OUT.flush()
        except Exception:
            pass
        return len(text)

    def flush(self):
        pass

    def reconfigure(self, **_):
        pass

    def isatty(self):
        return False

    def close_all(self):
        for f in self.files.values():
            try:
                f.close()
            except Exception:
                pass


# -------------------------------------------------------------- module setup
def load_module(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def wrap_get_ws_url(mod):
    """Make mod.get_ws_url use the credentials of the node that calls it."""
    original = mod.get_ws_url

    def wrapper(*args, **kwargs):
        cred = _cred.get()
        if cred is None:
            return original(*args, **kwargs)
        with _env_lock:
            old = (os.environ.get("PAT_TOKEN"), os.environ.get("APP_ID"))
            os.environ["PAT_TOKEN"], os.environ["APP_ID"] = cred
            try:
                return original(*args, **kwargs)
            finally:
                for key, value in zip(("PAT_TOKEN", "APP_ID"), old):
                    if value is None:
                        os.environ.pop(key, None)
                    else:
                        os.environ[key] = value

    mod.get_ws_url = wrapper


def spawn(name, cred, coro):
    """Create the node's task with the node's name / credentials in its context."""
    t1, t2 = _node.set(name), _cred.set(cred)
    try:
        return asyncio.create_task(coro, name=name)
    finally:
        _node.reset(t1)
        _cred.reset(t2)


# ---------------------------------------------------------------------- run
async def run_parent(bot):
    try:
        await bot.run()
    except SystemExit:
        print("[launcher] the parent stopped itself (target / account); children keep running")


async def wait_parent(child_mod, task, timeout):
    deadline = time.monotonic() + timeout
    while True:
        try:
            await child_mod.fetch_nodes(timeout=2)
            return
        except Exception:
            pass
        if task is not None and task.done():
            sys.exit("The parent task stopped before its ladder came up; see logs/parent.log")
        if time.monotonic() > deadline:
            sys.exit(f"Timed out after {timeout:.0f}s waiting for the parent's ladder.")
        await asyncio.sleep(0.3)


def status_line(name, step, wins, losses, net):
    total = wins + losses
    rate = f"{wins / total * 100:3.0f}%" if total else " n/a"
    return f"  {name:<8} step {step if step is not None else '-':>3}  {wins:>3}W {losses:>3}L {rate}  net {net:+8.2f}"


async def amain(a, plan, creds, master_mod, child_mod):
    tasks, children = {}, {}
    bot = None

    # one mode for every child (module-wide settings of the child file)
    child_mod.INVERSION_ENABLED = a.mode == "adaptive"
    child_mod.BEST_MODE = False
    child_mod.LOCKIN_MODE = False
    child_mod.TARGET_PL = child_mod.parse_tp(a.tp)

    if a.skip_parent:
        try:
            nodes = await child_mod.fetch_nodes(timeout=5)
        except Exception:
            sys.exit("--skip-parent was given but no running parent was found.")
        if PARENT_NAME not in {n["name"] for n in nodes}:
            sys.exit("--skip-parent was given but no running parent was found.")
        say("  parent: already running")
    else:
        bot = master_mod.Bot()
        tasks[PARENT_NAME] = spawn(PARENT_NAME, creds[0], run_parent(bot))
        say("  starting parent ...")
        await wait_parent(child_mod, tasks[PARENT_NAME], a.parent_timeout)
        say("  parent up")

    started = time.monotonic()
    for name, source, k in plan[1:]:
        child = child_mod.Child(name, source)
        children[name] = child
        tasks[name] = spawn(name, creds[k], child.run())
        deadline = time.monotonic() + a.timeout
        while child.step is None:
            if tasks[name].done():
                sys.exit(f"'{name}' stopped before it joined the ladder; see logs/{name}.log")
            if time.monotonic() > deadline:
                sys.exit(f"Timed out after {a.timeout:.0f}s waiting for '{name}' to join the ladder.")
            await asyncio.sleep(0.05)
        say(f"  {name} up (step {child.step}, set {k + 1})")
        if a.delay > 0:
            await asyncio.sleep(a.delay)

    say(f"\nAll {len(plan)} nodes are up in {time.monotonic() - started:.0f}s: "
        f"{plan[0][0]} -> ... -> {plan[-1][0]}")
    say(f"Reports below are prefixed with the node name; logs: {a.logs_dir}{os.sep}<name>.log   |   Ctrl+C stops all nodes.")

    # ---- commands typed in the console ------------------------------------
    commands = asyncio.Queue()
    loop = asyncio.get_running_loop()

    def read_stdin():
        try:
            for line in sys.__stdin__:
                loop.call_soon_threadsafe(commands.put_nowait, line.strip())
        except Exception:
            pass

    threading.Thread(target=read_stdin, daemon=True).start()
    order = [n for n, _, _ in plan]

    def running():
        return [n for n in order if n in tasks and not tasks[n].done()]

    async def stop_node(name):
        task = tasks.get(name)
        if task is None:
            say(f"  '{name}' is not one of the nodes (see: list)")
            return
        if task.done():
            say(f"  {name}: already stopped")
            return
        below = [n for n in order[order.index(name) + 1:] if n in tasks and not tasks[n].done()]
        child = children.get(name)
        if child is not None and getattr(child, "stop", None) is not None:
            child.stop.set()  # the child's own clean shutdown (same path as a reached take profit)
        else:
            task.cancel()
        done, _ = await asyncio.wait({task}, timeout=10)
        if not done:
            task.cancel()
            await asyncio.wait({task}, timeout=5)
        say(f"  {name}: stopped" + (f" ({len(below)} node(s) further down the chain now have no source: "
                                    f"{below[0]}{'...' if len(below) > 1 else ''})" if below else ""))

    async def handle(line):
        words = line.replace(",", " ").split()
        if not words:
            return False
        cmd, args = words[0].lower(), words[1:]
        if cmd == "stop":
            if not args:
                say("  usage: stop <name> [name ...]   or   stop all")
            elif args[0].lower() == "all":
                for n in reversed(running()):
                    await stop_node(n)
            else:
                for n in args:
                    await stop_node(n)
        elif cmd == "list":
            alive = running()
            say(f"  {len(alive)} running: " + (" ".join(alive) if alive else "none"))
            gone = [n for n in order if n in tasks and tasks[n].done()]
            if gone:
                say(f"  stopped: {' '.join(gone)}")
        elif cmd == "show":
            router = getattr(a, "router", None)
            if router is None:
                say("  console filter not available")
            elif not args:
                say("  console shows: " + ("all nodes" if router.show is None else
                                           (" ".join(sorted(router.show)) or "no nodes")))
            elif args[0].lower() == "all":
                router.show = None
                say("  console shows all nodes")
            elif args[0].lower() == "none":
                router.show = set()
                say("  console shows no nodes (logs keep everything; use: view <name>)")
            else:
                unknown = [n for n in args if n not in order]
                if unknown:
                    say(f"  unknown node(s): {' '.join(unknown)} (see: list)")
                else:
                    router.show = set(args)
                    say("  console shows only: " + " ".join(args))
        elif cmd == "tail":
            router = getattr(a, "router", None)
            if not args or args[0] not in order:
                say("  usage: tail <name> [lines]   (see: list)")
            else:
                try:
                    count = int(args[1]) if len(args) > 1 else 40
                except ValueError:
                    count = 40
                path = a.logs_dir / f"{args[0]}.log"
                try:
                    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()[-count:]
                except OSError:
                    lines = []
                say(f"--- last {len(lines)} lines of {args[0]} ---")
                for ln in lines:
                    say(f"[{args[0]}] {ln}")
                say("--- end ---")
        elif cmd == "view":
            targets = [n for n in args if n in order]
            bad = [n for n in args if n not in order]
            if not args or bad:
                say("  usage: view <name> [name ...]   (see: list)" + (f"  unknown: {' '.join(bad)}" if bad else ""))
            elif len(targets) > 8:
                say("  that would open more than 8 windows; name fewer nodes")
            else:
                for n in targets:
                    path = a.logs_dir / f"{n}.log"
                    if os.name == "nt":
                        subprocess.Popen(
                            ["powershell", "-NoExit", "-Command",
                             f"$Host.UI.RawUI.WindowTitle='{n}'; Get-Content -Wait -Tail 60 -Encoding UTF8 '{path}'"],
                            creationflags=subprocess.CREATE_NEW_CONSOLE,
                        )
                        say(f"  opened a window following {n}")
                    else:
                        say(f"  in another terminal: tail -f {path}")
        elif cmd in ("quit", "exit"):
            return True
        elif cmd in ("help", "?"):
            say("  stop <name>.. | stop all | list | show <name>../all/none | tail <name> [N] | view <name>.. | quit")
        else:
            say(f"  unknown command '{line}' (try: help)")
        return False

    say("Commands: stop <name> | stop all | list | show <name>/all/none | tail <name> | view <name> | help | quit")

    # keep running; handle commands; print a status table now and then
    last = time.monotonic()
    while True:
        try:
            line = await asyncio.wait_for(commands.get(), 1)
        except asyncio.TimeoutError:
            line = None
        if line is not None and await handle(line):
            say("Stopping all nodes ...")
            return
        if not running():
            say("All nodes have stopped.")
            return
        if a.status and time.monotonic() - last >= a.status:
            last = time.monotonic()
            alive = running()
            say(f"\n--- status {time.strftime('%H:%M:%S')} | {len(alive)}/{len(tasks)} nodes running ---")
            if bot is not None:
                say(status_line("parent", 0, bot.wins, bot.losses, bot.net_pl))
            for n, c in children.items():
                tag = "" if not tasks[n].done() else "  (stopped)"
                say(status_line(n, c.step, c.wins, c.losses, c.net_pl) + tag)


def main():
    ap = argparse.ArgumentParser(description="Run the parent and a chain of children in one process.")
    ap.add_argument("--total", type=int, default=20, help="nodes to run, parent included")
    ap.add_argument("--per-key", type=int, default=5, help="nodes served by one credential set")
    ap.add_argument("--env", default=".env")
    ap.add_argument("--master", default="polaris_master.py")
    ap.add_argument("--child", default="polaris_child_beta_a.py")
    ap.add_argument("--prefix", default="c")
    ap.add_argument("--mode", default="adaptive", choices=("copy", "adaptive"))
    ap.add_argument("--tp", default="none")
    ap.add_argument("--delay", type=float, default=7.0, help="seconds to wait after each node is up before starting the next (default 7)")
    ap.add_argument("--timeout", type=float, default=30.0, help="seconds for a child to join the ladder")
    ap.add_argument("--parent-timeout", type=float, default=60.0)
    ap.add_argument("--status", type=float, default=0.0, help="status table every S seconds (0 = off)")
    ap.add_argument("--show", default="all", help='nodes shown on the console: "all" (default), "none" or c01,c02,...')
    ap.add_argument("--skip-parent", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    if a.total < 1 or a.per_key < 1:
        sys.exit("--total and --per-key must be at least 1.")
    pick = lambda p: Path(p) if Path(p).is_absolute() else HERE / p
    master, child, env_file = pick(a.master), pick(a.child), pick(a.env)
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

    plan = []
    for i in range(a.total):
        name = PARENT_NAME if i == 0 else f"{a.prefix}{i:02d}"
        plan.append((name, None if i == 0 else plan[i - 1][0], i // a.per_key))

    say(f"Plan: {a.total} nodes in ONE process, {a.per_key} per credential set, {needed} sets used "
        f"({len(creds)} available), children in {a.mode.upper()} mode, TP {a.tp}")
    for name, source, k in plan:
        pat, app = creds[k]
        say(f"  {name:<8} {'(parent)' if source is None else '-> ' + source:<14} "
            f"set {k + 1}  APP_ID {app}  PAT {mask(pat)}")
    if a.dry_run:
        return

    preflight_auth()
    a.logs_dir = HERE / "logs"
    show = None if a.show.strip().lower() == "all" else {
        n.strip() for n in a.show.split(",") if n.strip() and n.strip().lower() != "none"
    }
    router = Router(a.logs_dir, show)
    router.width = max(len(n) for n, _, _ in plan)
    a.router = router
    say("Console shows the output of: " + ("ALL nodes" if show is None else (" ".join(sorted(show)) or "no nodes")))
    child_mod = load_module(child, child.stem)
    master_mod = load_module(master, master.stem)
    wrap_get_ws_url(child_mod)
    wrap_get_ws_url(master_mod)
    sys.stdout = sys.stderr = router  # from here every bot print goes to its node's log

    try:
        asyncio.run(amain(a, plan, creds, master_mod, child_mod))
    except KeyboardInterrupt:
        say("\nStopping all nodes ...")
    finally:
        sys.stdout, sys.stderr = REAL_OUT, sys.__stderr__
        router.close_all()


if __name__ == "__main__":
    main()
