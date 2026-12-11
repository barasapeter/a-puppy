#!/usr/bin/env python3
"""
check_credentials.py - test every PAT_TOKEN / APP_ID set in .env and report pass / fail.

Keep it next to launch_nodes.py and auth.py. The sets are read exactly like the
launcher reads them (every PAT_TOKEN= line followed by an APP_ID= line is one set,
commented '# PAT_TOKEN=...' or not). Nothing in .env is modified.

Each set is tested in its OWN process, with PAT_TOKEN / APP_ID in that process's
environment only, through the same auth.get_ws_url your nodes call. So a PASS here
means a node on that set can authenticate, and a FAIL shows the same error the node
prints (for example "401 Client Error: Unauthorized").

Two stages per set:
  1. auth   auth.get_ws_url(account_type=...) must return a Deriv WebSocket URL
  2. ws     open that URL and answer a ping  (skip with --no-ws)

Results:
  PASS         both stages worked
  FAIL         the credentials were rejected (HTTP 401 / 403, or Deriv answered with an error)
  RATE-LIMITED HTTP 429: inconclusive, run again later or raise --delay
  ERROR        network problem, timeout or anything else: inconclusive

Usage:
    python check_credentials.py                     test every set
    python check_credentials.py --only 8 9          only sets 8 and 9 (numbers as in the table)
    python check_credentials.py --only 359n8A6oGYeWs3S2wWknm       or by APP_ID
    python check_credentials.py --no-ws             auth stage only (faster, lighter)
    python check_credentials.py --per-key 5 --total 45     show which nodes each set serves
Exit code: 0 if every tested set passed, 1 otherwise.
"""
import argparse
import asyncio
import json
import re
import sys
import time
from pathlib import Path

from launch_nodes import HERE, base_env, mask, preflight_auth, read_credentials

MARK = "RESULT:"


# ------------------------------------------------------- worker (own process)
def worker(account_type, do_ws, timeout):
    """Runs inside the per-set subprocess. Prints one 'RESULT:{json}' line, never the URL."""
    def emit(**kw):
        print(MARK + json.dumps(kw), flush=True)

    sys.path.insert(0, str(HERE))
    try:
        from auth import get_ws_url
        url = get_ws_url(account_type=account_type)
    except (Exception, SystemExit) as error:
        response = getattr(error, "response", None)
        emit(ok=False, stage="auth", status=getattr(response, "status_code", None),
             error=f"{type(error).__name__}: {error}")
        return
    if not url:
        emit(ok=False, stage="auth", status=None, error="auth.get_ws_url returned nothing")
        return
    if not do_ws:
        emit(ok=True, stage="auth")
        return
    try:
        import asyncio
        import websockets

        async def go():
            async with websockets.connect(url, open_timeout=timeout) as ws:
                await ws.send(json.dumps({"ping": 1}))
                return json.loads(await asyncio.wait_for(ws.recv(), timeout))

        data = asyncio.run(go())
    except Exception as error:
        emit(ok=False, stage="ws", status=None, error=f"{type(error).__name__}: {error}", inconclusive=True)
        return
    if isinstance(data, dict) and "error" in data:
        err = data["error"]
        text = err.get("message") if isinstance(err, dict) else str(err)
        emit(ok=False, stage="ws", status=None, error=f"Deriv answered with an error: {text}")
    else:
        emit(ok=True, stage="ws")


# ---------------------------------------------------------------- the sweep
def scrub(text, secrets):
    for s in secrets:
        if s:
            text = text.replace(s, "***")
    return re.sub(r"\s+", " ", text).strip()


async def test_set(py, pat, app, account_type, do_ws, timeout):
    """-> (verdict, detail) for one credential set. Non-blocking: the set runs in its own process."""
    env = base_env()
    env["PAT_TOKEN"], env["APP_ID"] = pat, app
    env.pop("DERIV_CHILD_WS_URL", None)  # that override would bypass auth.py entirely
    argv = [py, str(Path(__file__).resolve()), "--worker", "--account-type", account_type,
            "--timeout", str(timeout)] + ([] if do_ws else ["--no-ws"])
    proc = await asyncio.create_subprocess_exec(
        *argv, env=env, cwd=HERE, stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    try:
        out, err = await asyncio.wait_for(proc.communicate(), timeout * 2 + 15)
    except asyncio.TimeoutError:
        return "ERROR", "timed out"
    finally:
        if proc.returncode is None:  # timed out or cancelled (Ctrl+C): never leave a worker behind
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            await proc.wait()
    stdout, stderr = out.decode("utf-8", "replace"), err.decode("utf-8", "replace")
    result = None
    for line in reversed(stdout.splitlines()):
        if line.startswith(MARK):
            try:
                result = json.loads(line[len(MARK):])
            except ValueError:
                pass
            break
    if result is None:
        tail = scrub((stderr or stdout).strip()[-200:], (pat,)) or f"exit code {proc.returncode}"
        return "ERROR", f"worker gave no result: {tail}"
    if result.get("ok"):
        return "PASS", "authenticated" + (" and answered a ping" if do_ws else "")
    error = scrub(str(result.get("error", "")), (pat,))[:110]
    status = result.get("status")
    if status is None:
        m = re.search(r"\b(4\d\d|5\d\d)\b", error)
        status = int(m.group(1)) if m else None
    if status == 429:
        return "RATE-LIMITED", error
    if result.get("stage") == "auth" and status in (400, 401, 403):
        return "FAIL", error
    if result.get("stage") == "ws" and not result.get("inconclusive"):
        return "FAIL", error
    return "ERROR", error


def node_names(set_index, per_key, total):
    first, last = set_index * per_key, (set_index + 1) * per_key - 1
    if total is not None:
        last = min(last, total - 1)
    if first > last:
        return "-"
    name = lambda i: "parent" if i == 0 else f"c{i:02d}"
    return name(first) if first == last else f"{name(first)}-{name(last)}"


def main():
    ap = argparse.ArgumentParser(description="Test every PAT_TOKEN / APP_ID set in .env.")
    ap.add_argument("--env", default=".env")
    ap.add_argument("--python", default=sys.executable)
    ap.add_argument("--per-key", type=int, default=5, help="nodes per credential set (for the 'nodes' column)")
    ap.add_argument("--total", type=int, default=None, help="nodes in the chain, parent included (optional)")
    ap.add_argument("--account-type", default="demo", help="demo or real (what the nodes use; default demo)")
    ap.add_argument("--only", nargs="+", metavar="SET", help="set numbers or APP_IDs to test")
    ap.add_argument("--no-ws", action="store_true", help="test the auth stage only")
    ap.add_argument("--timeout", type=float, default=20.0, help="seconds per stage")
    ap.add_argument("--concurrency", type=int, default=5, help="sets tested at the same time")
    ap.add_argument("--delay", type=float, default=0.3,
                    help="minimum seconds between the START of two sets (staggers the requests, avoids rate limits)")
    ap.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)  # internal
    a = ap.parse_args()

    if a.worker:
        worker(a.account_type, not a.no_ws, a.timeout)
        return

    env_file = Path(a.env) if Path(a.env).is_absolute() else HERE / a.env
    creds = read_credentials(env_file)
    if not creds:
        sys.exit(f"No PAT_TOKEN= / APP_ID= pairs found in {env_file}.")
    if not (HERE / "auth.py").exists():
        sys.exit(f"auth.py not found in {HERE}: it is what the nodes use to authenticate, so it is what is tested.")
    preflight_auth()  # auth.py must let the process environment win over .env

    chosen = list(range(len(creds)))
    if a.only:
        wanted = {w.strip(",").lower() for w in a.only}
        chosen = [k for k, (_, app) in enumerate(creds) if str(k + 1) in wanted or app.lower() in wanted]
        if not chosen:
            sys.exit(f"Nothing matches {' '.join(a.only)}. Sets: "
                     + ", ".join(f"{k + 1}={app}" for k, (_, app) in enumerate(creds)))

    print(f"Testing {len(chosen)} of {len(creds)} credential set(s) from {env_file.name} "
          f"({a.account_type} account, {'auth only' if a.no_ws else 'auth + websocket ping'}) ...\n")
    print(f"{'set':>3}  {'APP_ID':<24} {'PAT':<12} {'nodes':<12} {'result':<13} detail")
    print("-" * 100)
    results = {}

    async def sweep():
        loop = asyncio.get_running_loop()
        sem = asyncio.Semaphore(max(1, a.concurrency))
        start_lock, last_start = asyncio.Lock(), [0.0]

        async def one(k):
            pat, app = creds[k]
            async with sem:
                async with start_lock:  # stagger the starts, the tests themselves overlap
                    wait = last_start[0] + a.delay - loop.time()
                    if wait > 0:
                        await asyncio.sleep(wait)
                    last_start[0] = loop.time()
                verdict, detail = await test_set(a.python, pat, app, a.account_type, not a.no_ws, a.timeout)
            results[k] = verdict
            # rows appear as each set finishes (so not necessarily in set order)
            print(f"{k + 1:>3}  {app:<24} {mask(pat):<12} {node_names(k, a.per_key, a.total):<12} "
                  f"{verdict:<13} {detail}", flush=True)

        await asyncio.gather(*(one(k) for k in chosen))

    started = time.time()
    try:
        asyncio.run(sweep())
    except KeyboardInterrupt:
        sys.exit("\nInterrupted.")
    elapsed = time.time() - started

    print("-" * 100)
    count = lambda v: sum(1 for x in results.values() if x == v)
    print(f"PASS {count('PASS')} | FAIL {count('FAIL')} | RATE-LIMITED {count('RATE-LIMITED')} | "
          f"ERROR {count('ERROR')}   ({len(chosen)} set(s) in {elapsed:.1f}s)")
    failed = sorted(k for k, v in results.items() if v == "FAIL")
    if failed:
        print("\nRejected credentials - nodes on these sets cannot trade until fixed in .env:")
        for k in failed:
            print(f"  set {k + 1}  APP_ID {creds[k][1]}  ->  nodes {node_names(k, a.per_key, a.total)}")
        print("Restarting those nodes will not help while the credentials are rejected.")
    if count("RATE-LIMITED") or count("ERROR"):
        print("\nRATE-LIMITED / ERROR are inconclusive: run again (or with a bigger --delay) before trusting them.")
    sys.exit(0 if all(v == "PASS" for v in results.values()) else 1)


if __name__ == "__main__":
    main()
