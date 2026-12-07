import argparse
import asyncio
import json
import math
import os
import re
import sys
import time
import uuid
from urllib.parse import urlsplit
from collections import deque

for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

import requests


def load_secrets():
    try:
        from dotenv import load_dotenv

        load_dotenv()
        return
    except ImportError:
        pass
    path = os.path.join(os.getcwd(), ".env")
    if not os.path.exists(path):
        return
    with open(path, "r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            if key.startswith("export "):
                key = key[7:].strip()
            value = value.strip().strip("'\"")
            os.environ.setdefault(key, value)


load_secrets()
PAT_TOKEN = os.environ.get("CHILD_PAT_TOKEN") or os.environ.get("PAT_TOKEN")
APP_ID = os.environ.get("CHILD_APP_ID") or os.environ.get("APP_ID")
DEMO_ACCOUNT_ID = (
    os.environ.get("CHILD_DEMO_ACCOUNT_ID") or os.environ.get("DEMO_ACCOUNT_ID") or None
)

import websockets

from auth import get_ws_url

try:
    import orjson

    loads = orjson.loads

    def dumps(obj):
        return orjson.dumps(obj).decode()

except ImportError:
    loads = json.loads
    dumps = json.dumps


NAME = os.environ.get("CHILD_NAME") or ""
SOURCE = os.environ.get("CHILD_SOURCE") or ""
def parse_tp(raw):
    text = str(raw).strip().lower()
    if text in ("none", "off", "no"):
        return None
    value = float(text.lstrip("+$").replace(",", ""))
    if not (value > 0):
        raise ValueError("take profit must be positive")
    return value


TARGET_PL = None
if os.environ.get("CHILD_TP") is not None:
    try:
        TARGET_PL = parse_tp(os.environ["CHILD_TP"])
    except ValueError:
        sys.exit('Invalid CHILD_TP (a positive number, or "none").')

PARENT_URL = "ws://127.0.0.1:8765"
FEED_TOKEN = "change-me"
FEED_BIND_HOST = "127.0.0.1"
FEED_ADVERTISE_HOST = "127.0.0.1"
EXTRA_REGISTRY_URLS = [
    u.strip() for u in os.environ.get("EXTRA_PARENT_URLS", "").split(",") if u.strip()
]
RESET_BASE_URL = "https://api.derivws.com/trading/v1/options"
TRADE_HISTORY_SIZE = 100
BEST_WINDOW = 1000
BEST_MIN_TRADES = 2
BEST_MIN_EDGE = 2.0
BEST_SWITCH_MARGIN = 2.0
BEST_SCAN_S = 3.0
BEST_IDLE_S = 90.0
BEST_STATUS_S = 30.0
MODES = ("copy", "adaptive", "best")
MODE = "adaptive"
PARENT_NAME = "parent"
REGISTRY_URL = PARENT_URL
PARENT_URLS = {}
KNOWN_REGISTRIES = []
PARENT_SCAN_PORTS = int(os.environ.get("PARENT_SCAN_PORTS", "20"))
BEST_DISCOVER_S = 15.0


CHILD_ACCOUNT_TYPE = os.environ.get("CHILD_ACCOUNT_TYPE", "demo")
CHILD_WS_URL = os.environ.get("DERIV_CHILD_WS_URL")
CURRENCY = "USD"


STAKE_MODE = os.environ.get("CHILD_STAKE_MODE", "martingale")
FIXED_STAKE = 1.0
MIN_STAKE = 1.0
MAX_STAKE = 1500.0


BASE_STAKE = 1
MARTINGALE_MULTIPLIER = 2
MAX_MARTINGALE_STEPS = 10
RECOVERY_ENABLED = True

MAX_SESSION_LOSS = None
MAX_EVENT_AGE_S = 5.0

BUSY_TIMEOUT_S = 30.0


INVERSION_ENABLED = os.environ.get("CHILD_INVERSION", "on").strip().lower() not in (
    "off", "0", "false", "no",
)
try:
    INVERSION_THRESHOLD = float(os.environ.get("CHILD_THRESHOLD", 46.0))
except ValueError:
    sys.exit("Invalid CHILD_THRESHOLD (must be a number between 0 and 100).")


HYSTERESIS_Z = 1.0
HYSTERESIS_GAP_MIN = 2.0
HYSTERESIS_GAP_MAX = 10.0
HYSTERESIS_GAP_CAP = 15.0
FLIP_GAP_BOOST = 1.0
FLIP_DECAY = 0.97


SMOOTH_PRIOR = 4
STREAK_TARGET_BASE = 3.0
STREAK_TARGET_MAX = 8.0
CONVICTION_PP = 6.0
FLIP_STREAK_BOOST = 1.0
FACTOR_MIN = 1.0
FACTOR_MAX = 12.0
FACTOR_EPS = 0.05


STREAK_BREAK_START = 6
STREAK_BREAK_EVERY = 3
THRESHOLD_MIN = 20.0
THRESHOLD_MAX = 90.0
THRESHOLD_PRECISION = 6

REQ_BUY, REQ_POC, REQ_POC_QUERY = 6005, 6007, 6008

if STAKE_MODE not in ("martingale", "fixed"):
    raise ValueError('STAKE_MODE must be "martingale" or "fixed"')
if TARGET_PL is not None and TARGET_PL <= 0:
    raise ValueError("take profit (TP) must be positive")
if not (0.0 <= THRESHOLD_MIN <= INVERSION_THRESHOLD <= THRESHOLD_MAX <= 100.0):
    raise ValueError(
        f"base threshold must lie inside the bounds [{THRESHOLD_MIN}, {THRESHOLD_MAX}]"
    )
if not (0 <= HYSTERESIS_GAP_MIN <= HYSTERESIS_GAP_MAX <= HYSTERESIS_GAP_CAP):
    raise ValueError("need 0 <= GAP_MIN <= GAP_MAX <= GAP_CAP")
if HYSTERESIS_Z < 0 or FLIP_GAP_BOOST < 0 or not (0 < FLIP_DECAY <= 1):
    raise ValueError("need Z >= 0, FLIP_GAP_BOOST >= 0 and 0 < FLIP_DECAY <= 1")
if SMOOTH_PRIOR < 0 or CONVICTION_PP <= 0 or FLIP_STREAK_BOOST < 0:
    raise ValueError("need SMOOTH_PRIOR >= 0, CONVICTION_PP > 0, FLIP_STREAK_BOOST >= 0")
if not (0 < STREAK_TARGET_BASE <= STREAK_TARGET_MAX) or not (0 < FACTOR_MIN <= FACTOR_MAX):
    raise ValueError("need 0 < TARGET_BASE <= TARGET_MAX and 0 < FACTOR_MIN <= FACTOR_MAX")
if STREAK_BREAK_START < 0 or STREAK_BREAK_EVERY < 1:
    raise ValueError("STREAK_BREAK_START must be >= 0 and STREAK_BREAK_EVERY >= 1")
INVERSE_SIGNAL = {"PUT": "CALL", "CALL": "PUT"}


def _reset_session(pat_token, app_id):
    if not pat_token or not app_id:
        raise ValueError("PAT_TOKEN and APP_ID are required.")
    session = requests.Session()
    session.headers.update(
        {
            "Authorization": f"Bearer {pat_token}",
            "Deriv-App-ID": str(app_id),
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
    )
    return session


def _reset_request(session, method, endpoint):
    response = session.request(method, f"{RESET_BASE_URL}{endpoint}", timeout=30)
    if not response.ok:
        try:
            error = response.json()
        except ValueError:
            error = response.text
        raise RuntimeError(f"Deriv API error ({response.status_code}): {error}")
    if not response.content:
        return {}
    return response.json()


def _reset_find_demo(session, account_id=None):
    result = _reset_request(session, "GET", "/accounts")
    data = result.get("data", [])
    if isinstance(data, dict):
        accounts = data.get("accounts", [data])
    elif isinstance(data, list):
        accounts = data
    else:
        accounts = []
    demo = [a for a in accounts if a.get("account_type") == "demo"]
    if account_id:
        demo = [a for a in demo if a.get("account_id") == account_id]
    if not demo:
        raise RuntimeError("No matching demo account found.")
    if len(demo) > 1:
        raise RuntimeError(
            f"Multiple demo accounts found: {[a.get('account_id') for a in demo]}. "
            "Set DEMO_ACCOUNT_ID."
        )
    return demo[0]


def reset_demo_balance(pat_token, app_id, account_id=None):
    session = _reset_session(pat_token, app_id)
    try:
        account = _reset_find_demo(session, account_id)
        result = _reset_request(
            session, "POST", f"/accounts/{account['account_id']}/reset-demo-balance"
        )
        return account, result
    finally:
        session.close()


def is_balance_error(err):
    if isinstance(err, dict):
        message = str(err.get("message", ""))
        code = str(err.get("code", ""))
    else:
        message, code = str(err), ""
    low = message.lower()
    return (
        "balance is insufficient" in low
        or "insufficient balance" in low
        or code == "InsufficientBalance"
    )


def new_node_entry(name, step):
    return {
        "name": name,
        "step": step,
        "connected": False,
        "downstream": False,
        "recent": deque(maxlen=BEST_WINDOW),
        "seen": deque(maxlen=500),
        "wins": 0,
        "losses": 0,
        "net_pl": 0.0,
        "last_signal": None,
        "last_signal_at": None,
        "connected_at": None,
    }


def _to_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _rate_text(wins, losses):
    total = wins + losses
    if not total:
        return f"n/a ({wins}W {losses}L)"
    return f"{wins / total * 100:.1f}% ({wins}W {losses}L)"


def _round_pct(value):
    return round(float(value), THRESHOLD_PRECISION)


def _pct_text(value):
    text = f"{value:.4f}".rstrip("0")
    if text.endswith("."):
        text += "0"
    return text + "%"


def _signed_pct_text(value):
    if value == 0:
        return "0.0%"
    return ("+" if value > 0 else "-") + _pct_text(abs(value))


def smoothed_rate(wins, losses):
    return 100.0 * (wins + SMOOTH_PRIOR * 0.5) / (wins + losses + SMOOTH_PRIOR)


def dynamic_gap(n, flip_score):
    noise = HYSTERESIS_Z * 50.0 / math.sqrt(max(n, 1))
    gap = min(HYSTERESIS_GAP_MAX, max(HYSTERESIS_GAP_MIN, noise))
    gap *= 1.0 + FLIP_GAP_BOOST * flip_score
    return min(HYSTERESIS_GAP_CAP, gap)


def streak_target(rate_s, inverted, flip_score):
    evidence = (50.0 - rate_s) if inverted else (rate_s - 50.0)
    extra = max(0.0, evidence) / CONVICTION_PP
    return min(
        STREAK_TARGET_MAX, STREAK_TARGET_BASE + extra + FLIP_STREAK_BOOST * flip_score
    )


def dynamic_loss_factor(rate_s, gap, threshold, inverted, position, flip_score):
    target = streak_target(rate_s, inverted, flip_score)
    if inverted:
        need = threshold - (rate_s - gap)
    else:
        need = (rate_s + gap) - threshold
    remaining = max(1.0, target - (position - 1))
    factor = max(0.0, need) / remaining + FACTOR_EPS
    return round(min(FACTOR_MAX, max(FACTOR_MIN, factor)), 2)


class AdaptiveInversion:

    def __init__(self):
        self.virtual_wins = self.virtual_losses = 0
        self.inv_wins = self.inv_losses = 0
        self.noninv_wins = self.noninv_losses = 0
        self.baseline_threshold = _round_pct(INVERSION_THRESHOLD)
        self.active_threshold = self.baseline_threshold
        self.inversion_mode = False
        self.ledger = []


        self._open = {True: [], False: []}
        self.event_id = 0
        self.last_change = None
        self.loss_run = 0
        self.win_run = 0
        self.kick = None
        self.flip_score = 0.0


    def virtual_rate(self):
        total = self.virtual_wins + self.virtual_losses
        return None if total == 0 else self.virtual_wins * 100.0 / total

    def decision_rate(self):
        return smoothed_rate(self.virtual_wins, self.virtual_losses)

    def current_gap(self):
        return _round_pct(
            dynamic_gap(self.virtual_wins + self.virtual_losses, self.flip_score)
        )

    def decide(self):
        previous = self.inversion_mode
        if self.kick is not None:
            self.inversion_mode = self.kick
        elif self.virtual_wins + self.virtual_losses == 0:
            self.inversion_mode = False
        else:
            rate, gap = self.decision_rate(), self.current_gap()
            if rate <= self.active_threshold - gap:
                self.inversion_mode = True
            elif rate >= self.active_threshold + gap:
                self.inversion_mode = False

        if self.inversion_mode != previous:
            self.flip_score += 1.0
        return self.inversion_mode

    def explain(self):
        if self.kick is not None:
            return (
                f"streak breaker: {self.loss_run} straight losses -> "
                f"forcing {'INVERT' if self.kick else 'KEEP'}"
            )
        if self.virtual_wins + self.virtual_losses == 0:
            return "no resolved outcomes yet"
        rate, gap = self.decision_rate(), self.current_gap()
        on_b = self.active_threshold - gap
        off_b = self.active_threshold + gap
        if rate <= on_b:
            return f"decision rate {rate:.1f}% <= ON boundary {on_b:.1f}%"
        if rate >= off_b:
            return f"decision rate {rate:.1f}% >= OFF boundary {off_b:.1f}%"
        return (
            f"decision rate {rate:.1f}% inside band {on_b:.1f}%-{off_b:.1f}%; "
            f"keeping {'INVERT' if self.inversion_mode else 'KEEP'}"
        )


    def unreversed_losses(self, inverted):
        return len(self._open[bool(inverted)])

    def _apply(self, delta):
        before = self.active_threshold
        self.active_threshold = _round_pct(
            min(THRESHOLD_MAX, max(THRESHOLD_MIN, before + delta))
        )
        return _round_pct(self.active_threshold - before)

    def _update_threshold(self, inverted, won):
        inverted = bool(inverted)
        self.kick = None
        self.flip_score *= FLIP_DECAY
        self.event_id += 1

        if won:
            self.win_run += 1
            self.loss_run = 0
            stack = self._open[inverted]
            match = stack.pop() if stack else None
            if match is None:
                self.ledger.append(
                    {
                        "event_id": self.event_id,
                        "kind": "win_no_match",
                        "inverted": inverted,
                        "delta": 0.0,
                        "applied": 0.0,
                        "reverses_event_id": None,
                    }
                )
                self.last_change = {
                    "kind": "win_no_match",
                    "change": 0.0,
                    "intended": 0.0,
                    "entry_inverted": inverted,
                    "position": 0,
                }
                return
            intended = -float(match["applied"])
            applied = self._apply(intended)
            self.ledger.append(
                {
                    "event_id": self.event_id,
                    "kind": "reversal",
                    "inverted": inverted,
                    "delta": intended,
                    "applied": applied,
                    "factor": float(match["factor"]),
                    "reverses_event_id": match["event_id"],
                    "position": match["position"],
                }
            )
            self.last_change = {
                "kind": "reversal",
                "change": applied,
                "intended": intended,
                "entry_inverted": inverted,
                "position": match["position"],
                "factor": float(match["factor"]),
            }
            return

        self.loss_run += 1
        self.win_run = 0
        position = self.unreversed_losses(inverted) + 1
        factor = dynamic_loss_factor(
            self.decision_rate(),
            self.current_gap(),
            self.active_threshold,
            inverted,
            position,
            self.flip_score,
        )
        intended = -factor if inverted else factor
        applied = self._apply(intended)
        event = {
            "event_id": self.event_id,
            "kind": "loss",
            "inverted": inverted,
            "delta": intended,
            "applied": applied,
            "factor": factor,
            "position": position,
        }
        self.ledger.append(event)
        self._open[inverted].append(event)
        self.last_change = {
            "kind": "loss",
            "change": applied,
            "intended": intended,
            "entry_inverted": inverted,
            "position": position,
            "factor": factor,
        }

        if (
            STREAK_BREAK_START > 0
            and self.loss_run >= STREAK_BREAK_START
            and (self.loss_run - STREAK_BREAK_START) % STREAK_BREAK_EVERY == 0
        ):
            self.kick = not inverted

    def change_text(self):
        info = self.last_change
        if info is None:
            return "none yet"
        change, intended = info["change"], info["intended"]
        clamp = (
            ""
            if abs(change - intended) < 5e-7
            else f" (wanted {_signed_pct_text(intended)}; stopped at the bound)"
        )
        side = "inverted" if info["entry_inverted"] else "normal"
        if info["kind"] == "loss":
            return f"{_signed_pct_text(change)}{clamp} (loss #{info['position']} outstanding, {side}: factor {info['factor']:.2f})"
        if info["kind"] == "reversal":
            return f"{_signed_pct_text(change)}{clamp} (win reversed loss #{info['position']} {side} factor {info['factor']:.2f})"
        return f"0.0% (win: no unreversed {side} loss exists)"


    def record_result(self, order, status):
        if order is None or status not in ("won", "lost"):
            return
        won = status == "won"
        inverted = bool(order["inverted"])


        if won != inverted:
            self.virtual_wins += 1
        else:
            self.virtual_losses += 1

        if inverted:
            if won:
                self.inv_wins += 1
            else:
                self.inv_losses += 1
        else:
            if won:
                self.noninv_wins += 1
            else:
                self.noninv_losses += 1

        self._update_threshold(inverted, won)


class Reporter:

    def __init__(self, child):
        self.c = child

    def resolved(self, poc, contract_id, status, profit, order):
        c = self.c
        order = order or {}
        decided = c.wins + c.losses
        win_rate = c.wins / decided * 100 if decided else 0

        target_status = (
            f"✅ [1] [BSKT {c.net_pl:.2f} USD]"
            if c.tp_reached
            else ("⏰" if TARGET_PL is not None else "none")
        )
        emoji = "❗" * c.loss_streak if status == "lost" else "🏆" * c.win_streak
        emoji += (
            f" [C{'L' if c.loss_streak else 'W'}S "
            f"{c.loss_streak or c.win_streak}]"
        )

        print(
            f"\nEntry {poc.get('entry_spot')} -> Exit {poc.get('exit_spot')} | "
            f"Buy {poc.get('buy_price', order.get('stake'))} | "
            f"Signal {order.get('signal', 'n/a')}"
            + (
                f" (from {order.get('node') or order.get('parent')}: "
                f"{order.get('parent')} INVERTED)"
                if order.get("inverted")
                else (f" (from {order['node']})" if order.get("node") else "")
            )
        )
        print(f"==========================================={emoji}")
        print(f"   TRADE RESOLVED | ID: {contract_id}    [URSVD {c.unresolved}]")
        print(
            f"   Result: {str(status).upper()}  MXLS{c.longest_loss} MXWS{c.longest_win}"
        )
        print(f"   Current P&L: {profit:+.2f} USD MXPL {c.max_pl:.2f}")
        print(
            f"   Win rate: {win_rate:.0f}% {c.wins}W {c.losses}L     [MINPL {c.min_pl:.2f}]"
        )
        if c.streak_line():
            print(f"   {c.streak_line()}")
        print("==========================================")
        print(f"   Min bankroll: {c.min_bankroll:.2f} USD ")
        print(f"   Net P&L: {c.net_pl:+.2f} USD     [TGTPL {target_status}]")
        print("==========================================")
        self.inversion(order, status)
        if MODE == "best" and order.get("node"):
            print(
                f"   Best mode: followed {order['node']} ({str(order.get('action', 'copy')).upper()}) | "
                f"source signal {order.get('parent')} -> executed {order.get('signal')}"
            )
        print()

    def inversion(self, order, status):
        c = self.c
        inv = c.inversion
        if not INVERSION_ENABLED or not order or status not in ("won", "lost"):
            return
        mode = "INVERT" if inv.decide() else "KEEP"
        print("   ---------------- ADAPTIVE INVERSION ----------------")
        print(
            f"   Source signal: {order['parent']} | Executed: {order['signal']} | "
            f"Inverted: {'YES' if order['inverted'] else 'NO'}"
        )
        print(
            f"   Virtual win rate: {_rate_text(inv.virtual_wins, inv.virtual_losses)}"
            f" | Real win rate: {_rate_text(c.wins, c.losses)}"
        )
        print(
            f"   Inverted trades: {inv.inv_wins}W {inv.inv_losses}L"
            f" | Executed as received: {inv.noninv_wins}W {inv.noninv_losses}L"
        )
        print(
            f"   Threshold: {_pct_text(inv.active_threshold)} "
            f"(base {_pct_text(inv.baseline_threshold)}) | Gap: {inv.current_gap():.1f}pp (dynamic)"
        )
        print(f"   Last adjustment: {inv.change_text()}")
        print(f"   Next signal: {mode} ({inv.explain()})")
        print("   ----------------------------------------------------")


NAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,24}$")


async def fetch_nodes(url=None, timeout=5):
    async with websockets.connect(url or REGISTRY_URL, open_timeout=timeout) as ws:
        await ws.send(
            dumps({"token": FEED_TOKEN, "role": "registry", "op": "list"})
        )
        reply = loads(await asyncio.wait_for(ws.recv(), timeout))
    if reply.get("type") != "nodes":
        raise RuntimeError(reply.get("message", "unexpected reply from the parent"))
    return reply["nodes"]


async def probe_registry(url):
    try:
        return url, await fetch_nodes(url, timeout=1.5)
    except Exception:
        return url, None


async def discover_parents():
    parts = urlsplit(PARENT_URL)
    host = parts.hostname or "127.0.0.1"
    base = parts.port or 8765
    scheme = parts.scheme or "ws"
    candidates = [f"{scheme}://{host}:{base + i}" for i in range(max(1, PARENT_SCAN_PORTS))]
    for url in EXTRA_REGISTRY_URLS + KNOWN_REGISTRIES:
        if url not in candidates:
            candidates.append(url)
    results = await asyncio.gather(*[probe_registry(u) for u in candidates])
    return [(u, nodes) for u, nodes in results if nodes]


def merge_ladders(found):
    merged, seen = [], {}
    PARENT_URLS.clear()
    for url, nodes in found:
        if url not in KNOWN_REGISTRIES:
            KNOWN_REGISTRIES.append(url)
        for node in nodes:
            if node["name"] in seen and seen[node["name"]] != url:
                print(
                    f"[Child] warning: node name '{node['name']}' also exists on {url}; "
                    "ignoring it (give each master a distinct PARENT_NAME)"
                )
                continue
            seen[node["name"]] = url
            item = dict(node)
            item["registry"] = url
            merged.append(item)
            if node.get("step") == 0:
                PARENT_URLS[node["name"]] = url
    return merged


def ordered_nodes(nodes):
    return sorted(
        nodes,
        key=lambda n: ((n.get("path") or [n["name"]])[0], n.get("step", 0), n["name"]),
    )


def print_ladder(nodes, title=None):
    nodes = ordered_nodes(nodes)
    width = max(len(n["name"]) for n in nodes)
    print(title or "The following is a list of active nodes (arrows point to the consumer):")
    for i, n in enumerate(nodes):
        where = f"   @ {n['registry']}" if n.get("step") == 0 and n.get("registry") else ""
        print(
            f"  [{i}] {n['name']:<{width}}  step {n['step']}   {' -> '.join(n['path'])}{where}"
        )
    return nodes


def choose_source(nodes, what="node"):
    names = {n["name"] for n in nodes}
    default = next((n["name"] for n in nodes if n.get("step") == 0), nodes[0]["name"])
    while True:
        try:
            raw = input(
                f"Enter the {what} you would like to subscribe to (name or number) [{default}]: "
            ).strip()
        except EOFError:
            print(f"(no input available: subscribing to {default})")
            return default
        if not raw:
            return default
        if raw in names:
            return raw
        if raw.isdigit() and int(raw) < len(nodes):
            return nodes[int(raw)]["name"]
        print(f"  '{raw}' is not an active node; try again.")


def choose_tp():
    print("Take profit: this child stops when its own net P&L reaches it.")
    while True:
        try:
            raw = input("Enter the take profit in USD (blank = no take profit): ").strip()
        except EOFError:
            print("(no input available: no take profit)")
            return None
        if not raw:
            return None
        try:
            return parse_tp(raw)
        except ValueError:
            print(f"  '{raw}' is not valid; enter a positive number such as 25 (or leave it blank).")


def choose_mode():
    print("How should this child handle signals?")
    print("  [1] copy      execute the exact signals of one chosen node")
    print("  [2] adaptive  adaptive inversion of one chosen node's signals (default)")
    print("  [3] best      scan every running node: copy the best performer,")
    print("                invert the strongest loser, switch in real time")
    while True:
        try:
            raw = input("Enter 1, 2 or 3 [2]: ").strip().lower()
        except EOFError:
            print("(no input available: using adaptive)")
            return "adaptive"
        if raw in ("", "2", "adaptive", "a"):
            return "adaptive"
        if raw in ("1", "copy", "c"):
            return "copy"
        if raw in ("3", "best", "b"):
            return "best"
        print(f"  '{raw}' is not a valid choice; enter 1 (copy), 2 (adaptive) or 3 (best).")


class FeedServer:

    def __init__(self, child):
        self.child = child
        self.clients = {}
        self.server = None
        self.port = None

    async def start(self):
        self.server = await websockets.serve(self.handler, FEED_BIND_HOST, 0)
        self.port = self.server.sockets[0].getsockname()[1]

    async def close(self):
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()

    def publish(self, event):
        if not self.clients:
            return
        try:
            event["ts"] = time.time()
            msg = dumps(event)
            for q in list(self.clients.values()):
                if q.full():
                    try:
                        q.get_nowait()
                    except asyncio.QueueEmpty:
                        pass
                q.put_nowait(msg)
        except Exception as error:
            print(f"[Feed] publish failed: {str(error)}")

    async def _pump(self, ws, q):
        try:
            while True:
                await ws.send(await q.get())
        except websockets.ConnectionClosed:
            pass

    async def handler(self, ws, *_):
        name = "subscriber"
        ok = not FEED_TOKEN
        try:
            msg = loads(await asyncio.wait_for(ws.recv(), 5))
            if isinstance(msg, dict):
                name = str(msg.get("name") or name)[:32]
                ok = not FEED_TOKEN or msg.get("token") == FEED_TOKEN
        except Exception:
            pass
        if not ok:
            await ws.close(1008, "unauthorized")
            return
        q = asyncio.Queue(maxsize=200)
        self.clients[ws] = q
        print(f"[Feed] '{name}' subscribed ({len(self.clients)} subscriber(s))")
        pump = None
        try:
            await ws.send(
                dumps(
                    {
                        "type": "hello",
                        "name": self.child.name,
                        "step": self.child.step,
                        "ts": time.time(),
                    }
                )
            )
            await ws.send(dumps(self.child.history_event()))
            pump = asyncio.create_task(self._pump(ws, q))
            async for _ in ws:
                pass
        except websockets.ConnectionClosed:
            pass
        finally:
            if pump is not None:
                pump.cancel()
            self.clients.pop(ws, None)
            print(f"[Feed] '{name}' left ({len(self.clients)} subscriber(s))")


class Child:
    def __init__(self, name, source):
        self.name = name
        self.source = source
        self.step = None
        self.feed = None
        self.source_url = None
        self.ws = None
        self.stop = None
        self.source_connected = False
        self.state_text = None


        self.busy = False
        self.contract_id = None
        self.busy_since = 0.0
        self.query_tries = 0
        self.resolved = set()
        self.pending_order = None
        self.orders = {}


        self.stake = BASE_STAKE
        self.mg_step = 0
        self.wins = self.losses = self.unresolved = 0
        self.net_pl = self.max_pl = self.min_pl = 0.0
        self.win_streak = self.loss_streak = 0
        self.longest_win = self.longest_loss = 0
        self.tp_reached = False
        self.min_bankroll = BASE_STAKE
        self.loss_streak_counts = {}
        self.win_streak_counts = {}

        self.recent_trades = deque(maxlen=TRADE_HISTORY_SIZE)
        self.resetting = False
        self.balance_resets = 0
        self.board = {}
        self.links = {}
        self.pick = None
        self.last_discovery = time.monotonic()
        self.last_exec_at = time.monotonic()
        self.last_status_at = 0.0
        self.inversion = AdaptiveInversion()
        self.reporter = Reporter(self)


    async def send(self, payload):
        await self.ws.send(dumps(payload))

    def release(self):
        self.busy = False
        self.contract_id = None
        self.query_tries = 0
        self.pending_order = None

    def set_state(self, text):
        if text != self.state_text:
            self.state_text = text
            print(text)

    def tag(self):
        if MODE == "best":
            return "Best"
        return "Parent" if self.source == PARENT_NAME else self.source

    def show_idle(self):
        self.set_state(
            f"[{self.tag()} Active] Waiting for signal..."
            if self.source_connected
            else f"[{self.tag()} Offline] Reconnecting..."
        )

    @staticmethod
    def count_streak(counts, previous, current):
        if previous > 0:
            left = counts.get(previous, 0) - 1
            if left > 0:
                counts[previous] = left
            else:
                counts.pop(previous, None)
        counts[current] = counts.get(current, 0) + 1

    def streak_line(self):
        parts = []
        for label, counts in (
            ("LS", self.loss_streak_counts),
            ("WS", self.win_streak_counts),
        ):
            if counts:
                top = sorted(counts.items(), reverse=True)[:3]
                parts.append(f"{label} " + " ".join(f"{n}x{c}" for n, c in top))
        return " | ".join(parts)

    def decide_stake(self):
        stake = FIXED_STAKE if STAKE_MODE == "fixed" else self.stake
        return round(min(MAX_STAKE, max(MIN_STAKE, stake)), 2)


    def update_min_bankroll(self):
        need = max(0.0, -self.net_pl) + self.stake
        if need > self.min_bankroll:
            self.min_bankroll = need

    def apply_result(self, status, profit):
        self.net_pl += profit
        self.max_pl = max(self.max_pl, self.net_pl)
        self.min_pl = min(self.min_pl, self.net_pl)

        if status == "won":
            self.wins += 1
            prev_win_streak = self.win_streak
            self.win_streak += 1
            self.count_streak(
                self.win_streak_counts, prev_win_streak, self.win_streak
            )
            self.loss_streak = 0
            self.longest_win = max(self.longest_win, self.win_streak)
            traded_stake = self.stake
            self.stake, self.mg_step = BASE_STAKE, 0


            if RECOVERY_ENABLED and self.net_pl < 0 and profit > 0 and traded_stake > 0:
                rate = profit / traded_stake
                deficit = -self.net_pl
                stake = math.ceil(round((deficit / rate + BASE_STAKE) * 100, 6)) / 100
                self.stake = min(stake, MAX_STAKE)
            return

        if status == "lost":
            self.losses += 1
            prev_loss_streak = self.loss_streak
            self.loss_streak += 1
            self.count_streak(
                self.loss_streak_counts, prev_loss_streak, self.loss_streak
            )
            self.win_streak = 0
            self.longest_loss = max(self.longest_loss, self.loss_streak)

            next_stake = self.stake * MARTINGALE_MULTIPLIER
            if self.mg_step < MAX_MARTINGALE_STEPS and next_stake <= MAX_STAKE:
                self.stake = next_stake
                self.mg_step += 1
            else:
                self.stake, self.mg_step = BASE_STAKE, 0
            return

        self.unresolved += 1


    def history_event(self):
        return {
            "type": "history",
            "from": self.name,
            "step": self.step,
            "trades": list(self.recent_trades),
            "wins": self.wins,
            "losses": self.losses,
            "net_pl": round(self.net_pl, 2),
            "ts": time.time(),
        }

    def publish_trade(self, cid, poc, order, profit, won):
        try:
            order = order or {}
            event = {
                "type": "trade",
                "from": self.name,
                "step": self.step,
                "id": cid,
                "symbol": order.get("symbol") or poc.get("underlying_symbol") or poc.get("underlying"),
                "contract": order.get("signal") or poc.get("contract_type"),
                "original": order.get("parent"),
                "inverted": bool(order.get("inverted")),
                "won": bool(won),
                "profit": round(float(profit), 2),
                "stake": round(float(order.get("stake") or poc.get("buy_price") or 0.0), 2),
                "assumed": False,
                "wins": self.wins,
                "losses": self.losses,
                "net_pl": round(self.net_pl, 2),
                "ts": time.time(),
            }
            self.recent_trades.append(dict(event))
            self.feed.publish(event)
        except Exception as error:
            print(f"[Feed] trade broadcast failed: {str(error)}")

    @staticmethod
    def sync_totals(entry, ev):
        for field in ("wins", "losses"):
            value = ev.get(field)
            if isinstance(value, int) and not isinstance(value, bool):
                entry[field] = value
        net = _to_float(ev.get("net_pl"))
        if net is not None:
            entry["net_pl"] = net

    def apply_trade(self, entry, ev):
        tid = ev.get("id")
        if tid is not None:
            if tid in entry["seen"]:
                return False
            entry["seen"].append(tid)
        entry["recent"].append(bool(ev.get("won")))
        self.sync_totals(entry, ev)
        return True

    def refresh_connected(self):
        if MODE == "best":
            self.source_connected = any(e["connected"] for e in self.board.values())

    def board_rows(self):
        rows = []
        now = time.monotonic()
        for key, e in self.board.items():
            n = len(e["recent"])
            w = sum(1 for x in e["recent"] if x)
            rate = 100.0 * (w + SMOOTH_PRIOR * 0.5) / (n + SMOOTH_PRIOR)
            strength = abs(rate - 50.0)
            action = "copy" if rate >= 50.0 else "invert"
            if not e["connected"]:
                status = "offline"
            elif e["downstream"]:
                status = "downstream"
            elif now - (e["last_signal_at"] or e["connected_at"] or now) > BEST_IDLE_S:
                status = "idle"
            elif n < BEST_MIN_TRADES:
                status = "warming"
            elif strength < BEST_MIN_EDGE:
                status = "no edge"
            else:
                status = "ready"
            rows.append(
                {
                    "key": key,
                    "name": e["name"],
                    "step": e["step"],
                    "status": status,
                    "eligible": status == "ready",
                    "n": n,
                    "w": w,
                    "rate": rate,
                    "strength": strength,
                    "action": action,
                    "wins": e["wins"],
                    "losses": e["losses"],
                    "net_pl": e["net_pl"],
                }
            )
        rows.sort(key=lambda r: (-r["strength"], -r["n"], r["name"]))
        return rows

    @staticmethod
    def pick_text(pick):
        if pick is None:
            return "none"
        if pick.get("fallback"):
            return f"{pick['name']} (COPY, fallback: no node has a clear edge yet)"
        effective = pick["rate"] if pick["action"] == "copy" else 100.0 - pick["rate"]
        return (
            f"{pick['name']} ({pick['action'].upper()}, node win rate {pick['rate']:.1f}% "
            f"over last {pick['n']} -> expected {effective:.1f}%)"
        )

    def update_pick(self):
        rows = self.board_rows()
        ready = [r for r in rows if r["eligible"]]
        best = ready[0] if ready else None
        old = self.pick
        cur = None
        if old is not None and not old.get("fallback"):
            cur = next((r for r in ready if r["key"] == old["key"]), None)
        if best is None:
            key = next((k for k, e in self.board.items() if e["name"] == self.source), None)
            new = {
                "key": key,
                "name": self.source,
                "action": "copy",
                "fallback": True,
                "rate": 50.0,
                "n": 0,
            }
        else:
            if cur is None or (
                best["key"] != cur["key"]
                and best["strength"] >= cur["strength"] + BEST_SWITCH_MARGIN
            ):
                chosen = best
            else:
                chosen = cur
            new = {
                "key": chosen["key"],
                "name": chosen["name"],
                "action": chosen["action"],
                "fallback": False,
                "rate": chosen["rate"],
                "n": chosen["n"],
            }
        before = None if old is None else (old["key"], old["action"], old["fallback"])
        after = (new["key"], new["action"], new["fallback"])
        self.pick = new
        if before != after:
            if old is None:
                print(f"[BEST] PICK: {self.pick_text(new)}")
            else:
                print(f"[BEST] SWITCH: {self.pick_text(old)} -> {self.pick_text(new)}")
        return new

    def print_board(self, pick):
        rows = self.board_rows()
        width = max([len(r["name"]) for r in rows] + [4])
        print("   ---------------- BEST NODE SCAN ----------------")
        print(
            f"   {len(rows)} node(s) | window: last {BEST_WINDOW} trades | min trades {BEST_MIN_TRADES} | "
            f"min edge {BEST_MIN_EDGE:g}pp | switch margin {BEST_SWITCH_MARGIN:g}pp"
        )
        print(
            f"      {'node':<{width}}  step  {'status':<10}  {'all-time':<11}  {'window':<7}  "
            f"{'rate':>6}  {'edge':>8}  {'P&L':>9}  verdict"
        )
        for r in rows:
            mark = "->" if pick is not None and r["key"] == pick["key"] else "  "
            verdict = r["action"].upper() if r["eligible"] else r["status"]
            print(
                f"   {mark} {r['name']:<{width}}  {str(r['step']):<4}  {r['status']:<10}  "
                f"{str(r['wins']) + 'W ' + str(r['losses']) + 'L':<11}  "
                f"{str(r['w']) + '/' + str(r['n']):<7}  {r['rate']:>5.1f}%  "
                f"{r['rate'] - 50.0:>+7.1f}pp  {r['net_pl']:>+9.2f}  {verdict}"
            )
        print(f"   DECISION: follow {self.pick_text(pick)}")
        print("   ------------------------------------------------")

    async def on_node_message(self, key, msg):
        entry = self.board.get(key)
        if entry is None:
            return
        kind = msg.get("type")
        if kind == "hello":
            if msg.get("step") is not None:
                entry["step"] = msg.get("step")
        elif kind == "history":
            entry["recent"].clear()
            entry["seen"].clear()
            for trade in msg.get("trades") or []:
                if isinstance(trade, dict):
                    self.apply_trade(entry, trade)
            self.sync_totals(entry, msg)
            self.update_pick()
        elif kind == "trade":
            if self.apply_trade(entry, msg):
                self.update_pick()
        elif kind == "signal":
            await self.on_signal(msg, key)

    async def on_source_message(self, msg):
        if msg.get("type") == "signal":
            await self.on_signal(msg)

    async def on_signal(self, ev, key=None):
        signal = ev.get("contract")
        symbol = ev.get("symbol")
        if self.stop.is_set() or signal not in ("CALL", "PUT") or not symbol:
            return
        decision = None
        node_name = self.source
        if MODE == "best":
            entry = self.board.get(key)
            if entry is None:
                return
            entry["last_signal"] = signal
            entry["last_signal_at"] = time.monotonic()
            entry["downstream"] = self.name in (ev.get("path") or [])
            if entry["downstream"]:
                return
            decision = self.update_pick()
            if decision["key"] != key:
                return
            node_name = entry["name"]
        if MAX_EVENT_AGE_S is not None and time.time() - ev.get("ts", 0) > MAX_EVENT_AGE_S:
            print(f"[{self.tag()} Active] Signal {signal} from {node_name} ignored (stale)")
            return
        if self.ws is None:
            print(f"[Child] Signal {signal} ignored (Deriv not connected)")
            return
        if self.resetting:
            print(f"[{self.tag()} Active] Signal {signal} ignored (resetting demo balance)")
            return
        if self.busy:
            print(f"[{self.tag()} Active] Signal {signal} from {node_name} ignored (trade still open)")
            return

        source_signal = signal
        if decision is not None:
            inverted = decision["action"] == "invert"
        else:
            inverted = INVERSION_ENABLED and self.inversion.decide()
        if inverted:
            signal = INVERSE_SIGNAL[source_signal]

        stake = self.decide_stake()
        if STAKE_MODE == "fixed":
            self.stake = stake

        self.busy = True
        self.contract_id = None
        self.busy_since = time.monotonic()
        self.query_tries = 0
        self.pending_order = {
            "signal": signal,
            "parent": source_signal,
            "inverted": inverted,
            "symbol": symbol,
            "stake": stake,
            "node": node_name,
            "action": "invert" if inverted else "copy",
        }
        await self.send(
            {
                "buy": "1",
                "price": stake,
                "parameters": {
                    "amount": stake,
                    "basis": "stake",
                    "contract_type": signal,
                    "currency": CURRENCY,
                    "duration": 1,
                    "duration_unit": "t",
                    "underlying_symbol": symbol,
                },
                "req_id": REQ_BUY,
            }
        )
        self.feed.publish(
            {
                "type": "signal",
                "symbol": symbol,
                "contract": signal,
                "from": self.name,
                "step": self.step,
                "path": list(ev.get("path") or []) + [self.name],
            }
        )
        self.last_exec_at = time.monotonic()
        if decision is not None:
            self.print_board(decision)
            print(
                f"[BEST] {node_name} sent {source_signal} -> "
                f"{'INVERT' if inverted else 'COPY'} -> executing {signal}"
            )
        self.set_state(
            f"[{self.tag()} Active] Signal {source_signal} received from {node_name}"
            + (f" -> INVERTED to {signal}" if inverted else "")
            + f" | stake {stake:.2f} | trade open"
        )


    async def on_buy(self, data):
        info = data.get("buy") or {}
        cid = info.get("contract_id")
        if cid is None:
            print("[Child] buy response had no contract ID")
            self.release()
            self.show_idle()
            return
        self.contract_id = int(cid)
        self.orders[self.contract_id] = self.pending_order
        self.pending_order = None
        await self.send(
            {
                "proposal_open_contract": 1,
                "contract_id": self.contract_id,
                "subscribe": 1,
                "req_id": REQ_POC,
            }
        )

    async def on_poc(self, data):
        poc = data.get("proposal_open_contract") or {}
        cid = poc.get("contract_id")
        if not poc.get("is_sold") or cid is None or cid in self.resolved:
            return
        self.resolved.add(cid)

        try:
            sub_id = (data.get("subscription") or {}).get("id")
            if sub_id:
                await self.send({"forget": sub_id})
            elif data.get("req_id") == REQ_POC_QUERY:
                await self.send({"forget_all": "proposal_open_contract"})

            status = poc.get("status")
            profit = float(poc.get("profit", 0.0))
            order = self.orders.pop(cid, None)

            self.apply_result(status, profit)
            if STAKE_MODE == "fixed" and order is not None:
                self.stake = order["stake"]
            self.update_min_bankroll()
            if INVERSION_ENABLED:
                self.inversion.record_result(order, status)
            if status in ("won", "lost"):
                self.publish_trade(cid, poc, order, profit, status == "won")

            self.tp_reached = TARGET_PL is not None and self.net_pl >= TARGET_PL
            self.reporter.resolved(poc, cid, status, profit, order)

            if self.tp_reached:
                print(
                    f"[Child] TP reached: {self.net_pl:+.2f} USD "
                    f"(TP {TARGET_PL:.2f} USD). Child stopped; the rest of the ladder keeps running."
                )
                self.stop.set()
            elif MAX_SESSION_LOSS is not None and self.net_pl <= -MAX_SESSION_LOSS:
                print(
                    f"[Child] Loss limit reached: {self.net_pl:+.2f} USD "
                    f"(limit -{MAX_SESSION_LOSS:.2f} USD). Child stopped; the rest of the ladder keeps running."
                )
                self.stop.set()
        finally:
            if self.contract_id == cid:
                self.release()
                if not self.stop.is_set():
                    self.show_idle()

    async def recover_balance(self):
        try:
            if CHILD_ACCOUNT_TYPE != "demo":
                print("[Child] balance exhausted on a non-demo account: cannot reset. Stopping.")
                self.stop.set()
                return
            print("\n[Child] balance exhausted: resetting the demo balance...")
            account, _ = await asyncio.to_thread(
                reset_demo_balance, PAT_TOKEN, APP_ID, DEMO_ACCOUNT_ID
            )
            self.balance_resets += 1
            print(
                f"[Child] demo balance reset for {account.get('account_id')} "
                f"(reset #{self.balance_resets}); trading continues"
            )
        except Exception as error:
            print(f"[Child] balance reset failed: {str(error) or type(error).__name__}")
        finally:
            self.resetting = False
            self.release()
            if not self.stop.is_set():
                self.show_idle()

    async def on_error(self, data):
        err = data["error"]
        message = err.get("message", err)
        print(f"[Child] API error: {message}")
        if is_balance_error(err):
            if not self.resetting:
                self.resetting = True
                self.busy = True
                asyncio.create_task(self.recover_balance())
            return
        if data.get("req_id") == REQ_BUY and self.contract_id is None:
            self.release()
            self.show_idle()


    async def watchdog(self):
        while True:
            await asyncio.sleep(2)
            if not self.busy or self.ws is None or self.resetting:
                continue
            if time.monotonic() - self.busy_since < BUSY_TIMEOUT_S:
                continue
            if self.contract_id is not None and self.query_tries < 1:
                self.query_tries += 1
                self.busy_since = time.monotonic()
                print(f"[Child] contract {self.contract_id} overdue: querying status")
                try:
                    await self.send(
                        {
                            "proposal_open_contract": 1,
                            "contract_id": self.contract_id,
                            "req_id": REQ_POC_QUERY,
                        }
                    )
                except Exception as error:
                    print(f"[Child] status query failed: {str(error)}")
            else:
                print("[Child] contract still unresolved: releasing (result unknown)")
                self.unresolved += 1
                self.release()
                self.show_idle()

    async def heartbeat(self):
        try:
            while True:
                await asyncio.sleep(20)
                await self.send({"ping": 1})
        except (asyncio.CancelledError, websockets.ConnectionClosed):
            pass

    async def deriv_loop(self):
        delay = 2
        while True:
            try:
                if CHILD_WS_URL:
                    url = CHILD_WS_URL
                else:
                    url = await asyncio.to_thread(
                        get_ws_url, account_type=CHILD_ACCOUNT_TYPE
                    )
                async with websockets.connect(
                    url, open_timeout=15, ping_interval=30, ping_timeout=10
                ) as ws:
                    self.ws = ws
                    print(f"[Child] connected to Deriv ({CHILD_ACCOUNT_TYPE})")
                    delay = 2
                    if self.busy and self.contract_id is not None:
                        await self.send(
                            {
                                "proposal_open_contract": 1,
                                "contract_id": self.contract_id,
                                "subscribe": 1,
                                "req_id": REQ_POC,
                            }
                        )
                    elif not self.resetting:
                        self.release()

                    pinger = asyncio.create_task(self.heartbeat())
                    try:
                        async for raw in ws:
                            data = loads(raw)
                            msg_type = data.get("msg_type")
                            if "error" in data:
                                await self.on_error(data)
                            elif msg_type == "buy":
                                if data.get("req_id") == REQ_BUY:
                                    await self.on_buy(data)
                            elif msg_type == "proposal_open_contract":
                                await self.on_poc(data)
                    finally:
                        pinger.cancel()
                print("[Child] Deriv connection closed")
            except asyncio.CancelledError:
                raise
            except Exception as error:
                print(f"[Child] Deriv connection error: {str(error)}")
            finally:
                self.ws = None
            print(f"[Child] reconnecting to Deriv in {delay}s")
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)

    async def resolve_source_url(self):
        if self.source in PARENT_URLS:
            return PARENT_URLS[self.source]
        try:
            nodes = await fetch_nodes()
        except Exception:
            if self.source_url:
                return self.source_url
            raise
        for node in nodes:
            if node["name"] == self.source:
                self.source_url = f"ws://{node['host']}:{node['port']}"
                return self.source_url
        raise RuntimeError(f"'{self.source}' is not on the ladder")

    async def source_loop(self):
        delay = 2
        while True:
            try:
                url = await self.resolve_source_url()
                async with websockets.connect(
                    url, open_timeout=10, ping_interval=20, ping_timeout=20
                ) as ws:
                    await ws.send(dumps({"token": FEED_TOKEN, "name": self.name}))
                    self.source_connected = True
                    delay = 2
                    if not self.busy:
                        self.show_idle()
                    async for raw in ws:
                        await self.on_source_message(loads(raw))
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            finally:
                was_connected = self.source_connected
                self.source_connected = False
            if was_connected:
                self.set_state(f"[{self.tag()} Offline] Reconnecting in {delay}s...")
            await asyncio.sleep(delay)
            delay = min(delay * 2, 15)

    async def node_link(self, url, key):
        delay = 2
        while True:
            streaming = False
            try:
                async with websockets.connect(
                    url, open_timeout=10, ping_interval=20, ping_timeout=20
                ) as ws:
                    await ws.send(dumps({"token": FEED_TOKEN, "name": self.name}))
                    entry = self.board.get(key)
                    if entry is not None:
                        entry["connected"] = True
                        entry["connected_at"] = time.monotonic()
                    streaming = True
                    self.refresh_connected()
                    delay = 2
                    if not self.busy:
                        self.show_idle()
                    async for raw in ws:
                        await self.on_node_message(key, loads(raw))
            except asyncio.CancelledError:
                raise
            except Exception as error:
                if streaming:
                    print(f"[BEST] link to '{key}' dropped: {str(error) or type(error).__name__}")
            finally:
                entry = self.board.get(key)
                if entry is not None:
                    entry["connected"] = False
                self.refresh_connected()
            await asyncio.sleep(delay)
            delay = min(delay * 2, 15)

    async def scan_nodes(self):
        found, ok = [], set()
        now = time.monotonic()
        if now - self.last_discovery > BEST_DISCOVER_S:
            self.last_discovery = now
            try:
                merge_ladders(await discover_parents())
            except Exception:
                pass
        urls = [REGISTRY_URL] + [u for u in KNOWN_REGISTRIES if u != REGISTRY_URL]
        for idx, registry in enumerate(urls):
            try:
                nodes = await fetch_nodes(registry)
            except Exception:
                continue
            ok.add(idx)
            for node in nodes:
                if node["name"] == self.name:
                    continue
                if node.get("step") == 0:
                    url = registry
                else:
                    url = f"ws://{node['host']}:{node['port']}"
                found.append((idx, url, node))
        return found, ok

    def sync_links(self, found, ok):
        seen_urls = {url for _, url, _ in found}
        for url, link in list(self.links.items()):
            if url not in seen_urls and link["registry"] in ok:
                link["task"].cancel()
                self.board.pop(link["key"], None)
                del self.links[url]
                print(f"[BEST] node '{link['name']}' left the ladder")
        for idx, url, node in found:
            link = self.links.get(url)
            if link is not None:
                entry = self.board.get(link["key"])
                if entry is not None:
                    entry["step"] = node.get("step")
                continue
            key = node["name"]
            if key in {l["key"] for l in self.links.values()}:
                key = f"{node['name']}@{url.rsplit(':', 1)[-1]}"
            self.board[key] = new_node_entry(node["name"], node.get("step"))
            task = asyncio.create_task(self.node_link(url, key))
            self.links[url] = {
                "key": key,
                "task": task,
                "registry": idx,
                "name": node["name"],
            }
            print(f"[BEST] watching node '{node['name']}' (step {node.get('step')})")

    def best_status(self):
        now = time.monotonic()
        if self.busy or now - self.last_exec_at < BEST_STATUS_S or now - self.last_status_at < BEST_STATUS_S:
            return
        self.last_status_at = now
        ages = []
        for e in self.board.values():
            ref = e["last_signal_at"]
            ages.append(
                f"{e['name']}: " + (f"{now - ref:.0f}s ago" if ref else "no signal yet")
                + ("" if e["connected"] else " (offline)")
            )
        print(
            f"[BEST] no trade for {now - self.last_exec_at:.0f}s | following {self.pick_text(self.pick)} | "
            f"last signals -> " + "; ".join(ages)
        )

    async def best_loop(self):
        try:
            while True:
                try:
                    found, ok = await self.scan_nodes()
                    self.sync_links(found, ok)
                    self.update_pick()
                    self.best_status()
                except asyncio.CancelledError:
                    raise
                except Exception as error:
                    print(f"[BEST] scan failed: {str(error) or type(error).__name__}")
                await asyncio.sleep(BEST_SCAN_S)
        finally:
            for link in self.links.values():
                link["task"].cancel()
            await asyncio.gather(
                *[l["task"] for l in self.links.values()], return_exceptions=True
            )

    async def registry_loop(self, first):
        delay = 2
        while True:
            try:
                async with websockets.connect(
                    REGISTRY_URL, open_timeout=10, ping_interval=20, ping_timeout=20
                ) as ws:
                    await ws.send(
                        dumps(
                            {
                                "token": FEED_TOKEN,
                                "role": "registry",
                                "op": "register",
                                "name": self.name,
                                "host": FEED_ADVERTISE_HOST,
                                "port": self.feed.port,
                                "source": self.source,
                            }
                        )
                    )
                    reply = loads(await asyncio.wait_for(ws.recv(), 10))
                    if reply.get("type") != "registered":
                        raise RuntimeError(reply.get("message", "registration refused"))
                    self.step = reply["step"]
                    if not first.done():
                        first.set_result(reply)
                    delay = 2
                    async for _ in ws:
                        pass
            except asyncio.CancelledError:
                raise
            except Exception as error:
                if not first.done():
                    first.set_exception(RuntimeError(str(error) or type(error).__name__))
                    return
            await asyncio.sleep(delay)
            delay = min(delay * 2, 15)

    async def run(self):
        self.stop = asyncio.Event()
        self.feed = FeedServer(self)
        await self.feed.start()
        first = asyncio.get_running_loop().create_future()
        registry = asyncio.create_task(self.registry_loop(first))
        try:
            reply = await asyncio.wait_for(first, 15)
        except Exception as error:
            print(f"[Child] could not join the ladder: {error}")
            registry.cancel()
            await asyncio.gather(registry, return_exceptions=True)
            await self.feed.close()
            return

        print(
            f"CHILD {self.name} | step {self.step} | subscribes to {self.source} | "
            f"chain: {' -> '.join(reply['path'])}"
        )
        print(
            f"FRESH SESSION | STAKE_MODE={STAKE_MODE} | "
            f"TP={'none' if TARGET_PL is None else f'+{TARGET_PL:.2f} USD'} | "
            f"ACCOUNT={CHILD_ACCOUNT_TYPE}"
        )
        print(
            f"SECRETS PAT_TOKEN={'loaded' if PAT_TOKEN else 'MISSING'} | "
            f"APP_ID={'loaded' if APP_ID else 'MISSING'} | "
            f"DEMO_ACCOUNT_ID={DEMO_ACCOUNT_ID or 'auto'} | auto balance reset ON"
        )
        print(
            f"SIGNALS=BEST | scans every running node (window {BEST_WINDOW} trades, "
            f"min {BEST_MIN_TRADES}, min edge {BEST_MIN_EDGE:g}pp, switch margin "
            f"{BEST_SWITCH_MARGIN:g}pp) | copies the best, inverts the strongest loser | "
            f"fallback: copy '{self.source}' | registries: {1 + len(EXTRA_REGISTRY_URLS)}"
            if MODE == "best"
            else f"SIGNALS=COPY | executes the exact signals from '{self.source}' (no inversion)"
            if not INVERSION_ENABLED
            else f"SIGNALS=ADAPTIVE INVERSION | THRESHOLD={INVERSION_THRESHOLD:g}% | "
            f"GAP=dynamic {HYSTERESIS_GAP_MIN:g}-{HYSTERESIS_GAP_CAP:g}pp | "
            f"FACTOR=dynamic {FACTOR_MIN:g}-{FACTOR_MAX:g}pp | "
            f"STREAK_BREAK={STREAK_BREAK_START}/{STREAK_BREAK_EVERY} | "
            f"BOUNDS=[{THRESHOLD_MIN:g}, {THRESHOLD_MAX:g}]"
        )
        print(
            f"FEED ws://{FEED_ADVERTISE_HOST}:{self.feed.port} | "
            f"other children can subscribe to '{self.name}'"
        )
        self.set_state(f"[{self.tag()} Offline] Connecting...")
        tasks = [
            registry,
            asyncio.create_task(self.deriv_loop()),
            asyncio.create_task(self.best_loop() if MODE == "best" else self.source_loop()),
            asyncio.create_task(self.watchdog()),
        ]
        try:
            await self.stop.wait()
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await self.feed.close()


HELP_TEXT = """usage: python child_bot.py [NAME] [TP] [-s SOURCE] [-m copy|adaptive|best] | --list | --help

NAME            child name (letters, digits, - and _, up to 24); default $CHILD_NAME, asked, or random
TP              take profit in USD or "none"; default $CHILD_TP, asked, or none
-s, --source    node to subscribe to; default $CHILD_SOURCE or asked (not needed for best)
-m, --mode      copy      execute the exact signals of the chosen node
                adaptive  adaptive inversion of the chosen node's signals
                best      scan every running node, copy the best performer, invert the
                          strongest loser, switch nodes in real time
                default $CHILD_MODE, asked, or adaptive
-l, --list      print the active nodes and exit

env: CHILD_NAME CHILD_TP CHILD_SOURCE CHILD_MODE CHILD_STAKE_MODE CHILD_INVERSION CHILD_THRESHOLD
     CHILD_ACCOUNT_TYPE DERIV_CHILD_WS_URL EXTRA_PARENT_URLS (comma-separated ws urls of other masters)
     PARENT_URL (first port scanned) PARENT_SCAN_PORTS (default 20): every running master found is listed
secrets (.env): PAT_TOKEN APP_ID DEMO_ACCOUNT_ID (optional) CHILD_PAT_TOKEN CHILD_APP_ID CHILD_DEMO_ACCOUNT_ID
"""


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        sys.exit(
            f"Invalid arguments: {message}\n"
            "Usage: python child_bot.py [NAME] [TP] [--source SOURCE] [--mode copy|adaptive|best]"
            "  |  --list  |  --help"
        )


def parse_args(argv):
    p = _Parser(add_help=False)
    p.add_argument("name", nargs="?")
    p.add_argument("tp", nargs="?")
    p.add_argument("-s", "--source")
    p.add_argument("-m", "--mode", choices=MODES)
    p.add_argument("-l", "--list", action="store_true")
    p.add_argument("-h", "--help", action="store_true")
    return p.parse_args(argv)


async def amain(args):
    global TARGET_PL, INVERSION_ENABLED, MODE, PARENT_NAME, REGISTRY_URL
    found = await discover_parents()
    if not found:
        sys.exit(
            f"No running parent found near {PARENT_URL} (scanned {PARENT_SCAN_PORTS} ports).\n"
            "Start a master first, and check PARENT_URL, PARENT_SCAN_PORTS and FEED_TOKEN."
        )
    nodes = merge_ladders(found)
    parent_names = set(PARENT_URLS)
    if args.list:
        print_ladder(nodes)
        return

    tp_given = args.tp is not None or os.environ.get("CHILD_TP") is not None
    if args.tp is not None:
        try:
            TARGET_PL = parse_tp(args.tp)
        except ValueError:
            sys.exit('Invalid TP (a positive number, or "none").')

    name = args.name or os.environ.get("CHILD_NAME") or ""
    if not name and sys.stdin.isatty():
        name = (
            await asyncio.to_thread(input, "Name for this child (blank = random): ")
        ).strip()
    name = name or f"child-{uuid.uuid4().hex[:4]}"
    taken = {n["name"] for n in nodes}
    if not NAME_RE.match(name) or name in parent_names:
        sys.exit(
            f"Invalid name '{name}': use 1-24 letters, digits, '-' or '_' and not a parent name."
        )
    if name in taken:
        sys.exit(f"The name '{name}' is already on the ladder. Pick another name.")

    source = args.source or os.environ.get("CHILD_SOURCE") or ""
    if source and source not in taken:
        print_ladder(nodes)
        sys.exit(f"'{source}' is not an active node.")
    interactive = sys.stdin.isatty() or not source

    mode = (args.mode or os.environ.get("CHILD_MODE") or "").strip().lower()
    if mode and mode not in MODES:
        sys.exit(f"Invalid mode '{mode}': use 'copy', 'adaptive' or 'best'.")
    if not mode and os.environ.get("CHILD_INVERSION") is not None:
        mode = "adaptive" if INVERSION_ENABLED else "copy"
    if not mode:
        mode = await asyncio.to_thread(choose_mode) if interactive else "adaptive"
    MODE = mode
    INVERSION_ENABLED = mode == "adaptive"

    if not source:
        if mode == "best":
            parents = [n for n in ordered_nodes(nodes) if n.get("step") == 0]
            if len(parents) > 1 and interactive:
                parents = print_ladder(parents, "Running parents:")
                source = await asyncio.to_thread(choose_source, parents, "parent")
            else:
                source = parents[0]["name"]
        else:
            ordered = print_ladder(nodes)
            source = await asyncio.to_thread(choose_source, ordered)
    chosen = next(n for n in nodes if n["name"] == source)
    step = chosen["step"]
    REGISTRY_URL = chosen["registry"]
    PARENT_NAME = (chosen.get("path") or [source])[0]

    if not tp_given:
        if interactive:
            TARGET_PL = await asyncio.to_thread(choose_tp)
        else:
            TARGET_PL = None

    labels = {
        "copy": "COPY (exact signals)",
        "adaptive": "ADAPTIVE inversion",
        "best": "BEST (scan all nodes, copy the best, invert the strongest loser)",
    }
    print(
        f"Subscribing via '{source}' on parent '{PARENT_NAME}' ({REGISTRY_URL}) (step {step}); this child will be step {step + 1}. "
        f"Mode: {labels[mode]}.\n"
    )
    await Child(name, source).run()


def main():
    args = parse_args(sys.argv[1:])
    if args.help:
        print(HELP_TEXT)
        return
    try:
        asyncio.run(amain(args))
    except KeyboardInterrupt:
        print("Stopped")


if __name__ == "__main__":
    main()
