"""
Deriv CHILD bot, a link in a chain of bots.

    parent -> child1 -> child2 -> child3 -> ...      (arrows point to the consumer)

A child subscribes to ONE source (the parent bot or any running child), executes
every signal it receives on its own Deriv connection, and broadcasts what it
executed so that further children can subscribe to it. Instead of one source, a
child can follow the BEST PERFORMER across all running nodes (mode "best").

* BEST PERFORMER: watches EVERY running node. Each node broadcasts its live
  results (recent resolved trades, win/loss counts, P&L) with a monotonic
  "seq" counter. The child ranks the nodes by win rate over their ranking
  window (last LEADER_WINDOW resolved trades, or ALL resolved trades when
  CHILD_LEADER_WINDOW=0 / --window 0), copies the leader's signals and ignores
  the others.

* STALE-METRICS GUARD: a metrics snapshot with a lower "seq" than the one
  already seen for that node is ignored. Only "hello" and "metrics" events
  update the ranking; the metrics embedded in a "signal" event are stale by
  construction (they fired before the trade resolved) and are never used for
  ranking. This stops the leader rate from regressing (80% -> 90% -> 80%).

* STRONG LOSER: a node whose window win rate <= CHILD_LOSER_MAX is a strong
  loser. Its signals are NOT blind-inverted. The child runs an
  AdaptiveInversion engine dedicated to that leader: the FIRST signal is copied
  as-is, and every following signal is keep/invert per the engine's own
  virtual win rate (the same maths as "adaptive" mode). The engine is RESET
  whenever the leader context changes (new leader, or the node stops/starts
  being a strong loser), so next time the same node is picked its inversion
  metrics start over from scratch. A strong WINNER is always copied directly.

USAGE
    python child1e.py [NAME] [TP] [--source SOURCE] [--mode copy|adaptive|best] [--window N]
    python child1e.py --list
    python child1e.py --help
"""

import argparse
import asyncio
import json
import math
import os
import re
import sys
import time
import uuid
from collections import deque
from fractions import Fraction

for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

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

# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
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

try:
    LEADER_WINDOW = int(os.environ.get("CHILD_LEADER_WINDOW", 10))
except ValueError:
    sys.exit("CHILD_LEADER_WINDOW must be a whole number (0 = all resolved trades).")
if LEADER_WINDOW < 0:
    sys.exit("CHILD_LEADER_WINDOW must be >= 0 (0 = all resolved trades).")
LEADER_USE_ALL = LEADER_WINDOW == 0

try:
    _default_min = 10 if LEADER_USE_ALL else LEADER_WINDOW
    LEADER_MIN_TRADES = int(os.environ.get("CHILD_LEADER_MIN", _default_min))
    LOSER_MAX_RATE = float(os.environ.get("CHILD_LOSER_MAX", 20))
    BEST_SETTLE_S = float(os.environ.get("CHILD_BEST_SETTLE", 0.6))
except ValueError:
    sys.exit(
        "CHILD_LEADER_MIN must be a whole number and "
        "CHILD_LOSER_MAX / CHILD_BEST_SETTLE must be numbers."
    )
BEST_SETTLE_MAX_S = 2.0
BEST_REFRESH_S = 3.0
BEST_SHOW_IGNORED = True
BROADCAST_RECENT = 1000 if LEADER_USE_ALL else max(50, LEADER_WINDOW)
BEST_MODE = False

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
if LEADER_WINDOW < 0 or (LEADER_MIN_TRADES < 1) or (
    not LEADER_USE_ALL and LEADER_MIN_TRADES > LEADER_WINDOW
):
    sys.exit(
        "Invalid best-mode settings: CHILD_LEADER_WINDOW must be >= 0 and "
        "CHILD_LEADER_MIN must be >= 1 (and <= the window when window > 0)."
    )
if not (0 <= LOSER_MAX_RATE < 50) or BEST_SETTLE_S < 0:
    sys.exit("Invalid best-mode settings: CHILD_LOSER_MAX must be in [0, 50) and CHILD_BEST_SETTLE >= 0.")
INVERSE_SIGNAL = {"PUT": "CALL", "CALL": "PUT"}


def _to_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


# --------------------------------------------------------------------------- #
# Adaptive inversion
# --------------------------------------------------------------------------- #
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


# --------------------------------------------------------------------------- #
# Reporting
# --------------------------------------------------------------------------- #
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
        emoji += f" [C{'L' if c.loss_streak else 'W'}S {c.loss_streak or c.win_streak}]"
        print(
            f"\nEntry {poc.get('entry_spot')} -> Exit {poc.get('exit_spot')} | "
            f"Buy {poc.get('buy_price', order.get('stake'))} | "
            f"Signal {order.get('signal', 'n/a')}"
            + (f" (source {order.get('parent')}, INVERTED)" if order.get("inverted") else "")
            + (f" (copied from {order.get('leader')})" if order.get("leader") else "")
        )
        print(f"==========================================={emoji}")
        print(f"   TRADE RESOLVED | ID: {contract_id}    [URSVD {c.unresolved}]")
        print(f"   Result: {str(status).upper()}  MXLS{c.longest_loss} MXWS{c.longest_win}")
        print(f"   Current P&L: {profit:+.2f} USD MXPL {c.max_pl:.2f}")
        print(f"   Win rate: {win_rate:.0f}% {c.wins}W {c.losses}L     [MINPL {c.min_pl:.2f}]")
        if c.streak_line():
            print(f"   {c.streak_line()}")
        print("==========================================")
        print(f"   Min bankroll: {c.min_bankroll:.2f} USD ")
        print(f"   Net P&L: {c.net_pl:+.2f} USD     [TGTPL {target_status}]")
        print("==========================================")
        self.inversion(order, status)
        self.best_block(order)
        print()

    def best_block(self, order):
        c = self.c
        if c.best is None or not order or not order.get("leader"):
            return
        board = c.best.board
        executed = (
            f"{order['signal']} (INVERTED from {order['parent']})"
            if order.get("inverted")
            else order["signal"]
        )
        print("   ---------------- BEST PERFORMER ----------------")
        print(f"   Copied from: {order['leader']} ({order.get('leader_note')})")
        print(f"   Executed: {executed}")
        now = board.leader or "none"
        print(
            f"   Leader now: {now}"
            + (" (strong loser, adaptive inversion)" if board.leader and board.leader_invert else "")
        )
        eng_summary = c.best.loser_engine_summary()
        if eng_summary:
            print(f"   {eng_summary}")
        print(f"   Ranking now: {board.ranking_text()}")
        unranked = board.unranked_text()
        if unranked:
            print(f"   Not ranked: {unranked}")
        print("   ------------------------------------------------")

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


# --------------------------------------------------------------------------- #
# Ladder
# --------------------------------------------------------------------------- #
NAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,24}$")


async def fetch_nodes(timeout=5):
    async with websockets.connect(PARENT_URL, open_timeout=timeout) as ws:
        await ws.send(dumps({"token": FEED_TOKEN, "role": "registry", "op": "list"}))
        reply = loads(await asyncio.wait_for(ws.recv(), timeout))
    if reply.get("type") != "nodes":
        raise RuntimeError(reply.get("message", "unexpected reply from the parent"))
    return reply["nodes"]


def ordered_nodes(nodes):
    return sorted(nodes, key=lambda n: (n.get("step", 0), n["name"]))


def print_ladder(nodes):
    nodes = ordered_nodes(nodes)
    width = max(len(n["name"]) for n in nodes)
    print("The following is a list of active nodes (arrows point to the consumer):")
    for i, n in enumerate(nodes):
        print(
            f"  [{i}] {n['name']:<{width}}  step {n['step']}   {' -> '.join(n['path'])}"
        )
    return nodes


def choose_source(nodes):
    names = {n["name"] for n in nodes}
    while True:
        try:
            raw = input(
                "Enter the node you would like to subscribe to (name or number) [parent]: "
            ).strip()
        except EOFError:
            print("(no input available: subscribing to the parent)")
            return "parent"
        if not raw:
            return "parent"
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


def choose_mode(source):
    label = "the parent" if source == "parent" else f"'{source}'"
    print(f"How should this child handle the signals from {label}?")
    print("  [1] copy      execute the exact signals")
    print("  [2] adaptive  adaptive inversion of the signals (default)")
    print("  [3] best      copy the best performing node across ALL running nodes")
    print("                (the source chosen above is then not used)")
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


# --------------------------------------------------------------------------- #
# Best-performer ranking
# --------------------------------------------------------------------------- #
class LeaderBoard:
    def __init__(self, me):
        self.me = me
        self.peers = {}
        self.leader = None
        self.leader_invert = False
        self.previous_invert = False

    def _peer(self, name):
        return self.peers.setdefault(
            name,
            {
                "recent": [],
                "mode": None,
                "step": None,
                "connected": False,
                "descendant": False,
                "echo": False,
                "seq": -1,
            },
        )

    def update(self, name, metrics):
        """[FIX] Reject stale snapshots (lower seq than already seen)."""
        if not isinstance(metrics, dict):
            return
        peer = self._peer(name)
        seq = metrics.get("seq")
        if isinstance(seq, int):
            if seq < peer["seq"]:
                return
            peer["seq"] = seq
        peer["mode"] = metrics.get("mode")
        if isinstance(metrics.get("step"), int):
            peer["step"] = metrics["step"]
        if not isinstance(metrics.get("recent"), list):
            return
        recent = []
        for item in metrics["recent"]:
            try:
                recent.append((bool(item[0]), float(item[1])))
            except (TypeError, ValueError, IndexError):
                continue
        if isinstance(seq, int) or len(recent) >= len(peer["recent"]):
            peer["recent"] = recent

    def set_connected(self, name, flag):
        self._peer(name)["connected"] = bool(flag)

    def set_descendant(self, name, flag):
        self._peer(name)["descendant"] = bool(flag)

    def note_via(self, name, via):
        self._peer(name)["echo"] = self.me in (via or [])

    def forget(self, name):
        self.peers.pop(name, None)

    def window(self, name):
        recent = self.peers.get(name, {}).get("recent", [])
        if not LEADER_USE_ALL:
            recent = recent[-LEADER_WINDOW:]
        wins = sum(1 for won, _ in recent if won)
        return wins, len(recent) - wins, sum(profit for _, profit in recent)

    def eligible(self, name):
        p = self.peers.get(name)
        if (
            not p
            or not p["connected"]
            or p["descendant"]
            or p["echo"]
            or p["mode"] == "best"
        ):
            return False
        wins, losses, _ = self.window(name)
        return wins + losses >= LEADER_MIN_TRADES

    def ranking(self):
        loser_max = Fraction(str(LOSER_MAX_RATE)) / 100
        rows = []
        for name in self.peers:
            if not self.eligible(name):
                continue
            wins, losses, profit = self.window(name)
            rate = Fraction(wins, wins + losses)
            invert = LOSER_MAX_RATE > 0 and rate <= loser_max and rate < Fraction(1, 2)
            step = self.peers[name]["step"]
            rows.append(
                {
                    "name": name,
                    "wins": wins,
                    "losses": losses,
                    "profit": profit,
                    "rate": rate,
                    "invert": invert,
                    "effective": 1 - rate if invert else rate,
                    "step": step if isinstance(step, int) else 99,
                    "value": -profit if invert else profit,
                }
            )
        rows.sort(
            key=lambda r: (-r["effective"], r["invert"], r["step"], -r["value"], r["name"])
        )
        return rows

    def decide(self):
        rows = self.ranking()
        previous, self.previous_invert = self.leader, self.leader_invert
        if not rows:
            leader, invert = None, False
        else:
            top = rows[0]["effective"]
            tied = [r for r in rows if r["effective"] == top]
            chosen = next((r for r in tied if r["name"] == previous), None) or tied[0]
            leader, invert = chosen["name"], chosen["invert"]
        self.leader, self.leader_invert = leader, invert
        return rows, previous, (leader, invert) != (previous, self.previous_invert)

    def window_label(self):
        return "ALL resolved trades" if LEADER_USE_ALL else f"last {LEADER_WINDOW}"

    def rate_text(self, name):
        wins, losses, _ = self.window(name)
        total = wins + losses
        if not total:
            return "n/a"
        return f"{wins / total * 100:.0f}% on {self.window_label()} ({wins}W {losses}L)"

    def leader_text(self, name, invert):
        if not invert:
            return self.rate_text(name)
        wins, losses, _ = self.window(name)
        total = wins + losses
        if not total:
            return "n/a"
        return (
            f"STRONG LOSER {wins / total * 100:.0f}% on {self.window_label()} "
            f"({wins}W {losses}L) -> adaptive inversion of its signals"
        )

    def was_text(self, name, invert):
        text = self.leader_text(name, invert)
        wins, losses, _ = self.window(name)
        total = wins + losses
        if invert and total and wins / total * 100 > LOSER_MAX_RATE:
            text += f"; now above {LOSER_MAX_RATE:g}%, no longer a strong loser"
        return text

    def ranking_text(self, limit=8):
        rows = self.ranking()
        if not rows:
            return "(no node has enough resolved trades yet)"
        parts = []
        for r in rows[:limit]:
            text = f"{r['name']} {float(r['rate']) * 100:.0f}% ({r['wins']}W {r['losses']}L)"
            if r["invert"]:
                text += f" LOSER->{float(r['effective']) * 100:.0f}%eff"
            parts.append(text)
        more = len(rows) - limit
        return " | ".join(parts) + (f" | +{more} more" if more > 0 else "")

    def unranked_text(self):
        parts = []
        for name, p in sorted(self.peers.items()):
            if self.eligible(name):
                continue
            if not p["connected"]:
                why = "offline"
            elif p["mode"] == "best":
                why = "best-mode"
            elif p["descendant"] or p["echo"]:
                why = "downstream of me"
            else:
                wins, losses, _ = self.window(name)
                why = f"warming up {wins + losses}/{LEADER_MIN_TRADES}"
            parts.append(f"{name} ({why})")
        return ", ".join(parts)


class BestFollower:
    def __init__(self, child):
        self.c = child
        self.board = LeaderBoard(child.name)
        self.tasks = {}
        self.urls = {}
        self._timer = None
        self._first_dirty = None
        self.loser_engine = None
        self.loser_engine_for = None

    def loser_engine_summary(self):
        if self.loser_engine is None or self.loser_engine_for is None:
            return None
        eng = self.loser_engine
        return (
            f"Loser engine for {self.loser_engine_for}: "
            f"virtual {_rate_text(eng.virtual_wins, eng.virtual_losses)} | "
            f"threshold {_pct_text(eng.active_threshold)} "
            f"gap {eng.current_gap():.1f}pp | "
            f"next {'INVERT' if eng.inversion_mode else 'KEEP'}"
        )

    def _reset_loser_engine(self):
        self.loser_engine = None
        self.loser_engine_for = None

    def _ensure_loser_engine(self, leader):
        if self.loser_engine is None or self.loser_engine_for != leader:
            self.loser_engine = AdaptiveInversion()
            self.loser_engine_for = leader
            print(f"[BEST] strong-loser inversion engine started for {leader}")

    async def run(self):
        try:
            while True:
                try:
                    nodes = await fetch_nodes()
                except Exception:
                    nodes = None
                if nodes is not None:
                    self.sync(nodes)
                await asyncio.sleep(BEST_REFRESH_S)
        finally:
            if self._timer is not None:
                self._timer.cancel()
            for task in self.tasks.values():
                task.cancel()
            await asyncio.gather(*self.tasks.values(), return_exceptions=True)

    def sync(self, nodes):
        wanted = {}
        for n in nodes:
            name = n["name"]
            if name == self.c.name:
                continue
            wanted[name] = (
                PARENT_URL if name == "parent" else f"ws://{n['host']}:{n['port']}"
            )
            self.board.set_descendant(name, self.c.name in (n.get("path") or []))
        for name, url in wanted.items():
            task = self.tasks.get(name)
            if task is None or task.done() or self.urls.get(name) != url:
                if task is not None:
                    task.cancel()
                self.urls[name] = url
                self.tasks[name] = asyncio.create_task(self.peer_loop(name))
        for name in list(self.tasks):
            if name not in wanted:
                self.tasks.pop(name).cancel()
                self.urls.pop(name, None)
                self.board.forget(name)
        self.refresh()

    async def peer_loop(self, name):
        delay = 1
        while True:
            try:
                async with websockets.connect(
                    self.urls[name], open_timeout=10, ping_interval=20, ping_timeout=20
                ) as ws:
                    await ws.send(dumps({"token": FEED_TOKEN, "name": self.c.name}))
                    self.board.set_connected(name, True)
                    delay = 1
                    async for raw in ws:
                        await self.on_message(name, loads(raw))
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            finally:
                self.board.set_connected(name, False)
                self.refresh()
            await asyncio.sleep(delay)
            delay = min(delay * 2, 10)

    async def on_message(self, name, msg):
        kind = msg.get("type")
        if kind not in ("hello", "metrics", "signal"):
            return
        # [FIX] only authoritative snapshots update the ranking
        if kind in ("hello", "metrics"):
            self.board.update(name, msg.get("metrics"))
        if kind == "signal":
            self.board.note_via(name, msg.get("via"))
        self.refresh()
        if kind == "signal":
            await self.on_peer_signal(name, msg)

    def idle_text(self):
        watched = sum(1 for p in self.board.peers.values() if p["connected"])
        if watched == 0:
            return "[Best Offline] Looking for running nodes..."
        leader = self.board.leader
        if leader is None:
            return (
                f"[Best Active] Waiting for a leader: no running node has "
                f"{LEADER_MIN_TRADES} resolved trades yet ({watched} watched)"
            )
        how = " (strong loser, adaptive inversion)" if self.board.leader_invert else ""
        return f"[Best Active] Waiting for a signal from the leader, {leader}{how}..."

    def refresh(self, now=False):
        if self.c.stop is not None and self.c.stop.is_set():
            return
        leader = self.board.leader
        if now or leader is None or not self.board.eligible(leader):
            self._cancel_timer()
            self._rank()
            return
        loop = asyncio.get_running_loop()
        if self._first_dirty is None:
            self._first_dirty = loop.time()
        wait = min(
            BEST_SETTLE_S,
            max(0.0, self._first_dirty + BEST_SETTLE_MAX_S - loop.time()),
        )
        if self._timer is not None:
            self._timer.cancel()
        self._timer = loop.call_later(wait, self._settled)

    def _cancel_timer(self):
        if self._timer is not None:
            self._timer.cancel()
        self._timer = None
        self._first_dirty = None

    def _settled(self):
        self._timer = None
        self._first_dirty = None
        self._rank()

    def _rank(self):
        rows, previous, changed = self.board.decide()
        if changed:
            leader, invert = self.board.leader, self.board.leader_invert
            if leader is None:
                self._reset_loser_engine()
                print(
                    f"[BEST] No eligible leader (a node needs {LEADER_MIN_TRADES} "
                    f"resolved trades){f'; was {previous}' if previous else ''}"
                )
            else:
                was = (
                    f"  <- was {previous} "
                    f"({self.board.was_text(previous, self.board.previous_invert)})"
                    if previous
                    else ""
                )
                print(f"[BEST] Leader: {leader} ({self.board.leader_text(leader, invert)}){was}")
                print(f"       ranking: {self.board.ranking_text()}")
                if invert:
                    if self.loser_engine_for != leader:
                        self._reset_loser_engine()
                        self._ensure_loser_engine(leader)
                else:
                    if self.loser_engine is not None:
                        print(
                            f"[BEST] strong-loser inversion engine for "
                            f"{self.loser_engine_for} cleared (leader is no longer a strong loser)"
                        )
                    self._reset_loser_engine()
        if not self.c.busy:
            text = self.idle_text()
            if changed:
                self.c.state_text = text
            else:
                self.c.set_state(text)

    async def on_peer_signal(self, name, ev):
        if self.c.name in (ev.get("via") or []):
            return
        leader, invert = self.board.leader, self.board.leader_invert
        contract = ev.get("contract")
        if leader is None:
            if BEST_SHOW_IGNORED:
                print(f"[BEST] ignored {contract} from {name} (no leader yet)")
            return
        if name != leader:
            if BEST_SHOW_IGNORED:
                print(
                    f"[BEST] ignored {contract} from {name} "
                    f"(leader is {leader}: {self.board.leader_text(leader, invert)})"
                )
            return
        note = self.board.leader_text(leader, invert)
        ev = dict(ev)
        ev["_leader"] = leader
        ev["_leader_note"] = note
        ev["_best_engine"] = None
        if invert:
            self._ensure_loser_engine(leader)
            engine = self.loser_engine
            invert_now = engine.decide()
            ev["_best_engine"] = engine
            if invert_now:
                ev["_invert"] = True
            print(
                f"[BEST] {contract} from {leader} (strong loser, {note}) -> "
                f"{'INVERT to ' + INVERSE_SIGNAL.get(contract, contract) if invert_now else 'COPY as-is'}"
                f" [engine: {engine.explain()}]"
            )
        else:
            print(f"[BEST] {contract} from {leader} (leader, {note}) -> executing")
        await self.c.on_signal(ev)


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
                        "metrics": self.child.live_metrics(),
                        "ts": time.time(),
                    }
                )
            )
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


# --------------------------------------------------------------------------- #
# Child
# --------------------------------------------------------------------------- #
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

        self.inversion = AdaptiveInversion()
        self.reporter = Reporter(self)
        self.recent = deque(maxlen=BROADCAST_RECENT)
        self.best = None
        self.metrics_seq = 0  # [FIX]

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
        if self.best is not None:
            return "Best"
        return "Parent" if self.source == "parent" else self.source

    def live_metrics(self):
        return {
            "name": self.name,
            "step": self.step,
            "mode": "best" if BEST_MODE else ("adaptive" if INVERSION_ENABLED else "copy"),
            "seq": self.metrics_seq,  # [FIX]
            "recent": [[1 if won else 0, round(profit, 2)] for won, profit in self.recent],
            "wins": self.wins,
            "losses": self.losses,
            "net_pl": round(self.net_pl, 2),
            "win_streak": self.win_streak,
            "loss_streak": self.loss_streak,
        }

    def note_resolved(self, status, profit):
        if status in ("won", "lost"):
            self.recent.append((status == "won", profit))
            self.metrics_seq += 1  # [FIX] bump BEFORE publish
            if self.feed is not None:
                self.feed.publish({"type": "metrics", "metrics": self.live_metrics()})

    def show_idle(self):
        if self.best is not None:
            self.set_state(self.best.idle_text())
            return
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
            self.count_streak(self.win_streak_counts, prev_win_streak, self.win_streak)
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
            self.count_streak(self.loss_streak_counts, prev_loss_streak, self.loss_streak)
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

    async def on_source_message(self, msg):
        if msg.get("type") == "signal":
            await self.on_signal(msg)

    async def on_signal(self, ev):
        signal = ev.get("contract")
        symbol = ev.get("symbol")
        if self.stop.is_set() or signal not in ("CALL", "PUT") or not symbol:
            return
        if self.name in (ev.get("via") or []):
            return
        if MAX_EVENT_AGE_S is not None and time.time() - ev.get("ts", 0) > MAX_EVENT_AGE_S:
            print(f"[{self.tag()} Active] Signal {signal} ignored (stale)")
            return
        if self.ws is None:
            print(f"[Child] Signal {signal} ignored (Deriv not connected)")
            return
        if self.busy:
            print(f"[{self.tag()} Active] Signal {signal} ignored (trade still open)")
            return

        parent_signal = signal
        # best mode: the strong-loser engine already decided; adaptive: own engine; copy: never
        if BEST_MODE:
            inverted = bool(ev.get("_invert"))
        elif INVERSION_ENABLED:
            inverted = self.inversion.decide()
        else:
            inverted = False
        if inverted:
            signal = INVERSE_SIGNAL[parent_signal]

        stake = self.decide_stake()
        if STAKE_MODE == "fixed":
            self.stake = stake

        self.busy = True
        self.contract_id = None
        self.busy_since = time.monotonic()
        self.query_tries = 0
        self.pending_order = {
            "signal": signal,
            "parent": parent_signal,
            "inverted": inverted,
            "symbol": symbol,
            "stake": stake,
            "leader": ev.get("_leader"),
            "leader_note": ev.get("_leader_note"),
            "best_engine": ev.get("_best_engine"),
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
                "via": list(ev.get("via") or []) + [self.name],
                "metrics": self.live_metrics(),
            }
        )
        self.set_state(
            f"[{self.tag()} Active] Signal {parent_signal} received"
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
            self.note_resolved(status, profit)
            if STAKE_MODE == "fixed" and order is not None:
                self.stake = order["stake"]
            self.update_min_bankroll()
            if order is not None:
                engine = order.get("best_engine")
                if engine is not None:
                    engine.record_result(order, status)
                elif INVERSION_ENABLED and not BEST_MODE:
                    self.inversion.record_result(order, status)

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

    def on_error(self, data):
        err = data["error"]
        message = err.get("message", err)
        print(f"[Child] API error: {message}")
        if message == "Your account balance is insufficient to buy this contract.":
            print("[Child] balance exhausted. Stopping.")
            self.stop.set()
            return
        if data.get("req_id") == REQ_BUY and self.contract_id is None:
            self.release()
            self.show_idle()

    async def watchdog(self):
        while True:
            await asyncio.sleep(2)
            if not self.busy or self.ws is None:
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
                    else:
                        self.release()

                    pinger = asyncio.create_task(self.heartbeat())
                    try:
                        async for raw in ws:
                            data = loads(raw)
                            msg_type = data.get("msg_type")
                            if "error" in data:
                                self.on_error(data)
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
        if self.source == "parent":
            return PARENT_URL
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

    async def registry_loop(self, first):
        delay = 2
        while True:
            try:
                async with websockets.connect(
                    PARENT_URL, open_timeout=10, ping_interval=20, ping_timeout=20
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
        self.best = BestFollower(self) if BEST_MODE else None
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
            f"CHILD {self.name} | step {self.step} | "
            + (
                "follows the best performer across ALL running nodes"
                if BEST_MODE
                else f"subscribes to {self.source}"
            )
            + f" | chain: {' -> '.join(reply['path'])}"
        )
        print(
            f"FRESH SESSION | STAKE_MODE={STAKE_MODE} | "
            f"TP={'none' if TARGET_PL is None else f'+{TARGET_PL:.2f} USD'} | "
            f"ACCOUNT={CHILD_ACCOUNT_TYPE}"
        )
        if BEST_MODE:
            window_text = (
                "ALL resolved trades"
                if LEADER_USE_ALL
                else f"last {LEADER_WINDOW} resolved trades"
            )
            loser_text = (
                "strong losers are routed through their own adaptive inversion engine"
                if LOSER_MAX_RATE > 0
                else "strong-loser handling disabled"
            )
            print(
                f"SIGNALS=BEST PERFORMER | ranks on {window_text} "
                f"(min {LEADER_MIN_TRADES}) | {loser_text} | "
                f"re-reads the ladder every {BEST_REFRESH_S:g}s"
            )
        elif not INVERSION_ENABLED:
            print(f"SIGNALS=COPY | executes the exact signals from '{self.source}' (no inversion)")
        else:
            print(
                f"SIGNALS=ADAPTIVE INVERSION | THRESHOLD={INVERSION_THRESHOLD:g}% | "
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
            asyncio.create_task(self.best.run() if self.best else self.source_loop()),
            asyncio.create_task(self.watchdog()),
        ]
        try:
            await self.stop.wait()
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await self.feed.close()


# --------------------------------------------------------------------------- #
# Command line
# --------------------------------------------------------------------------- #
class _Parser(argparse.ArgumentParser):
    def error(self, message):
        sys.exit(
            f"Invalid arguments: {message}\n"
            "Usage: python child1e.py [NAME] [TP] [--source SOURCE] [--mode copy|adaptive|best]"
            " [--window N]  |  --list  |  --help"
        )


def parse_args(argv):
    p = _Parser(add_help=False)
    p.add_argument("name", nargs="?")
    p.add_argument("tp", nargs="?")
    p.add_argument("-s", "--source")
    p.add_argument("-m", "--mode", choices=("copy", "adaptive", "best"))
    p.add_argument("-w", "--window", type=int)
    p.add_argument("-l", "--list", action="store_true")
    p.add_argument("-h", "--help", action="store_true")
    return p.parse_intermixed_args(argv)


async def amain(args):
    global TARGET_PL, INVERSION_ENABLED, BEST_MODE, LEADER_WINDOW, LEADER_USE_ALL, LEADER_MIN_TRADES, BROADCAST_RECENT

    if args.window is not None:
        if args.window < 0:
            sys.exit("--window must be >= 0 (0 = all resolved trades).")
        LEADER_WINDOW = args.window
        LEADER_USE_ALL = LEADER_WINDOW == 0
        if os.environ.get("CHILD_LEADER_MIN") is None:
            LEADER_MIN_TRADES = 10 if LEADER_USE_ALL else LEADER_WINDOW
        BROADCAST_RECENT = 1000 if LEADER_USE_ALL else max(50, LEADER_WINDOW)
        if LEADER_MIN_TRADES < 1 or (
            not LEADER_USE_ALL and LEADER_MIN_TRADES > LEADER_WINDOW
        ):
            sys.exit(
                "With --window set, CHILD_LEADER_MIN must be >= 1 "
                "(and <= the window when window > 0)."
            )

    try:
        nodes = await fetch_nodes()
    except Exception as error:
        sys.exit(
            f"Cannot read the ladder from the parent at {PARENT_URL}: "
            f"{str(error) or type(error).__name__}\n"
            "Start the parent first, and check PARENT_URL and FEED_TOKEN."
        )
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
    if not NAME_RE.match(name) or name == "parent":
        sys.exit(
            f"Invalid name '{name}': use 1-24 letters, digits, '-' or '_' ('parent' is reserved)."
        )
    if name in taken:
        sys.exit(f"The name '{name}' is already on the ladder. Pick another name.")

    mode = (args.mode or os.environ.get("CHILD_MODE") or "").strip().lower()
    if mode and mode not in ("copy", "adaptive", "best"):
        sys.exit(f"Invalid mode '{mode}': use 'copy', 'adaptive' or 'best'.")
    if not mode and os.environ.get("CHILD_INVERSION") is not None:
        mode = "adaptive" if INVERSION_ENABLED else "copy"

    source = args.source or os.environ.get("CHILD_SOURCE") or ""
    step = None
    if mode == "best":
        if source:
            print("(best mode follows ALL running nodes; the given source is not used)")
        source = "*"
        asked_source = False
    else:
        if source and source not in taken:
            print_ladder(nodes)
            sys.exit(f"'{source}' is not an active node.")
        asked_source = not source
        if asked_source:
            ordered = print_ladder(nodes)
            source = await asyncio.to_thread(choose_source, ordered)
        step = next(n["step"] for n in nodes if n["name"] == source)
        if not mode:
            if sys.stdin.isatty() or asked_source:
                mode = await asyncio.to_thread(choose_mode, source)
            else:
                mode = "adaptive"
            if mode == "best":
                if asked_source:
                    print("(best mode follows ALL running nodes; the node you picked is not used)")
                source = "*"
                step = None
    INVERSION_ENABLED = mode == "adaptive"
    BEST_MODE = mode == "best"

    if not tp_given:
        if sys.stdin.isatty() or asked_source:
            TARGET_PL = await asyncio.to_thread(choose_tp)
        else:
            TARGET_PL = None

    if mode == "best":
        window_text = (
            "ALL resolved trades"
            if LEADER_USE_ALL
            else f"last {LEADER_WINDOW} resolved trades"
        )
        print(
            f"Following the best performer across ALL running nodes "
            f"(highest win rate on {window_text}). Mode: BEST PERFORMER.\n"
        )
    else:
        print(
            f"Subscribing to '{source}' (step {step}); this child will be step {step + 1}. "
            f"Mode: {'COPY (exact signals)' if mode == 'copy' else 'ADAPTIVE inversion'}.\n"
        )
    await Child(name, source).run()


def main():
    args = parse_args(sys.argv[1:])
    if args.help:
        print(__doc__)
        return
    try:
        asyncio.run(amain(args))
    except KeyboardInterrupt:
        print("Stopped")


if __name__ == "__main__":
    main()