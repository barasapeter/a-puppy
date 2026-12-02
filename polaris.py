"""
Deriv tick bot with session-wide adaptive signal inversion.

Strategy: place DEFAULT_SIGNAL (PUT) on every tick, locked until the current
contract resolves. No streak logic, no market-bias inference, no buckets.

Inversion is driven by a single bucket whose virtual win rate is the
hypothetical result of every trade had it been placed as DEFAULT_SIGNAL
(virtual_win = won != inverted). When that virtual rate falls to/below the
active threshold minus the hysteresis gap, signals are inverted (PUT->CALL);
when it rises to/above the active threshold plus the gap, signals revert to
DEFAULT_SIGNAL. Threshold ledger, loss factors, bounds, martingale/bold,
recovery, logging, status queries, publish, and registry are unchanged.

[REGISTRY] A child announces itself with
    {"token": ..., "mode": "registry", "name": ..., "port": ..., "upstream": ...}
The parent tracks {name -> {port, upstream}} and answers
    {"action": "list"}         with the current registry_update snapshot
    {"action": "set_upstream", "upstream": "..."}
Every registry_update carries a pre-rendered tree_text.
"""

import asyncio
import json
import math
import os
import time
import math
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from statistics import median_low
import sys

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
ACCOUNT_TYPE = "demo"
SYMBOLS = ["1HZ100V"]
CURRENCY = "USD"

DEFAULT_SIGNAL = "PUT"

LOOKAHEAD = 1
AUTO_LOOKAHEAD = False
MAX_LOOKAHEAD = 3

USE_PROPOSALS = False
PRINT_TICKS = True

BASE_STAKE = 1
MARTINGALE_MULTIPLIER = 2
MAX_MARTINGALE_STEPS = 10
MAX_STAKE = 1500.0
TARGET_PL = 15 or float("inf")  # infinite for testing purposes only

STAKE_MODE = "martingale"
PAYOUT_RATE = 0.90
BOLD_MAX_SESSION_LOSS = None

UNRESOLVED_TIMEOUT_TICKS = 10
STATUS_QUERY_ENABLED = True
QUERY_MAX_FAILURES = 3
ASSUME_LOSS_ON_TIMEOUT = True

RECOVERY_ENABLED = True

LOSS_LOG_ENABLED = False
LOSS_LOG_FILE = "loss_events.json"
WIN_LOG_ENABLED = False
WIN_LOG_FILE = "win_events.json"
TICK_LOG_SIZE = 40

PUBLISH_ENABLED = True
PUBLISH_HOST = "127.0.0.1"
PUBLISH_PORT = 8765
PUBLISH_TOKEN = "change-me"

INVERSION_THRESHOLD = 46.0
INVERSION_HYSTERESIS_GAP = 3

THRESHOLD_LOSS_FACTORS = (3.0, 3.5, 4.5)
THRESHOLD_FACTOR_INCREMENT = 2.0
THRESHOLD_MIN = 20.0
THRESHOLD_MAX = 90.0
THRESHOLD_PRECISION = 6

VIRTUAL_WIN_RATE_MODE = "ALL"

REQ_TICKS, REQ_BUY, REQ_POC = 1, 5005, 7007
REQ_POC_QUERY = 7008
REQ_PROPOSAL = {"CALL": 8001, "PUT": 8002}

INVERSE_SIGNAL = {"PUT": "CALL", "CALL": "PUT"}


def timestamp(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%H:%M:%S")


def _to_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _to_int(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _fmt_tick(t):
    if t is None:
        return None
    return f"{timestamp(t['epoch'])} | {t['price']} | {t['dir']} [{t['cnt']}]"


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


def validate_adaptive_config():
    if not (0.0 <= INVERSION_THRESHOLD <= 100.0):
        raise ValueError("INVERSION_THRESHOLD must be between 0 and 100")
    if (
        not isinstance(INVERSION_HYSTERESIS_GAP, (int, float))
        or isinstance(INVERSION_HYSTERESIS_GAP, bool)
        or INVERSION_HYSTERESIS_GAP < 0
    ):
        raise ValueError("INVERSION_HYSTERESIS_GAP must be a non-negative number")
    if not (0.0 <= THRESHOLD_MIN <= THRESHOLD_MAX <= 100.0):
        raise ValueError("THRESHOLD_MIN/MAX must satisfy 0 <= MIN <= MAX <= 100")
    if not (THRESHOLD_MIN <= INVERSION_THRESHOLD <= THRESHOLD_MAX):
        raise ValueError("INVERSION_THRESHOLD must lie inside the threshold bounds")
    if not THRESHOLD_LOSS_FACTORS or any(
        (not isinstance(x, (int, float)) or isinstance(x, bool) or x <= 0)
        for x in THRESHOLD_LOSS_FACTORS
    ):
        raise ValueError("THRESHOLD_LOSS_FACTORS must contain positive numbers")
    if (
        not isinstance(THRESHOLD_FACTOR_INCREMENT, (int, float))
        or isinstance(THRESHOLD_FACTOR_INCREMENT, bool)
        or THRESHOLD_FACTOR_INCREMENT < 0
    ):
        raise ValueError("THRESHOLD_FACTOR_INCREMENT must be a non-negative number")
    if (
        isinstance(THRESHOLD_PRECISION, bool)
        or not isinstance(THRESHOLD_PRECISION, int)
        or THRESHOLD_PRECISION < 0
    ):
        raise ValueError("THRESHOLD_PRECISION must be a non-negative integer")
    if DEFAULT_SIGNAL not in INVERSE_SIGNAL:
        raise ValueError("DEFAULT_SIGNAL must be a key of INVERSE_SIGNAL")
    if STAKE_MODE not in ("martingale", "bold"):
        raise ValueError('STAKE_MODE must be "martingale" or "bold"')
    if not (0.0 < PAYOUT_RATE <= 2.0):
        raise ValueError("PAYOUT_RATE must be in (0, 2]")
    if BOLD_MAX_SESSION_LOSS is not None and BOLD_MAX_SESSION_LOSS <= 0:
        raise ValueError("BOLD_MAX_SESSION_LOSS must be positive or None")


validate_adaptive_config()


# --------------------------------------------------------------------------- #
# State containers
# --------------------------------------------------------------------------- #
@dataclass(slots=True)
class SymbolState:
    prev: float | None = None
    direction: str | None = None
    count: int = 0
    tick_idx: int = 0
    recent: deque = field(default_factory=lambda: deque(maxlen=30))
    tick_log: deque = field(default_factory=lambda: deque(maxlen=TICK_LOG_SIZE))

    def reset_stream(self):
        self.prev = None
        self.direction = None
        self.count = 0
        self.recent.clear()


@dataclass(slots=True)
class Order:
    symbol: str
    contract_type: str
    signal_idx: int
    t_sent: float
    contract_id: int | None = None
    signal: dict | None = None
    confirm_idx: int | None = None
    query_attempts: int = 0
    query_failures: int = 0
    query_outstanding: bool = False
    original_signal: str | None = None
    inverted: bool = False


class InversionBucket:
    def __init__(self):
        self.real_wins = self.real_losses = 0
        self.virtual_wins = self.virtual_losses = 0
        self.virtual_history = []
        self.inv_wins = self.inv_losses = 0
        self.noninv_wins = self.noninv_losses = 0
        self.baseline_threshold = _round_pct(INVERSION_THRESHOLD)
        self.active_threshold = self.baseline_threshold
        self.inversion_mode = False
        self.threshold_ledger = []
        self.threshold_event_id = 0
        self.threshold_loss_streak = 0
        self.last_threshold_change = None


# --------------------------------------------------------------------------- #
# Bot
# --------------------------------------------------------------------------- #
class Bot:
    def __init__(self):
        self.ws = None
        self.reconnects = 0
        self.symbols = {s: SymbolState() for s in SYMBOLS}
        self.start_time = time.monotonic()

        self.lookahead = LOOKAHEAD
        self.lag_samples = deque(maxlen=5)

        self.busy = False
        self.order = None
        self.resolved = set()
        self.assumed_losses = set()
        self.proposals = {}

        self.stake = BASE_STAKE
        self.mg_step = 0
        self.balance = None

        self.wins = self.losses = self.unresolved = 0
        self.net_pl = self.max_pl = self.min_pl = 0.0
        self.win_streak = self.loss_streak = 0
        self.longest_win = self.longest_loss = 0
        self.target_hits = 0
        self.basket = 0.0
        self.min_bankroll = BASE_STAKE
        self.loss_streak_counts = {}
        self.win_streak_counts = {}
        self.clients = {}       # [PUBLISH] signal subscribers: ws -> Queue
        self.registry = {}      # [REGISTRY] name -> {"port", "upstream"}

        self.trade_meta = {}
        self.inv = InversionBucket()

    # ----------------------------------------------------------------- utils
    def release(self):
        self.busy = False
        self.order = None

    async def send(self, payload):
        await self.ws.send(dumps(payload))

    def uptime_text(self):
        s = int(time.monotonic() - self.start_time)
        d, s = divmod(s, 86400)
        h, s = divmod(s, 3600)
        m, s = divmod(s, 60)
        return (f"{d}d " if d else "") + f"{h}h {m:02d}m {s:02d}s"

    # ----------------------------------------------------------------- [PUBLISH]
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
            print(f"[PUBLISH] failed: {str(error)}")

    async def _pump(self, ws, q):
        try:
            while True:
                await ws.send(await q.get())
        except websockets.ConnectionClosed:
            pass

    async def client_handler(self, ws, *_):
        """Dispatch: 'signal' subscriber (default) or [REGISTRY] node."""
        name = "child"
        mode = "signal"
        ok = not PUBLISH_TOKEN
        msg = {}
        try:
            msg = loads(await asyncio.wait_for(ws.recv(), 5))
            if isinstance(msg, dict):
                name = str(msg.get("name") or name)[:32]
                mode = str(msg.get("mode") or "signal")[:16]
                ok = not PUBLISH_TOKEN or msg.get("token") == PUBLISH_TOKEN
        except Exception:
            pass
        if not ok:
            await ws.close(1008, "unauthorized")
            return
        if mode == "registry":
            await self._registry_handler(ws, name, msg)
        else:
            await self._signal_handler(ws, name)

    async def _signal_handler(self, ws, name):
        """Classic signal subscriber (a child consuming the master's feed)."""
        q = asyncio.Queue(maxsize=200)
        self.clients[ws] = q
        print(f"[PUBLISH] child '{name}' connected ({len(self.clients)} total)")
        pump = None
        try:
            await ws.send(dumps({"type": "hello", "ts": time.time()}))
            pump = asyncio.create_task(self._pump(ws, q))
            async for _ in ws:
                pass
        except websockets.ConnectionClosed:
            pass
        finally:
            if pump is not None:
                pump.cancel()
            self.clients.pop(ws, None)
            print(f"[PUBLISH] child '{name}' disconnected ({len(self.clients)} left)")

    # [REGISTRY] ---------------------------------------------------------
    async def _registry_handler(self, ws, name, msg):
        """A child node: track name/port/upstream; answer list/set_upstream."""
        port = msg.get("port")
        upstream = str(msg.get("upstream") or "parent")[:32]
        if port is None:
            await ws.send(dumps({"type": "error", "message": "port required"}))
            return
        entry = {"port": int(port), "upstream": upstream}
        self.registry[name] = entry
        print(f"[REGISTRY] '{name}' registered (port {port}, upstream '{upstream}')")
        try:
            await ws.send(dumps(self._registry_message()))
            async for raw in ws:
                m = loads(raw)
                action = m.get("action")
                if action == "list":
                    await ws.send(dumps(self._registry_message()))
                elif action == "set_upstream":
                    if name in self.registry:
                        self.registry[name]["upstream"] = str(
                            m.get("upstream") or "parent"
                        )[:32]
                        await ws.send(dumps(self._registry_message()))
                        print(
                            f"[REGISTRY] '{name}' -> upstream "
                            f"'{self.registry[name]['upstream']}'"
                        )
        except websockets.ConnectionClosed:
            pass
        finally:
            if self.registry.get(name) is entry:
                self.registry.pop(name, None)
            print(f"[REGISTRY] '{name}' unregistered")

    def _registry_message(self):
        return {
            "type": "registry_update",
            "children": [
                {"name": n, "port": i["port"], "upstream": i["upstream"]}
                for n, i in self.registry.items()
            ],
            "tree_text": self._build_tree_text(),
        }

    def _build_tree_text(self):
        nodes = {
            n: {"name": n, "port": i["port"], "upstream": i["upstream"], "children": []}
            for n, i in self.registry.items()
        }
        roots = []
        for node in nodes.values():
            up = node["upstream"]
            if up in nodes and up != node["name"]:
                nodes[up]["children"].append(node)
            else:
                roots.append(node)
        lines = ["[parent] (broadcasting signals)"]

        def render(node, prefix="  "):
            lines.append(f"{prefix}[{node['name']}] (port {node['port']})")
            for child in node["children"]:
                render(child, prefix + "  ")

        for root in roots:
            render(root)
        return "\n".join(lines)

    # [STREAKS] ---------------------------------------------------------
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

    # [INVERT] ----------------------------------------------------------
    def virtual_rate_pct(self):
        b = self.inv
        total = b.virtual_wins + b.virtual_losses
        if total == 0:
            return None
        return b.virtual_wins * 100.0 / total

    def inversion_active(self):
        rate = self.virtual_rate_pct()
        return False if rate is None else rate <= self.inv.active_threshold

    def decide_inversion(self):
        b = self.inv
        rate = self.virtual_rate_pct()
        if rate is None:
            b.inversion_mode = False
        elif rate <= b.active_threshold - INVERSION_HYSTERESIS_GAP:
            b.inversion_mode = True
        elif rate >= b.active_threshold + INVERSION_HYSTERESIS_GAP:
            b.inversion_mode = False
        return b.inversion_mode

    def inversion_decision_text(self, original_signal, requested):
        b = self.inv
        rate = self.virtual_rate_pct()
        on_b = b.active_threshold - INVERSION_HYSTERESIS_GAP
        off_b = b.active_threshold + INVERSION_HYSTERESIS_GAP
        if rate is None:
            reason = "no resolved virtual outcomes"
            rate_text = "n/a"
        elif rate <= on_b:
            reason = f"virtual <= ON boundary {on_b:.1f}%"
            rate_text = f"{rate:.1f}%"
        elif rate >= off_b:
            reason = f"virtual >= OFF boundary {off_b:.1f}%"
            rate_text = f"{rate:.1f}%"
        else:
            reason = (
                f"hysteresis band {on_b:.1f}%-{off_b:.1f}%; "
                f"retained {'ON' if b.inversion_mode else 'OFF'}"
            )
            rate_text = f"{rate:.1f}%"
        return (
            f"[INVERSION] orig {original_signal} -> "
            f"{'INVERT' if requested else 'KEEP'} | "
            f"virtual {rate_text} ({b.virtual_wins}W {b.virtual_losses}L) | "
            f"threshold {_pct_text(b.active_threshold)} | "
            f"mode {'ON' if b.inversion_mode else 'OFF'} ({reason})"
        )

    def record_virtual_outcome(self, virtual_win):
        b = self.inv
        outcome = bool(virtual_win)
        b.virtual_history.append(outcome)
        if outcome:
            b.virtual_wins += 1
        else:
            b.virtual_losses += 1

    # [THRESHOLD] (single bucket) ---------------------------------------
    def reversed_loss_event_ids(self):
        return {
            event["reverses_event_id"]
            for event in self.inv.threshold_ledger
            if event["kind"] == "reversal"
        }

    def threshold_unreversed_losses(self, inverted):
        reversed_ids = self.reversed_loss_event_ids()
        return sum(
            1
            for event in self.inv.threshold_ledger
            if event["kind"] == "loss"
            and event["inverted"] is bool(inverted)
            and event["event_id"] not in reversed_ids
        )

    def threshold_factor(self, position):
        if position <= len(THRESHOLD_LOSS_FACTORS):
            return float(THRESHOLD_LOSS_FACTORS[position - 1])
        return float(
            THRESHOLD_LOSS_FACTORS[-1]
            + THRESHOLD_FACTOR_INCREMENT * (position - len(THRESHOLD_LOSS_FACTORS))
        )

    def apply_threshold_delta(self, delta):
        b = self.inv
        before = b.active_threshold
        b.active_threshold = _round_pct(
            min(THRESHOLD_MAX, max(THRESHOLD_MIN, before + delta))
        )
        return _round_pct(b.active_threshold - before)

    def update_threshold(self, inverted, won):
        b = self.inv
        inverted = bool(inverted)
        b.threshold_event_id += 1
        reversed_ids = self.reversed_loss_event_ids()

        if won:
            b.threshold_loss_streak = 0
            match = None
            for event in reversed(b.threshold_ledger):
                if (
                    event["kind"] == "loss"
                    and event["inverted"] is inverted
                    and event["event_id"] not in reversed_ids
                ):
                    match = event
                    break

            if match is None:
                b.threshold_ledger.append(
                    {
                        "event_id": b.threshold_event_id,
                        "kind": "win_no_match",
                        "inverted": inverted,
                        "delta": 0.0,
                        "applied": 0.0,
                        "reverses_event_id": None,
                    }
                )
                b.last_threshold_change = {
                    "kind": "win_no_match",
                    "change": 0.0,
                    "intended": 0.0,
                    "entry_inverted": inverted,
                    "position": 0,
                }
                return

            delta = -float(match["applied"])
            actual = self.apply_threshold_delta(delta)
            b.threshold_ledger.append(
                {
                    "event_id": b.threshold_event_id,
                    "kind": "reversal",
                    "inverted": inverted,
                    "delta": delta,
                    "applied": actual,
                    "factor": float(match["factor"]),
                    "reverses_event_id": match["event_id"],
                    "position": match["position"],
                }
            )
            b.last_threshold_change = {
                "kind": "reversal",
                "change": actual,
                "intended": delta,
                "entry_inverted": inverted,
                "position": match["position"],
                "factor": float(match["factor"]),
            }
            return

        b.threshold_loss_streak += 1
        position = self.threshold_unreversed_losses(inverted) + 1
        factor = self.threshold_factor(position)
        delta = -factor if inverted else factor
        actual = self.apply_threshold_delta(delta)
        b.threshold_ledger.append(
            {
                "event_id": b.threshold_event_id,
                "kind": "loss",
                "inverted": inverted,
                "delta": delta,
                "applied": actual,
                "factor": factor,
                "position": position,
            }
        )
        b.last_threshold_change = {
            "kind": "loss",
            "change": actual,
            "intended": delta,
            "entry_inverted": inverted,
            "position": position,
            "factor": factor,
        }

    def threshold_change_text(self):
        info = self.inv.last_threshold_change
        if info is None:
            return "none yet"
        change = info["change"]
        intended = info["intended"]
        clamp = (
            ""
            if change == intended
            else f" (wanted {_signed_pct_text(intended)}; stopped at the bound)"
        )
        side = "inverted" if info["entry_inverted"] else "normal"
        if info["kind"] == "loss":
            return f"{_signed_pct_text(change)}{clamp} (loss #{info['position']}, {side}: factor {info['factor']:g})"
        if info["kind"] == "reversal":
            return f"{_signed_pct_text(change)}{clamp} (win reversed loss #{info['position']} {side} factor {info['factor']:g})"
        return f"0.0% (win: no unreversed {side} loss adjustment exists)"

    def record_inversion_result(self, meta, status):
        if status not in ("won", "lost") or meta is None:
            return
        b = self.inv
        won = status == "won"
        inverted = meta["inverted"]

        if won:
            b.real_wins += 1
        else:
            b.real_losses += 1

        # Virtual win rate = hypothetical result assuming every trade had been
        # placed with DEFAULT_SIGNAL (i.e. never inverted).
        virtual_win = won != inverted
        self.record_virtual_outcome(virtual_win)

        if inverted:
            if won:
                b.inv_wins += 1
            else:
                b.inv_losses += 1
        else:
            if won:
                b.noninv_wins += 1
            else:
                b.noninv_losses += 1

        self.update_threshold(inverted, won)

    def inversion_report(self, meta, status, contract_id):
        if status not in ("lost", "won"):
            return
        if meta is None:
            print(
                f"[INVERT] no inversion metadata for contract {contract_id}: not counted"
            )
            return
        b = self.inv
        outcome = "WIN" if status == "won" else "LOSS"
        mode = "ON" if self.decide_inversion() else "OFF"
        rate = self.virtual_rate_pct()
        print("   ---------------- ADAPTIVE INVERSION ----------------")
        print(f"   Original signal: {meta['original']}")
        print(f"   Executed signal: {meta['executed']}")
        print(f"   Inverted: {'YES' if meta['inverted'] else 'NO'}")
        print(f"   Actual outcome: {outcome}")
        print(f"   Real Win Rate: {_rate_text(b.real_wins, b.real_losses)}")
        print(f"   Virtual Win Rate (ALL): {_rate_text(b.virtual_wins, b.virtual_losses)}")
        print(f"   Inverted Trades: {b.inv_wins}W {b.inv_losses}L")
        print(f"   Non-Inverted Trades: {b.noninv_wins}W {b.noninv_losses}L")
        print(f"   Cumulative (all directions): {self.wins}W {self.losses}L")
        print(f"   Baseline Threshold: {_pct_text(b.baseline_threshold)}")
        print(f"   Active Threshold: {_pct_text(b.active_threshold)}")
        print(f"   Threshold Ledger Events: {len(b.threshold_ledger)} (append-only)")
        print(
            f"   Unreversed Normal Losses: "
            f"{self.threshold_unreversed_losses(False)}"
        )
        print(
            f"   Unreversed Inverted Losses: "
            f"{self.threshold_unreversed_losses(True)}"
        )
        print(f"   Last Adjustment: {self.threshold_change_text()}")
        if rate is None:
            reason = "no resolved virtual outcomes"
        elif rate <= b.active_threshold - INVERSION_HYSTERESIS_GAP:
            reason = f"virtual {rate:.1f}% <= ON boundary {b.active_threshold - INVERSION_HYSTERESIS_GAP:.1f}%"
        elif rate >= b.active_threshold + INVERSION_HYSTERESIS_GAP:
            reason = f"virtual {rate:.1f}% >= OFF boundary {b.active_threshold + INVERSION_HYSTERESIS_GAP:.1f}%"
        else:
            reason = f"hysteresis band; retaining previous mode ({mode})"
        print(f"   Inversion for next signal: {mode} ({reason})")
        print("   ----------------------------------------------------")

    # [LOSSLOG] ---------------------------------------------------------
    def build_signal_info(self, contract_type, mode, original_signal, inverted):
        try:
            last = self.tick_log_last()
            return {
                "idx": last["idx"] if last else None,
                "contract": contract_type,
                "original_signal": original_signal,
                "inverted": inverted,
                "stake": self.stake,
                "step": self.mg_step,
                "mode": mode,
            }
        except Exception:
            return None

    def tick_log_last(self):
        for st in self.symbols.values():
            if st.tick_log:
                return st.tick_log[-1]
        return None

    @staticmethod
    def _tick_by_idx(st, idx):
        for t in st.tick_log:
            if t["idx"] == idx:
                return t
        return None

    def build_trade_record(self, order, poc, contract_id, kind):
        st = self.symbols.get(order.symbol) if order is not None else None
        sig = order.signal if order is not None else None

        base = {
            "logged_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            f"{kind}_no": self.losses if kind == "loss" else self.wins,
            f"on_{kind}_streak": (
                self.loss_streak if kind == "loss" else self.win_streak
            ),
            "contract_id": contract_id,
            "symbol": order.symbol if order is not None else None,
        }
        if st is None or sig is None:
            base["note"] = "signal context unavailable (e.g. reconnect mid-trade)"
            base["outcome"] = self._outcome(poc)
            return base

        sig_idx = sig["idx"]
        exp_idx = sig_idx + self.lookahead

        entry_time = _to_int(poc.get("entry_tick_time"))
        exit_time = _to_int(poc.get("exit_tick_time"))
        entry_spot = _to_float(poc.get("entry_spot"))
        exit_spot = _to_float(poc.get("exit_spot"))

        entry_t = None
        for t in st.tick_log:
            if (
                t["idx"] > sig_idx
                and entry_time is not None
                and t["epoch"] == entry_time
            ):
                entry_t = t
                break
        if entry_t is None and entry_spot is not None:
            for t in st.tick_log:
                if t["idx"] > sig_idx and t["price"] == entry_spot:
                    entry_t = t
                    break

        exit_t = None
        if entry_t is not None:
            for t in st.tick_log:
                if t["idx"] <= entry_t["idx"]:
                    continue
                if (exit_time is not None and t["epoch"] == exit_time) or (
                    exit_time is None
                    and exit_spot is not None
                    and t["price"] == exit_spot
                ):
                    exit_t = t
                    break

        sig_t = self._tick_by_idx(st, sig_idx)
        exp_t = self._tick_by_idx(st, exp_idx)
        conf_t = (
            self._tick_by_idx(st, order.confirm_idx)
            if order.confirm_idx is not None
            else None
        )

        start_idx = sig_idx
        end_idx = exit_t["idx"] if exit_t is not None else st.tick_idx
        tags = {}

        def tag(idx, label):
            if idx is not None:
                tags.setdefault(idx, []).append(label)

        tag(sig_idx, "SIGNAL")
        tag(exp_idx, "EXPECTED")
        tag(order.confirm_idx, "CONFIRMED")
        tag(entry_t["idx"] if entry_t else None, "ENTRY")
        tag(exit_t["idx"] if exit_t else None, "EXIT")
        tape = []
        for t in st.tick_log:
            if start_idx <= t["idx"] <= end_idx:
                line = _fmt_tick(t)
                if t["idx"] in tags:
                    line += "  <- " + "+".join(tags[t["idx"]])
                tape.append(line)

        record = dict(base)
        record["1_signal"] = {
            "tick": _fmt_tick(sig_t),
            "price": sig_t["price"] if sig_t else None,
            "order": f"{sig['contract']} stake {sig['stake']:.2f} step {sig['step']} ({sig['mode']})",
            "original_signal": sig.get("original_signal"),
            "executed_signal": sig["contract"],
            "inverted": "YES" if sig.get("inverted") else "NO",
        }
        record["2_expected_tick"] = {
            "tick": _fmt_tick(exp_t),
            "price": exp_t["price"] if exp_t else None,
        }
        record["3_execution"] = {
            "confirmed_tick": _fmt_tick(conf_t),
            "confirmed_at_expected_tick": (
                None if order.confirm_idx is None else order.confirm_idx == exp_idx
            ),
            "entry_tick": _fmt_tick(entry_t),
            "entry_at_expected_tick": (
                None if entry_t is None else entry_t["idx"] == exp_idx
            ),
            "entry_ticks_after_expected": (
                None if entry_t is None else entry_t["idx"] - exp_idx
            ),
            "entry_ticks_after_signal": (
                None if entry_t is None else entry_t["idx"] - sig_idx
            ),
        }
        record["outcome"] = self._outcome(poc)
        record["tape"] = tape
        return record

    @staticmethod
    def _outcome(poc):
        entry = _to_float(poc.get("entry_spot"))
        exit_ = _to_float(poc.get("exit_spot"))
        return {
            "entry": entry,
            "exit": exit_,
            "exit_minus_entry": (
                None if entry is None or exit_ is None else round(exit_ - entry, 8)
            ),
            "profit": _to_float(poc.get("profit")),
        }

    @staticmethod
    def save_record(record, path):
        data = []
        if os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if not isinstance(data, list):
                    raise ValueError("loss log is not a JSON array")
            except Exception:
                backup = f"{path}.corrupt-{int(time.time())}"
                os.replace(path, backup)
                print(f"[LOSSLOG] unreadable log moved to {backup}")
                data = []

        data.append(record)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        os.replace(tmp, path)

    def log_trade(self, order, poc, contract_id, status):
        if status == "lost":
            kind, enabled, path, count = (
                "loss", LOSS_LOG_ENABLED, LOSS_LOG_FILE, self.losses,
            )
        elif status == "won":
            kind, enabled, path, count = (
                "win", WIN_LOG_ENABLED, WIN_LOG_FILE, self.wins,
            )
        else:
            return
        if not enabled:
            return
        try:
            record = self.build_trade_record(order, poc, contract_id, kind)
            self.save_record(record, path)
            print(f"[LOSSLOG] {kind} #{count} saved -> {path}")
        except Exception as error:
            print(f"[LOSSLOG] failed to save {kind} record: {str(error)}")

    # ------------------------------------------------------------ tick logic
    async def on_tick(self, tick):
        symbol = tick["symbol"]
        st = self.symbols.get(symbol)
        if st is None:
            return

        price = float(tick["quote"])
        epoch = tick["epoch"]

        st.tick_idx += 1
        st.recent.append((epoch, st.tick_idx))
        prev, st.prev = st.prev, price

        if prev is None:
            tape_dir = "-"
        elif price > prev:
            tape_dir = "UP"
        elif price < prev:
            tape_dir = "DOWN"
        else:
            tape_dir = "FLAT"
        st.tick_log.append(
            {
                "idx": st.tick_idx,
                "epoch": epoch,
                "price": price,
                "dir": tape_dir,
                "cnt": 0,
            }
        )

        await self.check_unresolved_timeout(st, symbol)

        if prev is None:
            print(f"RUN {self.uptime_text()} | {symbol} | {price} | Waiting")
            return

        logs = []

        if price > prev:
            direction = "UP"
        elif price < prev:
            direction = "DOWN"
        else:
            st.direction, st.count = None, 0
            if PRINT_TICKS:
                logs.append(
                    f"RUN {self.uptime_text()} [{self.reconnects}] | "
                    f"{symbol} | {price:.2f} | FLAT"
                )
            if logs:
                print("\n".join(logs))
            return

        if st.direction == direction:
            st.count += 1
        else:
            st.direction, st.count = direction, 1

        st.tick_log[-1]["cnt"] = st.count

        note = ""
        # Trigger a trade on every tick, but only when the circuit is free.
        if self.busy:
            note = " | [SKIP] contract still open"
        else:
            original_signal = DEFAULT_SIGNAL
            inversion_requested = (
                original_signal in INVERSE_SIGNAL and self.decide_inversion()
            )
            inversion_text = self.inversion_decision_text(
                original_signal, inversion_requested
            )
            contract_type = (
                INVERSE_SIGNAL[original_signal]
                if inversion_requested
                else original_signal
            )
            inverted = contract_type != original_signal

            mode = await self.place_order(
                symbol,
                contract_type,
                st.tick_idx,
                original_signal,
                inverted,
            )
            if self.order is not None:
                self.publish(
                    {"type": "signal", "symbol": symbol, "contract": contract_type}
                )

            if LOSS_LOG_ENABLED and self.order is not None:
                self.order.signal = self.build_signal_info(
                    contract_type, mode, original_signal, inverted
                )

            note = (
                f" | [ORDER {contract_type}] stake {self.stake:.2f} {CURRENCY} | "
                f"step {self.mg_step} | {mode}"
                f" | orig {original_signal} inv {'YES' if inverted else 'NO'}"
                f" | {inversion_text}"
            )

        if PRINT_TICKS or note:
            logs.append(
                f"RUN {self.uptime_text()} [{self.reconnects}] | "
                f"{symbol} | {price:.2f} | "
                f"{direction:<4} [{st.count}]{note}"
            )
        if logs:
            print("\n".join(logs))

    # --------------------------------------------------------------- orders
    async def place_order(
        self, symbol, contract_type, signal_idx,
        original_signal=None, inverted=False,
    ):
        stake = self.stake
        prop = self.proposals.get((symbol, contract_type)) if USE_PROPOSALS else None

        if prop and prop[1] == stake:
            payload = {"buy": prop[0], "price": stake, "req_id": REQ_BUY}
            mode = "proposal"
        else:
            payload = {
                "buy": "1",
                "price": stake,
                "parameters": {
                    "amount": round(stake, 2),
                    "basis": "stake",
                    "contract_type": contract_type,
                    "currency": CURRENCY,
                    "duration": 1,
                    "duration_unit": "t",
                    "underlying_symbol": symbol,
                },
                "req_id": REQ_BUY,
            }
            mode = "direct"

        self.busy = True
        self.order = Order(symbol, contract_type, signal_idx, time.monotonic())
        self.order.original_signal = (
            original_signal if original_signal is not None else contract_type
        )
        self.order.inverted = bool(inverted)
        await self.send(payload)
        return mode

    async def refresh_proposals(self):
        self.proposals.clear()
        await self.send({"forget_all": "proposal"})
        for symbol in SYMBOLS:
            for ctype, req_id in REQ_PROPOSAL.items():
                await self.send(
                    {
                        "proposal": 1,
                        "amount": self.stake,
                        "basis": "stake",
                        "contract_type": ctype,
                        "currency": CURRENCY,
                        "duration": 1,
                        "duration_unit": "t",
                        "underlying_symbol": symbol,
                        "subscribe": 1,
                        "req_id": req_id,
                    }
                )

    def on_proposal(self, data):
        prop = data.get("proposal") or {}
        echo = data.get("echo_req") or {}
        try:
            stake = float(echo["amount"])
            key = (echo["underlying_symbol"], echo["contract_type"])
        except (KeyError, TypeError, ValueError):
            return
        if stake == self.stake and prop.get("id"):
            self.proposals[key] = (prop["id"], stake)

    async def subscribe_contract(self, contract_id):
        await self.send(
            {
                "proposal_open_contract": 1,
                "contract_id": int(contract_id),
                "subscribe": 1,
                "req_id": REQ_POC,
            }
        )

    async def on_buy(self, data):
        info = data.get("buy") or {}
        contract_id = info.get("contract_id")
        order = self.order

        if contract_id is None or order is None:
            print("[!] Buy response did not contain a contract ID.")
            self.release()
            return

        order.contract_id = int(contract_id)

        self.trade_meta[order.contract_id] = {
            "original": order.original_signal,
            "executed": order.contract_type,
            "inverted": order.inverted,
        }

        rtt = (time.monotonic() - order.t_sent) * 1000
        balance = info.get("balance_after")
        balance_text = f"{float(balance):.2f} USD" if balance is not None else "n/a"
        bal = _to_float(balance)
        if bal is not None:
            self.balance = bal

        st = self.symbols.get(order.symbol)
        if st is not None:
            order.confirm_idx = st.tick_idx

        await self.subscribe_contract(contract_id)
        print(
            f"\n[+] ORDER CONFIRMED | Contract ID: {contract_id} | "
            f"Balance: {balance_text} | Buy RTT: {rtt:.0f} ms"
        )

    # ------------------------------------------------------------ resolution
    def record_lag(self, order, entry_time):
        st = self.symbols.get(order.symbol)
        if st is None or entry_time is None:
            return None

        for epoch, idx in st.recent:
            if epoch == entry_time:
                lag = idx - order.signal_idx
                self.lag_samples.append(lag)
                if AUTO_LOOKAHEAD and len(self.lag_samples) >= 3:
                    self.lookahead = max(
                        0, min(MAX_LOOKAHEAD, median_low(self.lag_samples))
                    )
                return lag
        return None

    async def check_unresolved_timeout(self, st, symbol):
        order = self.order
        if (
            not (STATUS_QUERY_ENABLED or ASSUME_LOSS_ON_TIMEOUT)
            or order is None
            or order.contract_id is None
            or order.confirm_idx is None
            or order.symbol != symbol
        ):
            return

        if order.contract_id in self.resolved:
            print(
                f"[FIX] contract {order.contract_id} already resolved; "
                f"releasing the circuit without an assumed loss"
            )
            self.release()
            return

        waited = st.tick_idx - order.confirm_idx
        if waited < UNRESOLVED_TIMEOUT_TICKS:
            return

        if STATUS_QUERY_ENABLED:
            if order.query_outstanding:
                order.query_outstanding = False
                order.query_failures += 1
                print(
                    f"[QUERY] attempt {order.query_attempts}/{QUERY_MAX_FAILURES} "
                    f"for contract {order.contract_id}: no answer"
                )

            if order.query_failures < QUERY_MAX_FAILURES:
                order.query_attempts += 1
                order.query_outstanding = True
                print(
                    f"\n[QUERY] Contract {order.contract_id} unresolved {waited} ticks "
                    f"after confirmation | status query "
                    f"{order.query_attempts}/{QUERY_MAX_FAILURES} | circuit stays locked"
                )
                await self.query_contract(order.contract_id)
                return

        if ASSUME_LOSS_ON_TIMEOUT:
            await self.assume_loss(order, st, waited)

    async def query_contract(self, contract_id):
        await self.send(
            {
                "proposal_open_contract": 1,
                "contract_id": int(contract_id),
                "req_id": REQ_POC_QUERY,
            }
        )

    def on_query_unsettled(self, data, poc):
        if data.get("req_id") != REQ_POC_QUERY:
            return
        order = self.order
        if (
            order is None
            or not order.query_outstanding
            or poc.get("contract_id") != order.contract_id
        ):
            return
        order.query_outstanding = False
        order.query_failures += 1
        print(
            f"[QUERY] attempt {order.query_attempts}/{QUERY_MAX_FAILURES}: "
            f"contract {order.contract_id} not settled yet "
            f"(status: {poc.get('status')}, expired: {poc.get('is_expired')})"
        )

    async def assume_loss(self, order, st, waited):
        contract_id = order.contract_id

        if contract_id in self.resolved:
            self.release()
            return

        self.resolved.add(contract_id)
        self.assumed_losses.add(contract_id)

        old_stake = self.stake
        profit = -old_stake
        info = self.apply_result("lost", profit)
        self.unresolved += 1
        self.update_min_bankroll()

        meta = self.trade_meta.pop(contract_id, None)
        self.record_inversion_result(meta, "lost")

        try:
            print(
                f"\n[!] ASSUMED LOSS | Contract {contract_id} still unresolved "
                f"{waited} ticks after confirmation | "
                f"{order.query_failures} failed status queries | not written to JSON"
            )
            if info:
                print(info)

            decided = self.wins + self.losses
            win_rate = self.wins / decided * 100 if decided else 0
            target_status = (
                "⏰"
                if self.net_pl < TARGET_PL and self.target_hits == 0
                else f"✅ [{self.target_hits}] [BSKT {self.basket:.2f} USD]"
            )
            emoji = "❗" * self.loss_streak + f" [CLS {self.loss_streak}]"

            print(f"==========================================={emoji}")
            print(
                f"   TRADE RESOLVED (ASSUMED LOSS) | ID: {contract_id}    "
                f"[URSVD {self.unresolved}]"
            )
            print(
                f"   Result: LOST (ASSUMED)  MXLS{self.longest_loss} MXWS{self.longest_win}"
            )
            print(f"   Current P&L: {profit:+.2f} USD MXPL {self.max_pl:.2f}")
            print(
                f"   Win rate: {win_rate:.0f}% {self.wins}W {self.losses}L     [MINPL {self.min_pl:.2f}]"
            )
            if self.streak_line():
                print(f"   {self.streak_line()}")
            print("==========================================")
            print(f"   Min bankroll: {self.min_bankroll:.2f} USD ")
            print(f"   Net P&L: {self.net_pl:+.2f} USD     [TGTPL {target_status}]")
            print("==========================================")
            self.inversion_report(meta, "lost", contract_id)
            print()

            self.stop_if_target_reached()
            self.stop_if_session_loss_reached()
        finally:
            self.release()

        if USE_PROPOSALS and self.stake != old_stake:
            await self.refresh_proposals()

    async def on_late_poc(self, data, poc, contract_id):
        sub_id = (data.get("subscription") or {}).get("id")
        if sub_id:
            await self.send({"forget": sub_id})
        if poc.get("is_sold"):
            self.assumed_losses.discard(contract_id)
            print(
                f"[LATE RESULT] Contract {contract_id} finally resolved: "
                f"{str(poc.get('status')).upper()} {_to_float(poc.get('profit'))} USD "
                f"(ignored: already counted as an assumed loss)"
            )

    def update_min_bankroll(self):
        need = max(0.0, -self.net_pl) + self.stake
        if need > self.min_bankroll:
            self.min_bankroll = need

    def stop_if_target_reached(self):
        if self.net_pl < TARGET_PL:
            return False

        reached = self.net_pl
        self.basket += reached
        self.target_hits += 1
        self.net_pl = 0.0
        print(
            f"\nProfit target reached: +{reached:.2f} USD (target: {TARGET_PL:.2f} USD)."
        )
        print(f"Session basket: {self.basket:.2f} USD.")
        print("Stopping bot. No further trades will be opened.")
        raise SystemExit(0)

    def stop_if_session_loss_reached(self):
        if BOLD_MAX_SESSION_LOSS is None or self.net_pl > -BOLD_MAX_SESSION_LOSS:
            return False
        print(
            f"\nSession loss limit reached: {self.net_pl:+.2f} USD "
            f"(limit: -{BOLD_MAX_SESSION_LOSS:.2f} USD)."
        )
        print("Stopping bot. No further trades will be opened.")
        raise SystemExit(0)

    def bold_stake(self):
        need = max(0.0, TARGET_PL - self.net_pl)
        stake = math.ceil(round(need / PAYOUT_RATE * 100, 6)) / 100
        stake = max(float(BASE_STAKE), stake)
        stake = min(stake, MAX_STAKE)
        if self.balance is not None:
            stake = min(stake, max(0.0, self.balance))
        stake = round(stake, 2)
        if stake <= 0:
            stake = float(BASE_STAKE)
        return stake

    def apply_result(self, status, profit):
        info = self._apply_result_martingale(status, profit)
        if STAKE_MODE == "bold" and status in ("won", "lost"):
            self.stake = self.bold_stake()
            self.mg_step = 0
            return (
                f"[BOLD] Net P&L {self.net_pl:+.2f} USD. Next stake: "
                f"{self.stake:.2f} USD (one win at {PAYOUT_RATE * 100:.0f}% "
                f"payout reaches {TARGET_PL:.2f})."
            )
        return info

    def _apply_result_martingale(self, status, profit):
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
                recover_part = deficit / rate
                stake = math.ceil(round((recover_part + BASE_STAKE) * 100, 6)) / 100
                capped = stake > MAX_STAKE
                self.stake = min(stake, MAX_STAKE)
                return (
                    f"[RECOVERY] Net P&L {self.net_pl:+.2f} USD still negative after win. "
                    f"Next stake: {self.stake:.2f} USD = {recover_part:.2f} "
                    f"(recover {deficit:.2f} @ {rate * 100:.0f}% payout) + "
                    f"{BASE_STAKE:.2f} (base)"
                    + (" [capped at MAX_STAKE]" if capped else "")
                    + "."
                )
            return f"Stake reset to {self.stake:.2f} USD."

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
                return f"Next stake: {self.stake:.2f} USD (step {self.mg_step})."

            reason = (
                "Maximum recovery steps reached"
                if self.mg_step >= MAX_MARTINGALE_STEPS
                else "Stake cap would be exceeded"
            )
            self.stake, self.mg_step = BASE_STAKE, 0
            return f"[MARTINGALE] {reason}. Resetting to {BASE_STAKE:.2f} USD."

        self.unresolved += 1
        return ""

    async def on_poc(self, data):
        poc = data.get("proposal_open_contract") or {}

        late_id = poc.get("contract_id")
        if late_id is not None and late_id in self.assumed_losses:
            await self.on_late_poc(data, poc, late_id)
            return

        if not poc.get("is_sold"):
            self.on_query_unsettled(data, poc)
            return

        contract_id = poc.get("contract_id")
        if contract_id is None or contract_id in self.resolved:
            return
        self.resolved.add(contract_id)

        old_stake = self.stake
        try:
            sub_id = (data.get("subscription") or {}).get("id")
            if sub_id:
                await self.send({"forget": sub_id})
            elif data.get("req_id") == REQ_POC_QUERY:
                await self.send({"forget_all": "proposal_open_contract"})
                print(f"[QUERY] Contract {contract_id} resolved via status query")

            status = poc.get("status")
            profit = float(poc.get("profit", 0.0))

            order = self.order
            lag = None
            if order is not None and order.contract_id == contract_id:
                lag = self.record_lag(order, poc.get("entry_tick_time"))

            old_stake = self.stake
            info = self.apply_result(status, profit)
            self.update_min_bankroll()

            meta = self.trade_meta.pop(contract_id, None)
            self.record_inversion_result(meta, status)

            if info:
                print(info)

            if status in ("lost", "won"):
                trade_order = (
                    order
                    if order is not None and order.contract_id == contract_id
                    else None
                )
                self.log_trade(trade_order, poc, contract_id, status)

            decided = self.wins + self.losses
            win_rate = self.wins / decided * 100 if decided else 0
            min_bankroll = self.min_bankroll

            target_status = (
                "⏰"
                if self.net_pl < TARGET_PL and self.target_hits == 0
                else f"✅ [{self.target_hits}] [BSKT {self.basket:.2f} USD]"
            )
            emoji = (
                "❗" * self.loss_streak if status == "lost" else "🏆" * self.win_streak
            )
            emoji += (
                f" [C{'L' if self.loss_streak else 'W'}S "
                f"{self.loss_streak or self.win_streak}]"
            )
            lag_text = "n/a" if lag is None else f"+{lag} tick(s)"

            print(
                f"\nEntry {poc.get('entry_spot')} -> Exit {poc.get('exit_spot')} | "
                f"Buy {poc.get('buy_price')} | Entry lag: {lag_text} | "
                f"Look-ahead now: {self.lookahead}"
            )
            print(f"==========================================={emoji}")
            print(f"   TRADE RESOLVED | ID: {contract_id}    [URSVD {self.unresolved}]")
            print(
                f"   Result: {str(status).upper()}  MXLS{self.longest_loss} MXWS{self.longest_win}"
            )
            print(f"   Current P&L: {profit:+.2f} USD MXPL {self.max_pl:.2f}")
            print(
                f"   Win rate: {win_rate:.0f}% {self.wins}W {self.losses}L     [MINPL {self.min_pl:.2f}]"
            )
            if self.streak_line():
                print(f"   {self.streak_line()}")
            print("==========================================")
            print(f"   Min bankroll: {min_bankroll:.2f} USD ")
            print(f"   Net P&L: {self.net_pl:+.2f} USD     [TGTPL {target_status}]")
            print("==========================================")
            self.inversion_report(meta, status, contract_id)
            print()

            self.stop_if_target_reached()
            self.stop_if_session_loss_reached()
        finally:
            self.release()

        if USE_PROPOSALS and self.stake != old_stake:
            await self.refresh_proposals()

    def on_error(self, data):
        err = data["error"]
        print(f"\n[!] API error response: {err.get('message', err)}")
        if (
            err.get("message", err)
            == "Your account balance is insufficient to buy this contract."
        ):
            print("Account blown 💀. Exiting gracefully...")
            sys.exit(0)
        if data.get("req_id") == REQ_POC_QUERY:
            order = self.order
            if order is not None and order.query_outstanding:
                order.query_outstanding = False
                order.query_failures += 1
                print(
                    f"[QUERY] attempt {order.query_attempts}/{QUERY_MAX_FAILURES} "
                    f"for contract {order.contract_id}: API error"
                )
            return
        if data.get("req_id") == REQ_BUY and (
            self.order is None or self.order.contract_id is None
        ):
            self.release()

    # ------------------------------------------------------------ connection
    async def heartbeat(self):
        try:
            while True:
                await asyncio.sleep(20)
                await self.send({"ping": 1})
        except (asyncio.CancelledError, websockets.ConnectionClosed):
            pass

    async def on_connect(self):
        for st in self.symbols.values():
            st.reset_stream()
        self.proposals.clear()

        order = self.order
        if (
            order is not None
            and order.contract_id is not None
            and order.contract_id not in self.resolved
        ):
            await self.subscribe_contract(order.contract_id)
        else:
            self.release()

        await self.send({"ticks": SYMBOLS, "subscribe": 1, "req_id": REQ_TICKS})
        if USE_PROPOSALS:
            await self.refresh_proposals()

    async def read_loop(self):
        async for raw in self.ws:
            data = loads(raw)
            msg_type = data.get("msg_type")

            if msg_type == "tick":
                await self.on_tick(data["tick"])
            elif "error" in data:
                self.on_error(data)
            elif msg_type == "buy":
                if data.get("req_id") == REQ_BUY:
                    await self.on_buy(data)
            elif msg_type == "proposal_open_contract":
                await self.on_poc(data)
            elif msg_type == "proposal":
                self.on_proposal(data)

    async def run(self):
        delay = 2
        if PUBLISH_ENABLED:
            try:
                await websockets.serve(self.client_handler, PUBLISH_HOST, PUBLISH_PORT)
                print(
                    f"[PUBLISH] live feed on ws://{PUBLISH_HOST}:{PUBLISH_PORT} "
                    f"(token {'ON' if PUBLISH_TOKEN else 'OFF'}) — accepts "
                    f"mode=signal (default) and mode=registry clients"
                )
            except OSError as error:
                print(f"[PUBLISH] could not start live feed: {str(error)}")
        while True:
            try:
                print("Fetching WebSocket URL...")
                url = await asyncio.to_thread(get_ws_url, account_type=ACCOUNT_TYPE)

                async with websockets.connect(
                    url, open_timeout=15, ping_interval=30, ping_timeout=10
                ) as ws:
                    self.ws = ws
                    print("Connected to Deriv")
                    print(
                        f"DEFAULT_SIGNAL={DEFAULT_SIGNAL} | "
                        f"LOOKAHEAD={self.lookahead} (auto={AUTO_LOOKAHEAD}) | "
                        f"PROPOSALS={USE_PROPOSALS}"
                    )
                    print(
                        f"STAKE_MODE={STAKE_MODE} | PAYOUT_RATE={PAYOUT_RATE} | "
                        f"TARGET_PL={TARGET_PL} | MAX_STAKE={MAX_STAKE} | "
                        f"BOLD_MAX_SESSION_LOSS={BOLD_MAX_SESSION_LOSS}"
                    )
                    print(
                        f"UNRESOLVED_TIMEOUT_TICKS={UNRESOLVED_TIMEOUT_TICKS} | "
                        f"STATUS_QUERY={STATUS_QUERY_ENABLED} "
                        f"(max failures {QUERY_MAX_FAILURES}) | "
                        f"ASSUME_LOSS_ON_TIMEOUT={ASSUME_LOSS_ON_TIMEOUT}"
                    )
                    print(
                        f"LOSS_LOG={LOSS_LOG_ENABLED} | LOSS_LOG_FILE={LOSS_LOG_FILE} | "
                        f"WIN_LOG={WIN_LOG_ENABLED} | WIN_LOG_FILE={WIN_LOG_FILE}"
                    )
                    print(
                        f"INVERSION_THRESHOLD={INVERSION_THRESHOLD:.0f}% (baseline) "
                        f"(invert DEFAULT_SIGNAL when virtual win rate <= "
                        f"active threshold)"
                    )
                    print(
                        f"THRESHOLD_FACTORS={THRESHOLD_LOSS_FACTORS} | "
                        f"FACTOR_INCREMENT={THRESHOLD_FACTOR_INCREMENT} | "
                        f"BOUNDS=[{THRESHOLD_MIN}, {THRESHOLD_MAX}]"
                    )
                    print(
                        f"ACTIVE_THRESHOLD={_pct_text(self.inv.active_threshold)} "
                        f"LEDGER_EVENTS={len(self.inv.threshold_ledger)}"
                    )
                    print(
                        f"VIRTUAL_WIN_RATE_MODE=ALL | "
                        f"HYSTERESIS_GAP={INVERSION_HYSTERESIS_GAP}pp"
                    )
                    await self.on_connect()
                    delay = 2

                    pinger = asyncio.create_task(self.heartbeat())
                    try:
                        await self.read_loop()
                    finally:
                        pinger.cancel()

                print("Connection closed.")
            except asyncio.CancelledError:
                raise
            except Exception as error:
                print(f"Connection error occurred: {str(error)}")

            self.reconnects += 1
            print(f"Reconnecting in {delay} seconds...")
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)


if __name__ == "__main__":
    try:
        asyncio.run(Bot().run())
    except KeyboardInterrupt:
        print("Stopped")