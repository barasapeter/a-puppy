"""
Deriv CHILD bot.

The child knows NOTHING about how its UPSTREAM produces its signals. Whether
that upstream is the parent or another child, the wire format is identical:
{"type": "signal", "symbol": "...", "contract": "CALL"|"PUT"}.

* FRESH SESSION: every start is a clean slate. P&L, stake, streaks, TP and
  inversion live only inside this process; nothing is shared with other nodes
  and nothing is saved to disk.
* TAKE PROFIT: each child has its own TP; the child exits when its own net
  P&L reaches it. Parent and other children keep running.
* ADAPTIVE INVERSION: unchanged from the original child_bot.py — the child
  tracks a virtual win rate, inverts while that rate is below an adaptive
  threshold, with hysteresis and a per-trade threshold ledger.
* BROADCAST: this child runs a WebSocket server identical in shape to the
  parent's PUBLISH server. Any other child can subscribe to it and will
  receive THIS child's EXECUTED signal (post its own inversion).
* REGISTRY: on startup the child announces itself to the parent's registry
  and fetches the tree; the user picks its upstream (parent by default when
  no other node exists).

USAGE
    python child1a.py [NAME] [TP] [UPSTREAM]
    python child1a.py --help

    NAME      optional; default = $CHILD_NAME or "child-<uuid4[:6]>"
    TP        optional; default = $CHILD_TP   or 666615
    UPSTREAM  optional; default = interactive menu driven by the registry
              pass "parent" to skip the menu, or a child name to chain
"""

import asyncio
import json
import math
import os
import sys
import time
import uuid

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
if any(a in ("-h", "--help") for a in sys.argv[1:]):
    print(__doc__)
    sys.exit(0)
if len(sys.argv) > 4:
    sys.exit("Too many arguments. Usage: python child1a.py [NAME] [TP] [UPSTREAM]")

NAME = (
    sys.argv[1] if len(sys.argv) > 1
    else os.environ.get("CHILD_NAME") or f"child-{uuid.uuid4().hex[:6]}"
)

try:
    TARGET_PL = float(
        sys.argv[2] if len(sys.argv) > 2 else os.environ.get("CHILD_TP", float("inf"))
    )
except ValueError:
    sys.exit("Invalid TP (must be a number).")

UPSTREAM_ARG = (
    sys.argv[3] if len(sys.argv) > 3
    else os.environ.get("CHILD_UPSTREAM")  # None = interactive menu
)

PARENT_URL = "ws://127.0.0.1:8765"
PARENT_TOKEN = "change-me"

LISTEN_HOST = "127.0.0.1"
CHILD_PORT = int(os.environ.get("CHILD_PORT", "0"))  # 0 = OS-assigned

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
INVERSION_HYSTERESIS_GAP = 3
THRESHOLD_LOSS_FACTORS = (3.0, 3.5, 4.5)
THRESHOLD_FACTOR_INCREMENT = 2.0
THRESHOLD_MIN = 20.0
THRESHOLD_MAX = 90.0
THRESHOLD_PRECISION = 6

REQ_BUY, REQ_POC, REQ_POC_QUERY = 6005, 6007, 6008

if STAKE_MODE not in ("martingale", "fixed"):
    raise ValueError('STAKE_MODE must be "martingale" or "fixed"')
if TARGET_PL <= 0:
    raise ValueError("take profit (TP) must be positive")
if not (0.0 <= THRESHOLD_MIN <= INVERSION_THRESHOLD <= THRESHOLD_MAX <= 100.0):
    raise ValueError("base threshold must lie inside the bounds")
if INVERSION_HYSTERESIS_GAP < 0 or THRESHOLD_FACTOR_INCREMENT < 0:
    raise ValueError("hysteresis gap and factor increment must be non-negative")
if not THRESHOLD_LOSS_FACTORS or any(x <= 0 for x in THRESHOLD_LOSS_FACTORS):
    raise ValueError("THRESHOLD_LOSS_FACTORS must contain positive numbers")
INVERSE_SIGNAL = {"PUT": "CALL", "CALL": "PUT"}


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


# --------------------------------------------------------------------------- #
# Adaptive inversion — unchanged from the original child_bot.py
# --------------------------------------------------------------------------- #
class AdaptiveInversion:
    def __init__(self):
        self.virtual_wins = self.virtual_losses = 0
        self.inv_wins = self.inv_losses = 0
        self.noninv_wins = self.noninv_losses = 0
        self.baseline_threshold = _round_pct(INVERSION_THRESHOLD)
        self.active_threshold = self.baseline_threshold
        self.inversion_mode = False
        self.ledger = []
        self.event_id = 0
        self.last_change = None

    def virtual_rate(self):
        total = self.virtual_wins + self.virtual_losses
        return None if total == 0 else self.virtual_wins * 100.0 / total

    def decide(self):
        rate = self.virtual_rate()
        if rate is None:
            self.inversion_mode = False
        elif rate <= self.active_threshold - INVERSION_HYSTERESIS_GAP:
            self.inversion_mode = True
        elif rate >= self.active_threshold + INVERSION_HYSTERESIS_GAP:
            self.inversion_mode = False
        return self.inversion_mode

    def explain(self):
        rate = self.virtual_rate()
        on_b = self.active_threshold - INVERSION_HYSTERESIS_GAP
        off_b = self.active_threshold + INVERSION_HYSTERESIS_GAP
        if rate is None:
            return "no resolved outcomes yet"
        if rate <= on_b:
            return f"virtual {rate:.1f}% <= ON boundary {on_b:.1f}%"
        if rate >= off_b:
            return f"virtual {rate:.1f}% >= OFF boundary {off_b:.1f}%"
        return (
            f"hysteresis band {on_b:.1f}%-{off_b:.1f}%; "
            f"keeping {'INVERT' if self.inversion_mode else 'KEEP'}"
        )

    def _reversed_ids(self):
        return {
            e["reverses_event_id"] for e in self.ledger if e["kind"] == "reversal"
        }

    def unreversed_losses(self, inverted):
        reversed_ids = self._reversed_ids()
        return sum(
            1
            for e in self.ledger
            if e["kind"] == "loss"
            and e["inverted"] is bool(inverted)
            and e["event_id"] not in reversed_ids
        )

    @staticmethod
    def _factor(position):
        if position <= len(THRESHOLD_LOSS_FACTORS):
            return float(THRESHOLD_LOSS_FACTORS[position - 1])
        return float(
            THRESHOLD_LOSS_FACTORS[-1]
            + THRESHOLD_FACTOR_INCREMENT * (position - len(THRESHOLD_LOSS_FACTORS))
        )

    def _apply(self, delta):
        before = self.active_threshold
        self.active_threshold = _round_pct(
            min(THRESHOLD_MAX, max(THRESHOLD_MIN, before + delta))
        )
        return _round_pct(self.active_threshold - before)

    def _update_threshold(self, inverted, won):
        inverted = bool(inverted)
        self.event_id += 1
        reversed_ids = self._reversed_ids()

        if won:
            match = None
            for e in reversed(self.ledger):
                if (
                    e["kind"] == "loss"
                    and e["inverted"] is inverted
                    and e["event_id"] not in reversed_ids
                ):
                    match = e
                    break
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

        position = self.unreversed_losses(inverted) + 1
        factor = self._factor(position)
        intended = -factor if inverted else factor
        applied = self._apply(intended)
        self.ledger.append(
            {
                "event_id": self.event_id,
                "kind": "loss",
                "inverted": inverted,
                "delta": intended,
                "applied": applied,
                "factor": factor,
                "position": position,
            }
        )
        self.last_change = {
            "kind": "loss",
            "change": applied,
            "intended": intended,
            "entry_inverted": inverted,
            "position": position,
            "factor": factor,
        }

    def change_text(self):
        info = self.last_change
        if info is None:
            return "none yet"
        change, intended = info["change"], info["intended"]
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
# Reporter — unchanged except for wording "Upstream" instead of "Parent"
# --------------------------------------------------------------------------- #
class Reporter:
    def __init__(self, child):
        self.c = child

    def resolved(self, poc, contract_id, status, profit, order):
        c = self.c
        order = order or {}
        decided = c.wins + c.losses
        win_rate = c.wins / decided * 100 if decided else 0
        target_status = f"✅ [1] [BSKT {c.net_pl:.2f} USD]" if c.tp_reached else "⏰"
        emoji = "❗" * c.loss_streak if status == "lost" else "🏆" * c.win_streak
        emoji += f" [C{'L' if c.loss_streak else 'W'}S {c.loss_streak or c.win_streak}]"

        print(
            f"\nEntry {poc.get('entry_spot')} -> Exit {poc.get('exit_spot')} | "
            f"Buy {poc.get('buy_price', order.get('stake'))} | "
            f"Signal {order.get('signal', 'n/a')}"
            + (f" (upstream {order.get('parent')}, INVERTED)" if order.get("inverted") else "")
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
        print()

    def inversion(self, order, status):
        c = self.c
        inv = c.inversion
        if not INVERSION_ENABLED or not order or status not in ("won", "lost"):
            return
        mode = "INVERT" if inv.decide() else "KEEP"
        print("   ---------------- ADAPTIVE INVERSION ----------------")
        print(
            f"   Upstream signal: {order['parent']} | Executed: {order['signal']} | "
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
            f"(base {_pct_text(inv.baseline_threshold)}) | Gap: {INVERSION_HYSTERESIS_GAP}pp"
        )
        print(f"   Last adjustment: {inv.change_text()}")
        print(f"   Next signal: {mode} ({inv.explain()})")
        print("   ----------------------------------------------------")


# --------------------------------------------------------------------------- #
# Child
# --------------------------------------------------------------------------- #
class Child:
    def __init__(self):
        self.ws = None
        self.stop = None
        self.upstream_connected = False
        self.state_text = None

        # registry
        self._registry_ws = None
        self._registry_update = asyncio.Event()
        self._registry_snapshot = None
        self._registry_reconnect_delay = 2

        # downstream subscribers (this child acts as a publisher, like the parent)
        self._server = None
        self.my_port = None
        self.clients = {}       # ws -> Queue
        self.downstream_names = {}  # ws -> name (for logging)

        # upstream selection
        self.upstream_name = UPSTREAM_ARG  # may be None -> interactive
        self.upstream_url = PARENT_URL
        self.upstream_source = "parent"

        # order tracking
        self.busy = False
        self.contract_id = None
        self.busy_since = 0.0
        self.query_tries = 0
        self.resolved = set()
        self.pending_order = None
        self.orders = {}

        # money management + stats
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

    # ----------------------------------------------------------------- utils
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

    def show_idle(self):
        self.set_state(
            "[Upstream Active] Waiting for signal..."
            if self.upstream_connected
            else "[Upstream Offline] Reconnecting..."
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
            prev = self.win_streak
            self.win_streak += 1
            self.count_streak(self.win_streak_counts, prev, self.win_streak)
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
            prev = self.loss_streak
            self.loss_streak += 1
            self.count_streak(self.loss_streak_counts, prev, self.loss_streak)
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

    # ---------------------------------------------------------------- server
    async def _start_server(self):
        """Same shape as the parent's PUBLISH server."""
        self._server = await websockets.serve(
            self._client_handler, LISTEN_HOST, CHILD_PORT,
            ping_interval=30, ping_timeout=10,
        )
        self.my_port = self._server.sockets[0].getsockname()[1]
        print(f"[PUBLISH] child '{NAME}' broadcasting on ws://{LISTEN_HOST}:{self.my_port}")

    async def _pump(self, ws, q):
        try:
            while True:
                await ws.send(await q.get())
        except websockets.ConnectionClosed:
            pass

    async def _client_handler(self, ws, *_):
        """Exactly the parent's client_handler, for downstream children."""
        name = "child"
        ok = not PARENT_TOKEN
        try:
            msg = loads(await asyncio.wait_for(ws.recv(), 5))
            if isinstance(msg, dict):
                name = str(msg.get("name") or name)[:32]
                ok = not PARENT_TOKEN or msg.get("token") == PARENT_TOKEN
        except Exception:
            pass
        if not ok:
            await ws.close(1008, "unauthorized")
            return

        q = asyncio.Queue(maxsize=200)
        self.clients[ws] = q
        self.downstream_names[ws] = name
        print(f"[PUBLISH] downstream '{name}' connected ({len(self.clients)} total)")
        pump = None
        try:
            await ws.send(dumps({
                "type": "hello", "ts": time.time(), "source": f"child:{NAME}"
            }))
            pump = asyncio.create_task(self._pump(ws, q))
            async for _ in ws:
                pass
        except websockets.ConnectionClosed:
            pass
        finally:
            if pump is not None:
                pump.cancel()
            self.clients.pop(ws, None)
            self.downstream_names.pop(ws, None)
            print(f"[PUBLISH] downstream '{name}' disconnected ({len(self.clients)} left)")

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

    # -------------------------------------------------------------- registry
    async def _registry_loop(self):
        while True:
            try:
                async with websockets.connect(
                    PARENT_URL, open_timeout=10,
                    ping_interval=20, ping_timeout=20,
                ) as ws:
                    self._registry_ws = ws
                    await ws.send(dumps({
                        "token": PARENT_TOKEN,
                        "mode": "registry",
                        "name": NAME,
                        "port": self.my_port,
                        "upstream": self.upstream_name or "parent",
                    }))
                    self._registry_reconnect_delay = 2
                    async for raw in ws:
                        m = loads(raw)
                        if m.get("type") == "registry_update":
                            self._registry_snapshot = m
                            self._registry_update.set()
                        elif m.get("type") == "error":
                            print(f"[REGISTRY] error: {m.get('message')}")
            except asyncio.CancelledError:
                raise
            except Exception as error:
                print(f"[REGISTRY] {type(error).__name__}: {error}")
            finally:
                self._registry_ws = None
            await asyncio.sleep(self._registry_reconnect_delay)
            self._registry_reconnect_delay = min(self._registry_reconnect_delay * 2, 15)

    async def _fetch_registry(self):
        for _ in range(20):
            if self._registry_ws is not None:
                break
            await asyncio.sleep(0.5)
        ws = self._registry_ws
        if ws is None:
            return None
        self._registry_update.clear()
        try:
            await ws.send(dumps({"action": "list"}))
        except Exception:
            return self._registry_snapshot
        try:
            await asyncio.wait_for(self._registry_update.wait(), timeout=5)
        except asyncio.TimeoutError:
            pass
        return self._registry_snapshot

    async def _set_upstream(self, upstream):
        self.upstream_name = upstream
        ws = self._registry_ws
        if ws is not None:
            try:
                await ws.send(dumps({"action": "set_upstream", "upstream": upstream}))
            except Exception:
                pass

    def _resolve_upstream_url(self, snapshot, upstream):
        if upstream in (None, "", "parent"):
            self.upstream_source = "parent"
            return PARENT_URL
        for c in (snapshot or {}).get("children") or []:
            if c.get("name") == upstream:
                self.upstream_source = f"child:{upstream}"
                return f"ws://{LISTEN_HOST}:{c['port']}"
        print(f"[Child {NAME}] upstream '{upstream}' not in registry; falling back to parent")
        self.upstream_source = "parent"
        return PARENT_URL

    # ---------------------------------------------------- upstream picker
    @staticmethod
    def _ancestry(name, by_name, memo):
        if name in memo:
            return memo[name]
        chain, seen = [], set()
        cur = name
        while cur and cur not in seen:
            seen.add(cur)
            chain.append(cur)
            info = by_name.get(cur)
            if not info:
                break
            cur = info.get("upstream") or "parent"
        if chain[-1] != "parent":
            chain.append("parent")
        memo[name] = " -> ".join(reversed(chain))
        return memo[name]

    def _render_menu(self, snapshot):
        children = (snapshot or {}).get("children") or []
        by_name = {c["name"]: c for c in children}
        memo = {}

        roots = [c for c in children if (c.get("upstream") or "parent") not in by_name]
        ordered, seen = [], set()

        def walk(node):
            if node["name"] in seen:
                return
            seen.add(node["name"])
            ordered.append(node)
            for c in children:
                if (c.get("upstream") or "parent") == node["name"]:
                    walk(c)

        for r in roots:
            walk(r)
        for c in children:
            if c["name"] not in seen:
                ordered.append(c)

        menu = [("parent", "Parent", "running", "parent")]
        for c in ordered:
            up = c.get("upstream") or "parent"
            up_label = "parent" if up == "parent" else up
            menu.append((
                c["name"],
                c["name"],
                "running",
                f"[subscribed to {up_label}][tree: "
                f"{self._ancestry(c['name'], by_name, memo)}]",
            ))
        return menu

    async def _prompt_upstream(self):
        snapshot = await self._fetch_registry()
        if snapshot is None:
            print(
                f"[Child {NAME}] parent registry at {PARENT_URL} is unreachable; "
                f"defaulting to parent."
            )
            return "parent"

        children = snapshot.get("children") or []
        # Exclude ourselves if we already registered
        children = [c for c in children if c.get("name") != NAME]
        if not children:
            print(
                f"[Child {NAME}] parent is the only node running; "
                f"auto-subscribing to parent."
            )
            return "parent"

        menu = self._render_menu({"children": children})
        print()
        print("Choose upstream to subscribe")
        for i, (key, label, status, detail) in enumerate(menu, start=1):
            if key == "parent":
                print(f"{i}. Parent: {status}")
            else:
                print(f"{i}. {label}: {status} {detail}")
        print(f"{len(menu) + 1}. (exit)")

        loop = asyncio.get_event_loop()
        while True:
            raw = await loop.run_in_executor(
                None,
                lambda: input(f"Select 1-{len(menu)} (Enter = 1, parent): ").strip(),
            )
            if raw == "":
                return "parent"
            if raw.lower() in ("q", "x", "exit", str(len(menu) + 1)):
                print("Cancelled.")
                raise SystemExit(0)
            if not raw.isdigit():
                print("Please enter a number.")
                continue
            idx = int(raw)
            if 1 <= idx <= len(menu):
                return menu[idx - 1][0]
            print("Out of range.")

    # ---------------------------------------------------------- signal path
    async def on_upstream_message(self, msg):
        if msg.get("type") == "signal":
            await self.on_signal(msg)

    async def on_signal(self, ev):
        signal = ev.get("contract")
        symbol = ev.get("symbol")
        source = ev.get("source", self.upstream_source)
        if self.stop.is_set() or signal not in ("CALL", "PUT") or not symbol:
            return
        if MAX_EVENT_AGE_S is not None and time.time() - ev.get("ts", 0) > MAX_EVENT_AGE_S:
            print(f"[Upstream] signal {signal} ignored (stale)")
            return
        if self.ws is None:
            print(f"[Child] signal {signal} ignored (Deriv not connected)")
            return
        if self.busy:
            print(f"[Upstream] signal {signal} ignored (trade still open)")
            return

        parent_signal = signal
        inverted = INVERSION_ENABLED and self.inversion.decide()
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
        }
        await self.send({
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
        })

        # Broadcast the EXECUTED signal to our own subscribers — same shape as
        # the parent's publish; downstream children cannot tell the difference.
        self.publish({
            "type": "signal",
            "symbol": symbol,
            "contract": signal,
            "source": f"child:{NAME}",
        })

        self.set_state(
            f"[Upstream {source}] {parent_signal} received"
            + (f" -> INVERTED to {signal}" if inverted else "")
            + f" | stake {stake:.2f} | trade open"
        )

    # --------------------------------------------------------- deriv events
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
        await self.send({
            "proposal_open_contract": 1,
            "contract_id": self.contract_id,
            "subscribe": 1,
            "req_id": REQ_POC,
        })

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

            self.tp_reached = self.net_pl >= TARGET_PL
            self.reporter.resolved(poc, cid, status, profit, order)

            if self.tp_reached:
                print(
                    f"[Child {NAME}] TP reached: {self.net_pl:+.2f} USD. Stopping."
                )
                self.stop.set()
            elif MAX_SESSION_LOSS is not None and self.net_pl <= -MAX_SESSION_LOSS:
                print(f"[Child {NAME}] Loss limit: {self.net_pl:+.2f} USD. Stopping.")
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

    # ----------------------------------------------------------------- loops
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
                    await self.send({
                        "proposal_open_contract": 1,
                        "contract_id": self.contract_id,
                        "req_id": REQ_POC_QUERY,
                    })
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
                    print(f"[Child {NAME}] connected to Deriv ({CHILD_ACCOUNT_TYPE})")
                    delay = 2
                    if self.busy and self.contract_id is not None:
                        await self.send({
                            "proposal_open_contract": 1,
                            "contract_id": self.contract_id,
                            "subscribe": 1,
                            "req_id": REQ_POC,
                        })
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

    async def upstream_loop(self):
        delay = 2
        while True:
            try:
                async with websockets.connect(
                    self.upstream_url, open_timeout=10,
                    ping_interval=20, ping_timeout=20,
                ) as ws:
                    await ws.send(dumps({"token": PARENT_TOKEN, "name": NAME}))
                    self.upstream_connected = True
                    delay = 2
                    if not self.busy:
                        self.show_idle()
                    async for raw in ws:
                        await self.on_upstream_message(loads(raw))
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            finally:
                was_connected = self.upstream_connected
                self.upstream_connected = False
            if was_connected:
                self.set_state(f"[Upstream Offline] Reconnecting in {delay}s...")
            await asyncio.sleep(delay)
            delay = min(delay * 2, 15)

    # ------------------------------------------------------------------- run
    async def run(self):
        self.stop = asyncio.Event()
        print(
            f"CHILD {NAME} | fresh session | STAKE_MODE={STAKE_MODE} | "
            f"TP=+{TARGET_PL:.2f} USD | ACCOUNT={CHILD_ACCOUNT_TYPE}"
        )
        print(
            "INVERSION=OFF"
            if not INVERSION_ENABLED
            else f"INVERSION=ON | THRESHOLD={INVERSION_THRESHOLD:g}% | "
            f"GAP={INVERSION_HYSTERESIS_GAP}pp | "
            f"BOUNDS=[{THRESHOLD_MIN:g}, {THRESHOLD_MAX:g}]"
        )

        # 1. bring up our own publisher (same shape as the parent's PUBLISH)
        await self._start_server()

        # 2. register with the parent's registry so siblings can see us
        asyncio.create_task(self._registry_loop())

        # 3. pick the upstream (skip when passed on the command line / env)
        if not self.upstream_name:
            self.upstream_name = await self._prompt_upstream()

        await self._set_upstream(self.upstream_name)
        snapshot = await self._fetch_registry()
        self.upstream_url = self._resolve_upstream_url(snapshot, self.upstream_name)
        print(f"[Child {NAME}] upstream -> {self.upstream_name} ({self.upstream_url})")

        tasks = [
            asyncio.create_task(self.deriv_loop()),
            asyncio.create_task(self.upstream_loop()),
            asyncio.create_task(self.watchdog()),
        ]
        try:
            await self.stop.wait()
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if self._server is not None:
                self._server.close()
                await self._server.wait_closed()


if __name__ == "__main__":
    try:
        asyncio.run(Child().run())
    except KeyboardInterrupt:
        print("Stopped")