"""
Deriv tick-streak bot with session-wide adaptive signal inversion.

PATCHED VERSION. Signal generation, long-loss guard, order execution,
reporting and logging are unchanged. Changes (search "[FIX]", "[STAKE]" and
"[DIRECTION]"):

[DIRECTION] Direction-aware adaptive inversion. UP-streak signals and
      DOWN-streak signals now each own a COMPLETE, independent inversion
      bucket: virtual win/loss counts, virtual history, real/inverted/
      non-inverted counters, active threshold, append-only threshold ledger,
      hysteresis mode and loss-streak counter. The inversion decision is made
      AFTER the streak direction is known, using ONLY that direction's bucket,
      so a bad run in one direction can never invert signals of the other.
      The inversion maths (threshold, hysteresis, ledger, factors) is exactly
      the same as before, just applied per direction. Every order line now
      logs the inversion decision (direction, virtual rate, threshold, mode).
[FIX] UTF-8 stdout. The original crashed with "'charmap' codec can't encode"
      on Windows when printing emoji. The crash happened AFTER the result was
      counted but BEFORE release(), so the bot stayed locked on an already
      resolved contract an d the timeout watchdog then booked phantom
      ASSUMED LOSSES for it (doubling the stake and corrupting the threshold
      ledger). Output is now forced to UTF-8 with errors="replace".
[FIX] assume_loss / timeout watchdog never act on a contract that is already
      in self.resolved.
[FIX] on_poc / assume_loss release the circuit in a finally block, so any
      error after the result is counted can no longer leave the bot locked.
[FIX] on_connect does not re-subscribe a contract that is already resolved.
[INVERSION] Dynamic inversion (inversion code only): the hysteresis gap follows the
      statistical noise of the virtual win rate and widens after recent mode
      flips; each loss moves the threshold by just enough to flip the mode after
      a streak target that adapts to the evidence (so factors are sized from the
      distance to the flip, not a fixed schedule); a small prior stops one or two
      early trades swinging the rate; a streak breaker backstops runaway loss runs.
[SIGNAL] Tick-based signal generation (replaces streak watching and infer_market_bias).
      On every tick, while no contract is open, the parent fires BASE_SIGNAL ("CALL",
      "PUT" or "RANDOM") and the unchanged adaptive inversion decides whether to
      execute it as is or inverted. One contract at a time: new orders stay locked
      until the open trade is resolved. The virtual win rate is now what BASE_SIGNAL
      would have done on every fired tick. The continuation/reversal windows keep
      running on every tick, only as evidence for the long-loss guard and the
      segment report. A tick's direction (UP/DOWN) picks the inversion bucket.
[LADDER] The parent hosts the live registry of the chain parent -> child1 -> child2 ...
      Children register there (name, feed address, source) and see each node's
      complete chain when they start; the parent itself is node "parent", step 0.
[BEST] Live metrics for best-performer children: the parent keeps its last resolved
      trades and broadcasts them (with win/loss counts and P&L) in every signal, in
      a "metrics" event whenever a trade resolves and in the hello a new subscriber
      gets, so a child can rank every running node by its last-10 win rate.
      Signals also carry "via" (the nodes they passed through) as a loop guard.
      The registry accepts source "*" (a child that follows all nodes).
[FIX] Threshold windup. The active threshold was base + sum(all ledger deltas),
      clamped only at the end, so the hidden sum could run far past 20/90 and
      the threshold then ignored every opposite adjustment (stuck at a bound
      while losing). The bound is now applied to the running value at each
      step and every ledger event records the change actually applied; a win
      reverses exactly what its matching loss really did.
[STAKE] Optional STAKE_MODE = "bold": each stake is sized so that ONE win
      lands the session at TARGET_PL (capped by MAX_STAKE and the balance).
      Default is "martingale" (the original behaviour).
[STREAKS] Live histograms of loss-streak and win-streak lengths; the three
      longest lengths of each are shown in every trade report as
      LS 9x3 8x4 7x8 | WS 5x2 4x3 3x6  (length x times occurred)
[RUNTIME] Every tick line shows how long the program has been running.

Honest note: the tick data show no exploitable continuation/reversal edge on
1HZ100V; win rate ~49% vs ~52.6% breakeven at a 90% payout. Stake sizing only
changes the shape of the outcome distribution, not the expectation.
"""

import asyncio
import json
import math
import os
import random
import re
import time
import traceback
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from statistics import median_low
import sys

# [FIX] force UTF-8 so emoji in the report can never raise UnicodeEncodeError
for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

import requests
import websockets

from auth import get_ws_url

try:  # optional speed-up: pip install orjson
    import orjson

    loads = orjson.loads

    def dumps(obj):
        return orjson.dumps(obj).decode()  # Deriv expects text frames

except ImportError:
    loads = json.loads
    dumps = json.dumps

# --------------------------------------------------------------------------- #
# [DEMO RESET] Automatic demo-balance reset (demo accounts only)
# --------------------------------------------------------------------------- #
# When the demo balance is exhausted the bot resets it through the Deriv REST
# API instead of stopping, then carries on trading as usual. Credentials come
# from the .env file:
#       PAT_TOKEN=pat_xxx
#       APP_ID=xxxxxxxx
# Optional environment overrides:
#   DERIV_RESET_CREDENTIAL   which PAT_TOKEN/APP_ID pair to use (1 = first, default 1)
#   DERIV_RESET_ACCOUNT_ID   the exact demo account to reset (default: the first
#                            demo account of the chosen credential)
DEMO_RESET_BASE_URL = "https://api.derivws.com/trading/v1/options"
DEMO_RESET_ENV_FILE = ".env"
DEMO_RESET_ATTEMPTS = 3  # tries per reset before giving up
DEMO_RESET_MAX_IN_A_ROW = 3  # resets with no successful buy in between => stop

_reset_account_cache = {}


def _load_reset_credentials():
    """Read PAT_TOKEN / APP_ID pairs from .env (active pairs first)."""
    tokens, app_ids = [], []
    with open(DEMO_RESET_ENV_FILE, "r", encoding="utf-8") as file:
        for raw_line in file:
            line = raw_line.strip()
            active = not line.startswith("#")
            if not active:
                line = line[1:].strip()
            match = re.match(r"^(PAT_TOKEN|APP_ID)\s*=\s*(.*?)\s*$", line)
            if not match:
                continue
            key, value = match.groups()
            value = value.strip().strip('"').strip("'")
            if not value:
                continue
            (tokens if key == "PAT_TOKEN" else app_ids).append((value, active))
    if len(tokens) != len(app_ids):
        raise ValueError(
            f"Credential mismatch in .env: {len(tokens)} PAT_TOKEN(s), "
            f"{len(app_ids)} APP_ID(s)."
        )
    pairs = [
        {"pat_token": t[0], "app_id": a[0], "active": t[1] and a[1]}
        for t, a in zip(tokens, app_ids)
    ]
    pairs.sort(key=lambda p: not p["active"])  # stable: uncommented pairs first
    if not pairs:
        raise ValueError("No PAT_TOKEN / APP_ID found in .env.")
    return pairs


def _reset_api_request(session, method, endpoint):
    response = session.request(method, f"{DEMO_RESET_BASE_URL}{endpoint}", timeout=30)
    if not response.ok:
        try:
            error = response.json()
        except ValueError:
            error = response.text
        raise RuntimeError(f"Deriv API error ({response.status_code}): {error}")
    return response.json() if response.content else {}


def reset_demo_balance_blocking():
    """Reset the demo balance (blocking; run it with asyncio.to_thread).
    Returns the new balance as a float when the API reports it, else None."""
    pairs = _load_reset_credentials()
    index = int(os.environ.get("DERIV_RESET_CREDENTIAL", "1")) - 1
    if not 0 <= index < len(pairs):
        raise ValueError(
            f"DERIV_RESET_CREDENTIAL out of range (found {len(pairs)} credential pair(s))."
        )
    cred = pairs[index]

    session = requests.Session()
    session.headers.update(
        {
            "Authorization": f"Bearer {cred['pat_token']}",
            "Deriv-App-ID": str(cred["app_id"]),
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
    )
    try:
        account_id = os.environ.get("DERIV_RESET_ACCOUNT_ID") or _reset_account_cache.get(
            index
        )
        if not account_id:
            result = _reset_api_request(session, "GET", "/accounts")
            data = result.get("data", [])
            if isinstance(data, dict):
                accounts = data.get("accounts", [data])
            elif isinstance(data, list):
                accounts = data
            else:
                accounts = []
            demo = [a for a in accounts if a.get("account_type") == "demo"]
            if not demo:
                raise RuntimeError("No demo account found for this credential.")
            account_id = demo[0].get("account_id")
            if not account_id:
                raise RuntimeError("Demo account has no account_id.")
            _reset_account_cache[index] = account_id

        result = _reset_api_request(
            session, "POST", f"/accounts/{account_id}/reset-demo-balance"
        )
        print(f"[DEMO RESET] account {account_id} reset")
        data = result.get("data") if isinstance(result, dict) else None
        if isinstance(data, dict):
            try:
                return float(data.get("balance"))
            except (TypeError, ValueError):
                pass
        return None
    finally:
        session.close()


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
ACCOUNT_TYPE = "demo"
SYMBOLS = ["1HZ100V"]
CURRENCY = "USD"

# [SIGNAL] Tick-based signal generation. On every tick (while no contract is
# open) the parent fires BASE_SIGNAL; the adaptive inversion below then decides
# whether it is executed as is or inverted. The virtual win rate is what
# BASE_SIGNAL would have done.
BASE_SIGNAL = "PUT"  # "CALL", "PUT", or "RANDOM" (a fresh coin flip on every tick)

BIAS_WINDOW = 1  # ticks measured after the entry tick (long-loss guard / segment evidence)

LOOKAHEAD = 1  # ticks between the signal tick and the contract's entry tick
AUTO_LOOKAHEAD = False  # tune LOOKAHEAD from measured entry lag
MAX_LOOKAHEAD = 3

# [SEGMENT] Sliding stats segments (per direction)
SEGMENT_ENABLED = True
SEGMENT_LIMIT = 100  # when decided samples in a direction reach this -> new segment
SEGMENT_KEEP = 80  # latest decided samples carried over into the new segment
# Growth per segment = SEGMENT_LIMIT - SEGMENT_KEEP

USE_PROPOSALS = False  # pre-priced proposals: skips server-side pricing on buy
PRINT_TICKS = True
PRINT_BIAS_RESULTS = False  # BIAS RESULT / SESSION BIAS lines (one pair per tick now)

BASE_STAKE = 1
MARTINGALE_MULTIPLIER = 2
MAX_MARTINGALE_STEPS = 10
MAX_STAKE = 1500.0
TARGET_PL = 666615.0

# [STAKE] "martingale" = original behaviour (x multiplier + RECOVERY sizing).
#         "bold"       = size every stake so a single win reaches TARGET_PL.
#                        Fewer, larger bets -> less total volume through the
#                        negative edge, but a failed session can lose up to
#                        the whole balance (stake is capped by the balance).
STAKE_MODE = "martingale"
PAYOUT_RATE = 0.90  # measured from the log: a win pays +0.90 per 1.00 staked
BOLD_MAX_SESSION_LOSS = None  # e.g. 300.0: stop the bot once net P&L <= -300

# [TIMEOUT] unresolved-contract watchdog
UNRESOLVED_TIMEOUT_TICKS = 10  # ticks after buy confirmation before querying
STATUS_QUERY_ENABLED = True  # ask the server for the real contract status first
QUERY_MAX_FAILURES = 3  # failed status queries before falling back
ASSUME_LOSS_ON_TIMEOUT = True  # final fallback: count the contract as lost

# [RECOVERY] size the post-win stake so the net P&L is forced positive
RECOVERY_ENABLED = True

# [LOSSLOG]
LOSS_LOG_ENABLED = False
LOSS_LOG_FILE = "loss_events.json"  # JSON array, one object per lost trade
WIN_LOG_ENABLED = False
WIN_LOG_FILE = "win_events.json"  # JSON array, one object per won trade
TICK_LOG_SIZE = 40  # recent ticks kept in memory for the tape

NODE_NAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,24}$")  # [LADDER] valid child names

# [PUBLISH] Live feed for child bots: a local WebSocket server that broadcasts the
# final executed signal (CALL / PUT + symbol) plus this node's live PERFORMANCE
# (recent resolved trades, win/loss counts, P&L), which best-performer children
# use to rank the running nodes. The parent's streak logic, thresholds, inversion
# and stakes are never sent.
PUBLISH_ENABLED = True
PUBLISH_HOST = "127.0.0.1"  # "0.0.0.0" only if the child runs on another machine
PUBLISH_PORT = 8765
PUBLISH_TOKEN = "change-me"  # child must send the same token; "" disables the check

# [INVERT] Adaptive inversion. [DIRECTION] Each streak direction (UP / DOWN)
# has its OWN virtual win rate, threshold and ledger. The virtual win rate of
# a direction uses ALL resolved virtual outcomes of that direction.
# Hysteresis is measured in percentage points.
INVERSION_THRESHOLD = 46.0
# --- dynamic hysteresis gap (percentage points either side of the threshold) ---
# gap = (statistical noise of the virtual win rate) x (flip-flop damping):
#   * noise part: HYSTERESIS_Z standard errors of a win rate near 50% measured on
#     n samples -> wide while the rate is still noisy, narrow once evidence has
#     accumulated (clamped to GAP_MIN..GAP_MAX);
#   * damping: every recent mode flip widens it by FLIP_GAP_BOOST (up to GAP_CAP),
#     so a market that keeps flipping the mode makes the next flip harder.
HYSTERESIS_Z = 1.0
HYSTERESIS_GAP_MIN = 2.0
HYSTERESIS_GAP_MAX = 10.0
HYSTERESIS_GAP_CAP = 15.0
FLIP_GAP_BOOST = 1.0
FLIP_DECAY = 0.97  # memory of recent flips; decays on every resolved trade

# [LONG-LOSS GUARD] After a prolonged losing run, compare the intended
# execution direction with evidence in the current streak-direction bucket.
# Symmetric: it can correct either an inversion or a normal signal.
LONG_LOSS_GUARD_ENABLED = True
LONG_LOSS_GUARD_START = 4  # consecutive settled losses before guard applies
LONG_LOSS_GUARD_MIN_SAMPLES = 25  # decided outcomes; neutral samples excluded
LONG_LOSS_GUARD_SUPPORT_RATE = 0.58  # minimum share for the supported direction
LONG_LOSS_GUARD_MIN_EDGE = 0.10  # supported direction must lead by 10 percentage points

# [THRESHOLD] Dynamic factors, in percentage points. Every real loss moves the
# threshold (up if the trade was NOT inverted, down if it WAS) by just enough to
# flip the mode after about `target` outstanding losses of that type in a row.
# The size is measured from where the virtual rate and the gap currently sit, so
# it is gentle when a flip is already near and larger when it is far, always
# inside FACTOR_MIN..FACTOR_MAX. The target is STREAK_TARGET_BASE, plus 1 per
# CONVICTION_PP points the virtual rate backs the CURRENT mode (strong evidence
# -> be more stubborn), plus FLIP_STREAK_BOOST per recent flip (a flip-happy
# market -> be more stubborn), capped at TARGET_MAX. Every win reverses the
# matching earlier loss exactly.
# [DIRECTION] Applied independently inside each direction's ledger.
SMOOTH_PRIOR = 4  # pseudo-trades at 50% blended into the DECISION rate
STREAK_TARGET_BASE = 3.0
STREAK_TARGET_MAX = 8.0
CONVICTION_PP = 6.0
FLIP_STREAK_BOOST = 1.0
FACTOR_MIN = 1.0
FACTOR_MAX = 12.0
FACTOR_EPS = 0.05
# Streak breaker (backstop): after START straight real losses in a direction's
# bucket the NEXT signal of that direction is forced to the opposite mode
# (invert <-> keep), then again every EVERY further losses. The dynamic factors
# normally flip long before this. 0 disables it.
STREAK_BREAK_START = 6
STREAK_BREAK_EVERY = 3
THRESHOLD_MIN = 20.0
THRESHOLD_MAX = 90.0
THRESHOLD_PRECISION = 6

# The full-session rate is intentional (no WINDOW mode); decisions use it with a
# small prior (SMOOTH_PRIOR) so the first one or two trades cannot swing it.
VIRTUAL_WIN_RATE_MODE = "ALL"

REQ_TICKS, REQ_BUY, REQ_POC = 1, 5005, 7007
REQ_POC_QUERY = 7008  # [TIMEOUT] one-shot status query
REQ_PROPOSAL = {"CALL": 8001, "PUT": 8002}

DIRECTIONS = ("UP", "DOWN")
INVERSE_SIGNAL = {"PUT": "CALL", "CALL": "PUT"}

_rng = random.Random()  # source of the RANDOM base signal (seed it for repeatable runs)


def pick_base_signal():
    """The original signal of the next trade: BASE_SIGNAL, or a coin flip."""
    return _rng.choice(("CALL", "PUT")) if BASE_SIGNAL == "RANDOM" else BASE_SIGNAL


def timestamp(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%H:%M:%S")


def new_stats():
    """Fresh per-direction statistics container."""
    return {d: {"continuation": 0, "reversal": 0, "neutral": 0} for d in DIRECTIONS}


def new_history():
    """Per-direction ordered outcomes of the current segment."""
    return {d: [] for d in DIRECTIONS}


def new_segments():
    """Per-direction segment counter (starts at segment 1)."""
    return {d: 1 for d in DIRECTIONS}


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


def smoothed_rate(wins, losses):
    """Decision rate in %: the virtual win rate with SMOOTH_PRIOR pseudo-trades at
    50% blended in, so one or two early trades cannot swing it to 0% / 100%."""
    return 100.0 * (wins + SMOOTH_PRIOR * 0.5) / (wins + losses + SMOOTH_PRIOR)


def dynamic_gap(n, flip_score):
    """Hysteresis gap in percentage points (see the settings for the idea)."""
    noise = HYSTERESIS_Z * 50.0 / math.sqrt(max(n, 1))
    gap = min(HYSTERESIS_GAP_MAX, max(HYSTERESIS_GAP_MIN, noise))
    gap *= 1.0 + FLIP_GAP_BOOST * flip_score
    return min(HYSTERESIS_GAP_CAP, gap)


def streak_target(rate_s, inverted, flip_score):
    """How many outstanding same-type losses should be enough to flip the mode."""
    evidence = (50.0 - rate_s) if inverted else (rate_s - 50.0)  # backing the CURRENT mode
    extra = max(0.0, evidence) / CONVICTION_PP
    return min(
        STREAK_TARGET_MAX, STREAK_TARGET_BASE + extra + FLIP_STREAK_BOOST * flip_score
    )


def dynamic_loss_factor(rate_s, gap, threshold, inverted, position, flip_score):
    """Size (pp) of the threshold step for one real loss.

    `need` is how far the threshold must still move before the mode flips (the
    rate has to clear the threshold by the gap); the step is that distance
    spread over the losses still allowed by the streak target.
    """
    target = streak_target(rate_s, inverted, flip_score)
    if inverted:  # lower the threshold until rate >= threshold + gap
        need = threshold - (rate_s - gap)
    else:  # raise the threshold until rate <= threshold - gap
        need = (rate_s + gap) - threshold
    remaining = max(1.0, target - (position - 1))
    factor = max(0.0, need) / remaining + FACTOR_EPS
    return round(min(FACTOR_MAX, max(FACTOR_MIN, factor)), 2)  # tidy 2-decimal steps


# Validate the adaptive inversion/threshold configuration at startup.
def validate_adaptive_config():
    if not (0.0 <= INVERSION_THRESHOLD <= 100.0):
        raise ValueError("INVERSION_THRESHOLD must be between 0 and 100")
    if not (0 <= HYSTERESIS_GAP_MIN <= HYSTERESIS_GAP_MAX <= HYSTERESIS_GAP_CAP):
        raise ValueError("need 0 <= GAP_MIN <= GAP_MAX <= GAP_CAP")
    if HYSTERESIS_Z < 0 or FLIP_GAP_BOOST < 0 or not (0 < FLIP_DECAY <= 1):
        raise ValueError("need Z >= 0, FLIP_GAP_BOOST >= 0 and 0 < FLIP_DECAY <= 1")
    if not (0.0 <= THRESHOLD_MIN <= THRESHOLD_MAX <= 100.0):
        raise ValueError("THRESHOLD_MIN/MAX must satisfy 0 <= MIN <= MAX <= 100")
    if not (THRESHOLD_MIN <= INVERSION_THRESHOLD <= THRESHOLD_MAX):
        raise ValueError("INVERSION_THRESHOLD must lie inside the threshold bounds")
    if SMOOTH_PRIOR < 0 or CONVICTION_PP <= 0 or FLIP_STREAK_BOOST < 0:
        raise ValueError("need SMOOTH_PRIOR >= 0, CONVICTION_PP > 0, FLIP_STREAK_BOOST >= 0")
    if not (0 < STREAK_TARGET_BASE <= STREAK_TARGET_MAX) or not (0 < FACTOR_MIN <= FACTOR_MAX):
        raise ValueError("need 0 < TARGET_BASE <= TARGET_MAX and 0 < FACTOR_MIN <= FACTOR_MAX")
    if STREAK_BREAK_START < 0 or STREAK_BREAK_EVERY < 1:
        raise ValueError("STREAK_BREAK_START must be >= 0 and STREAK_BREAK_EVERY >= 1")
    if (
        isinstance(THRESHOLD_PRECISION, bool)
        or not isinstance(THRESHOLD_PRECISION, int)
        or THRESHOLD_PRECISION < 0
    ):
        raise ValueError("THRESHOLD_PRECISION must be a non-negative integer")
    if (
        isinstance(LONG_LOSS_GUARD_START, bool)
        or not isinstance(LONG_LOSS_GUARD_START, int)
        or LONG_LOSS_GUARD_START < 1
    ):
        raise ValueError("LONG_LOSS_GUARD_START must be a positive integer")
    if (
        isinstance(LONG_LOSS_GUARD_MIN_SAMPLES, bool)
        or not isinstance(LONG_LOSS_GUARD_MIN_SAMPLES, int)
        or LONG_LOSS_GUARD_MIN_SAMPLES < 1
    ):
        raise ValueError("LONG_LOSS_GUARD_MIN_SAMPLES must be a positive integer")
    if not (0.0 <= LONG_LOSS_GUARD_SUPPORT_RATE <= 1.0):
        raise ValueError("LONG_LOSS_GUARD_SUPPORT_RATE must be between 0 and 1")
    if not (0.0 <= LONG_LOSS_GUARD_MIN_EDGE <= 1.0):
        raise ValueError("LONG_LOSS_GUARD_MIN_EDGE must be between 0 and 1")
    # [STAKE]
    if STAKE_MODE not in ("martingale", "bold"):
        raise ValueError('STAKE_MODE must be "martingale" or "bold"')
    if not (0.0 < PAYOUT_RATE <= 2.0):
        raise ValueError("PAYOUT_RATE must be in (0, 2]")
    if BOLD_MAX_SESSION_LOSS is not None and BOLD_MAX_SESSION_LOSS <= 0:
        raise ValueError("BOLD_MAX_SESSION_LOSS must be positive or None")
    # [SIGNAL]
    if BASE_SIGNAL not in ("CALL", "PUT", "RANDOM"):
        raise ValueError('BASE_SIGNAL must be "CALL", "PUT" or "RANDOM"')


validate_adaptive_config()


# --------------------------------------------------------------------------- #
# State containers
# --------------------------------------------------------------------------- #
@dataclass(slots=True)
class Window:
    direction: str
    start_price: float | None  # None until the window opens
    wait: int  # ticks left before the window opens
    ticks_seen: int = 0


@dataclass(slots=True)
class SymbolState:
    prev: float | None = None
    direction: str | None = None  # direction of the current same-direction run (display)
    count: int = 0  # length of that run (display / loss-log tape)
    last_direction: str | None = None  # last non-flat tick direction = the bucket
    tick_idx: int = 0
    recent: deque = field(default_factory=lambda: deque(maxlen=30))  # (epoch, idx)
    windows: list = field(default_factory=list)
    stats: dict = field(default_factory=new_stats)
    history: dict = field(default_factory=new_history)  # [SEGMENT]
    segments: dict = field(default_factory=new_segments)  # [SEGMENT]
    # [LOSSLOG] rolling tape: {"idx", "epoch", "price", "dir", "cnt"}
    tick_log: deque = field(default_factory=lambda: deque(maxlen=TICK_LOG_SIZE))

    def reset_stream(self):
        """Clear tick state after a reconnect (stats are kept for the session)."""
        self.prev = None
        self.direction = None
        self.count = 0
        self.last_direction = None
        self.recent.clear()
        self.windows.clear()


@dataclass(slots=True)
class Order:
    symbol: str
    contract_type: str  # the signal actually executed
    signal_idx: int
    t_sent: float
    contract_id: int | None = None
    signal: dict | None = None  # [LOSSLOG] snapshot when the signal fired
    confirm_idx: int | None = None  # [LOSSLOG] tick idx when the buy was confirmed
    query_attempts: int = 0  # [TIMEOUT] status queries sent
    query_failures: int = 0  # [TIMEOUT] queries that errored / unanswered / unsettled
    query_outstanding: bool = False  # [TIMEOUT] a query is awaiting its answer
    original_signal: str | None = None  # [INVERT] BASE_SIGNAL: the signal before any inversion
    inverted: bool = False  # [INVERT] fixed at creation, never changed afterwards
    long_loss_guard: dict | None = None  # [LONG-LOSS GUARD] execution-time evidence
    direction: str | None = None  # [DIRECTION] tick direction that owns the bucket


class InversionBucket:
    """[DIRECTION] Complete adaptive-inversion state for ONE streak direction.

    Holds exactly what used to be session-wide on the Bot: the real / virtual /
    inverted / non-inverted counters, the append-only threshold ledger, the
    active threshold, the hysteresis mode and the loss-streak counter.
    """

    def __init__(self):
        # real / virtual outcome accounting
        self.real_wins = self.real_losses = 0
        self.virtual_wins = self.virtual_losses = 0
        self.virtual_history = []  # append-only: True = original signal would win
        self.inv_wins = self.inv_losses = 0
        self.noninv_wins = self.noninv_losses = 0

        # [THRESHOLD] append-only event ledger. A loss event is never removed;
        # a win marks its matching loss reversed and appends a compensating event.
        self.baseline_threshold = _round_pct(INVERSION_THRESHOLD)
        self.active_threshold = self.baseline_threshold
        self.inversion_mode = False
        self.threshold_ledger = []
        self.threshold_event_id = 0
        self.threshold_loss_streak = 0
        self.last_threshold_change = None
        # still-unreversed loss events per type (inverted True/False); the newest
        # is always the top of the stack, so a win finds its loss in O(1)
        self._open = {True: [], False: []}
        self.loss_run = 0  # consecutive real losses in this bucket
        self.win_run = 0
        self.kick = None  # streak-breaker override for the next trade only
        self.flip_score = 0.0  # decaying count of recent mode flips


# ------------------------------ --------------------------------------------- #
# Bot
# --------------------------------------------------------------------------- #
class Bot:
    def __init__(self):
        self.ws = None
        self.reconnects = 0
        self.symbols = {s: SymbolState() for s in SYMBOLS}
        self.start_time = time.monotonic()  # [RUNTIME] program start

        # look-ahead calibration
        self.lookahead = LOOKAHEAD
        self.lag_samples = deque(maxlen=5)

        # order tracking
        self.busy = False  # True from "send" until resolved / failed
        self.order = None
        self.resolved = set()
        self.assumed_losses = set()  # [TIMEOUT] contracts counted as assumed losses
        self.proposals = {}  # (symbol, contract_type) -> (proposal_id, stake)

        # money management
        self.stake = BASE_STAKE
        self.mg_step = 0
        self.balance = None  # [STAKE] last known account balance
        self.resetting = False  # [DEMO RESET] a balance reset is in progress
        self.reset_streak = 0  # [DEMO RESET] resets since the last successful buy

        # statistics
        self.wins = self.losses = self.unresolved = 0
        self.net_pl = self.max_pl = self.min_pl = 0.0
        self.win_streak = self.loss_streak = 0
        self.longest_win = self.longest_loss = 0
        self.target_hits = 0
        self.basket = 0.0
        self.min_bankroll = BASE_STAKE  # [RECOVERY] peak (deficit + next stake)
        self.loss_streak_counts = {}  # [STREAKS] streak length -> times occurred
        self.win_streak_counts = {}  # [STREAKS] streak length -> times occurred
        self.clients = {}  # [PUBLISH] child websocket -> outgoing queue
        self.registry = {}  # [LADDER] child name -> {host, port, source}
        self.recent_results = deque(maxlen=200)  # [BEST] last resolved trades [won 1/0, profit]

        # [INVERT] / [DIRECTION] one independent inversion bucket per streak
        # direction. contract_id -> immutable original/executed/inverted/direction
        # metadata is kept in trade_meta until the contract resolves.
        self.trade_meta = {}
        self.inv = {d: InversionBucket() for d in DIRECTIONS}

    # ----------------------------------------------------------------- utils
    def release(self):
        self.busy = False
        self.order = None

    async def send(self, payload):
        await self.ws.send(dumps(payload))

    # [RUNTIME] ---------------------------------------------------------
    def uptime_text(self):
        """Elapsed program run time as a duration, e.g. '1h 02m 05s'."""
        s = int(time.monotonic() - self.start_time)
        d, s = divmod(s, 86400)
        h, s = divmod(s, 3600)
        m, s = divmod(s, 60)
        return (f"{d}d " if d else "") + f"{h}h {m:02d}m {s:02d}s"

    # [PUBLISH] ---------------------------------------------------------
    def publish(self, event):
        """Broadcast one event to every connected child. Never blocks, never raises."""
        if not self.clients:
            return
        try:
            event["ts"] = time.time()
            msg = dumps(event)
            for q in list(self.clients.values()):
                if q.full():  # slow child: drop its oldest message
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
        """One connected child: authenticate, say hello, then stream signals."""
        name = "child"
        ok = not PUBLISH_TOKEN
        msg = None
        try:
            msg = loads(await asyncio.wait_for(ws.recv(), 5))
            if isinstance(msg, dict):
                name = str(msg.get("name") or name)[:32]
                ok = not PUBLISH_TOKEN or msg.get("token") == PUBLISH_TOKEN
        except Exception:
            pass
        if not ok:
            await ws.close(1008, "unauthorized")
            return
        if isinstance(msg, dict) and msg.get("role") == "registry":
            await self.registry_handler(ws, msg)  # [LADDER] list / register
            return

        q = asyncio.Queue(maxsize=200)
        self.clients[ws] = q
        print(f"[PUBLISH] child '{name}' connected ({len(self.clients)} total)")
        pump = None
        try:
            await ws.send(
                dumps({"type": "hello", "ts": time.time(), "metrics": self.live_metrics()})
            )
            pump = asyncio.create_task(self._pump(ws, q))
            async for _ in ws:  # children may send acks; they are ignored
                pass
        except websockets.ConnectionClosed:
            pass
        finally:
            if pump is not None:
                pump.cancel()
            self.clients.pop(ws, None)
            print(f"[PUBLISH] child '{name}' disconnected ({len(self.clients)} left)")

    # [BEST] ------------------------------------------------------------
    def live_metrics(self):
        """This node's live performance, broadcast so that best-performer children
        can rank it. Performance only: no streak logic, thresholds or stakes."""
        return {
            "name": "parent",
            "step": 0,
            "mode": "parent",
            "recent": [list(r) for r in self.recent_results],
            "wins": self.wins,
            "losses": self.losses,
            "net_pl": round(self.net_pl, 2),
            "win_streak": self.win_streak,
            "loss_streak": self.loss_streak,
        }

    def note_resolved(self, status, profit):
        """Record one resolved trade and broadcast the updated metrics."""
        if status in ("won", "lost"):
            self.recent_results.append([1 if status == "won" else 0, round(float(profit), 2)])
            self.publish({"type": "metrics", "metrics": self.live_metrics()})

    # [LADDER] ----------------------------------------------------------
    def registry_chain(self, name):
        """Chain of node names from the parent down to `name` (the direction the
        signal flows) and whether it reaches the parent. An upstream node that
        has left shows as 'x (offline)'."""
        up, cur, seen, connected = [name], name, {name}, False
        while True:
            if cur == "parent":
                connected = True
                break
            node = self.registry.get(cur)
            if node is None:
                up[-1] = f"{cur} (offline)"
                break
            cur = node["source"]
            if cur == "*":  # follows ALL running nodes (best-performer child)
                up.append("ALL")
                connected = True
                break
            if cur in seen:  # defensive: never loop
                break
            seen.add(cur)
            up.append(cur)
        up.reverse()
        return up, connected

    def registry_nodes(self):
        """The parent (step 0) plus every registered child, each with its chain."""
        nodes = [
            {
                "name": "parent",
                "host": PUBLISH_HOST,
                "port": PUBLISH_PORT,
                "source": None,
                "step": 0,
                "path": ["parent"],
                "connected": True,
            }
        ]
        for name, node in self.registry.items():
            chain, connected = self.registry_chain(name)
            nodes.append(
                {
                    "name": name,
                    "host": node["host"],
                    "port": node["port"],
                    "source": node["source"],
                    "step": len(chain) - 1,
                    "path": chain,
                    "connected": connected,
                }
            )
        return nodes

    async def registry_handler(self, ws, msg):
        """A child asking for the ladder ("list") or joining it ("register").
        A registration lives exactly as long as its connection."""
        op = msg.get("op")
        if op == "list":
            await ws.send(dumps({"type": "nodes", "nodes": self.registry_nodes()}))
            return
        if op != "register":
            await ws.send(dumps({"type": "error", "message": "unknown registry operation"}))
            return

        name = str(msg.get("name") or "")
        host = str(msg.get("host") or "")
        source = str(msg.get("source") or "")
        try:
            port = int(msg.get("port"))
        except (TypeError, ValueError):
            port = 0
        problem = None
        if not NODE_NAME_RE.match(name) or name == "parent":
            problem = f"invalid name '{name}' (1-24 letters, digits, '-' or '_'; 'parent' is reserved)"
        elif name in self.registry:
            problem = f"the name '{name}' is already on the ladder"
        elif not host or not (1 <= port <= 65535):
            problem = "invalid feed address"
        elif source not in ("parent", "*") and source not in self.registry:
            problem = f"'{source}' is not an active node"
        else:  # a node may never (indirectly) subscribe to itself
            cur, seen = source, set()
            while cur not in ("parent", "*"):
                if cur == name or cur in seen:
                    problem = "that subscription would create a loop"
                    break
                node = self.registry.get(cur)
                if node is None:
                    break
                seen.add(cur)
                cur = node["source"]
        if problem:
            await ws.send(dumps({"type": "error", "message": problem}))
            return

        record = {"host": host, "port": port, "source": source}
        self.registry[name] = record
        chain, _ = self.registry_chain(name)
        print(f"[LADDER] '{name}' joined at step {len(chain) - 1}: {' -> '.join(chain)}")
        try:
            await ws.send(
                dumps(
                    {
                        "type": "registered",
                        "name": name,
                        "step": len(chain) - 1,
                        "path": chain,
                    }
                )
            )
            async for raw in ws:  # held open; it may also ask for the list
                try:
                    m = loads(raw)
                except Exception:
                    continue
                if isinstance(m, dict) and m.get("op") == "list":
                    await ws.send(
                        dumps({"type": "nodes", "nodes": self.registry_nodes()})
                    )
        except websockets.ConnectionClosed:
            pass
        finally:
            if self.registry.get(name) is record:
                del self.registry[name]
                print(f"[LADDER] '{name}' left the ladder")

    # [STREAKS] ---------------------------------------------------------
    @staticmethod
    def count_streak(counts, previous, current):
        """Move one streak from length `previous` to `current` in a histogram."""
        if previous > 0:
            left = counts.get(previous, 0) - 1
            if left > 0:
                counts[previous] = left
            else:
                counts.pop(previous, None)
        counts[current] = counts.get(current, 0) + 1

    def streak_line(self):
        """e.g. 'LS 9x3 8x4 7x8 | WS 5x2 4x3 3x6' (length x times, top three)."""
        parts = []
        for label, counts in (
            ("LS", self.loss_streak_counts),
            ("WS", self.win_streak_counts),
        ):
            if counts:
                top = sorted(counts.items(), reverse=True)[:3]
                parts.append(f"{label} " + " ".join(f"{n}x{c}" for n, c in top))
        return " | ".join(parts)

    @staticmethod
    def _bucket_text(label, bucket):
        total = sum(bucket.values())
        if not total:
            return f"{label}: n/a (0)"
        c, r, n = bucket["continuation"], bucket["reversal"], bucket["neutral"]
        return (
            f"{label}: Cont {c / total * 100:.1f}% ({c}) | "
            f"Rev {r / total * 100:.1f}% ({r}) | "
            f"Neu {n / total * 100:.1f}% ({n}) | N={total}"
        )

    @classmethod
    def stats_line(cls, symbol, stats):
        grand = sum(sum(b.values()) for b in stats.values())
        if not grand:
            return None
        parts = [cls._bucket_text(d, stats[d]) for d in DIRECTIONS]
        return f"SESSION BIAS | {symbol} | " + "  ||  ".join(parts)

    # [INVERT] / [DIRECTION] --------------------------------------------
    def virtual_rate_pct(self, direction):
        """Full-session virtual win rate of ONE direction, or None before its
        first resolution."""
        b = self.inv[direction]
        total = b.virtual_wins + b.virtual_losses
        if total == 0:
            return None
        return b.virtual_wins * 100.0 / total

    def decision_rate(self, direction):
        b = self.inv[direction]
        return smoothed_rate(b.virtual_wins, b.virtual_losses)

    def current_gap(self, direction):
        b = self.inv[direction]
        return _round_pct(dynamic_gap(b.virtual_wins + b.virtual_losses, b.flip_score))

    def inversion_active(self, direction):
        """Raw threshold comparison for one direction, for reporting only."""
        b = self.inv[direction]
        if b.virtual_wins + b.virtual_losses == 0:
            return False
        return self.decision_rate(direction) <= b.active_threshold - self.current_gap(
            direction
        )

    def decide_inversion(self, direction):
        """Hysteresis on the direction's full-session virtual win rate, with the
        dynamic gap. Only the bucket of the given (already established) streak
        direction is read and updated; the other direction is never touched.
        Idempotent until the next result."""
        b = self.inv[direction]
        previous = b.inversion_mode
        if b.kick is not None:  # streak breaker: forced flip for one trade
            b.inversion_mode = b.kick
        elif b.virtual_wins + b.virtual_losses == 0:
            b.inversion_mode = False
        else:
            rate, gap = self.decision_rate(direction), self.current_gap(direction)
            if rate <= b.active_threshold - gap:
                b.inversion_mode = True
            elif rate >= b.active_threshold + gap:
                b.inversion_mode = False
            # inside the band, retain the previous state; no data is discarded
        if b.inversion_mode != previous:
            b.flip_score += 1.0
        return b.inversion_mode

    def inversion_reason(self, direction):
        """Why the direction's bucket is in its current mode."""
        b = self.inv[direction]
        if b.kick is not None:
            return (
                f"streak breaker: {b.loss_run} straight losses -> "
                f"forcing {'ON' if b.kick else 'OFF'}"
            )
        if b.virtual_wins + b.virtual_losses == 0:
            return "no resolved virtual outcomes in this direction"
        rate, gap = self.decision_rate(direction), self.current_gap(direction)
        on_b = b.active_threshold - gap
        off_b = b.active_threshold + gap
        if rate <= on_b:
            return f"decision rate {rate:.1f}% <= ON boundary {on_b:.1f}%"
        if rate >= off_b:
            return f"decision rate {rate:.1f}% >= OFF boundary {off_b:.1f}%"
        return (
            f"decision rate {rate:.1f}% inside band {on_b:.1f}%-{off_b:.1f}%; "
            f"retained {'ON' if b.inversion_mode else 'OFF'}"
        )

    def inversion_decision_text(self, direction, original_signal, requested):
        """One-line log of the inversion decision for this direction."""
        b = self.inv[direction]
        rate = self.virtual_rate_pct(direction)
        rate_text = "n/a" if rate is None else f"{rate:.1f}%"
        return (
            f"[INVERSION {direction}-bucket] orig {original_signal} -> "
            f"{'INVERT' if requested else 'KEEP'} | "
            f"virtual {rate_text} ({b.virtual_wins}W {b.virtual_losses}L) | "
            f"threshold {_pct_text(b.active_threshold)} | "
            f"gap {self.current_gap(direction):.1f}pp | "
            f"mode {'ON' if b.inversion_mode else 'OFF'} ({self.inversion_reason(direction)})"
        )

    def evaluate_long_loss_guard(self, direction, bucket, intended_signal):
        """Choose the direction supported by local bias during a long loss run.

        UP continuation / DOWN reversal support CALL. DOWN continuation /
        UP reversal support PUT. Neutral outcomes are excluded. The guard only
        overrides a signal when evidence is sufficiently sampled, clears both
        support and edge thresholds, and disagrees with the intended trade.
        """
        continuation = bucket["continuation"]
        reversal = bucket["reversal"]
        decided = continuation + reversal
        call_support = continuation if direction == "UP" else reversal
        put_support = reversal if direction == "UP" else continuation
        call_rate = call_support / decided if decided else None
        put_rate = put_support / decided if decided else None

        evidence = {
            "enabled": LONG_LOSS_GUARD_ENABLED,
            "loss_streak": self.loss_streak,
            "minimum_loss_streak": LONG_LOSS_GUARD_START,
            "samples": decided,
            "continuation_rate": continuation / decided if decided else None,
            "call_support_rate": call_rate,
            "put_support_rate": put_rate,
            "support_threshold": LONG_LOSS_GUARD_SUPPORT_RATE,
            "minimum_edge": LONG_LOSS_GUARD_MIN_EDGE,
            "intended_signal": intended_signal,
            "supported_signal": None,
            "triggered": False,
        }

        if not LONG_LOSS_GUARD_ENABLED:
            evidence["reason"] = "disabled"
        elif self.loss_streak < LONG_LOSS_GUARD_START:
            evidence["reason"] = "loss streak below activation level"
        elif decided < LONG_LOSS_GUARD_MIN_SAMPLES:
            evidence["reason"] = "insufficient directional samples"
        else:
            if (
                call_rate >= LONG_LOSS_GUARD_SUPPORT_RATE
                and call_rate - put_rate >= LONG_LOSS_GUARD_MIN_EDGE
            ):
                supported = "CALL"
            elif (
                put_rate >= LONG_LOSS_GUARD_SUPPORT_RATE
                and put_rate - call_rate >= LONG_LOSS_GUARD_MIN_EDGE
            ):
                supported = "PUT"
            else:
                supported = None

            evidence["edge"] = abs(call_rate - put_rate)
            evidence["supported_signal"] = supported
            if supported is None:
                evidence["reason"] = "directional evidence is not decisive"
            elif intended_signal == supported:
                evidence["reason"] = "intended direction already matches evidence"
            else:
                evidence["triggered"] = True
                evidence["reason"] = (
                    "intended direction conflicts with directional evidence"
                )
        return evidence

    def record_virtual_outcome(self, direction, virtual_win):
        """Append exactly one original-signal outcome to the direction's
        bucket; lifetime totals never shrink."""
        b = self.inv[direction]
        outcome = bool(virtual_win)
        b.virtual_history.append(outcome)
        if outcome:
            b.virtual_wins += 1
        else:
            b.virtual_losses += 1

    # [THRESHOLD] (per direction) ---------------------------------------
    def reversed_loss_event_ids(self, direction):
        """IDs of loss events (in this direction's ledger) that have a
        corresponding reversal event."""
        return {
            event["reverses_event_id"]
            for event in self.inv[direction].threshold_ledger
            if event["kind"] == "reversal"
        }

    def threshold_unreversed_losses(self, direction, inverted):
        return len(self.inv[direction]._open[bool(inverted)])

    def apply_threshold_delta(self, direction, delta):
        """Move the direction's threshold by `delta`, saturating at
        THRESHOLD_MIN / THRESHOLD_MAX. Returns the change actually applied.

        [FIX] The bound is enforced on the RUNNING value at every step, never on
        the sum of all past ledger events. Clamping the sum let it wind up far
        beyond a bound (e.g. a hidden +40 at a 90% cap), after which the
        threshold ignored every opposite adjustment and stayed pinned.
        """
        b = self.inv[direction]
        before = b.active_threshold
        b.active_threshold = _round_pct(
            min(THRESHOLD_MAX, max(THRESHOLD_MIN, before + delta))
        )
        return _round_pct(b.active_threshold - before)

    def update_threshold(self, direction, inverted, won):
        """Append one real outcome and its exact threshold effect to the
        ledger of the trade's own streak direction."""
        b = self.inv[direction]
        inverted = bool(inverted)
        b.kick = None  # a kick only ever applies to the single trade after it
        b.flip_score *= FLIP_DECAY
        b.threshold_event_id += 1

        if won:
            b.threshold_loss_streak = 0
            b.win_run += 1
            b.loss_run = 0
            stack = b._open[inverted]  # newest unreversed loss of this type
            match = stack.pop() if stack else None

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
            actual = self.apply_threshold_delta(direction, delta)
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
        b.loss_run += 1
        b.win_run = 0
        position = len(b._open[inverted]) + 1
        factor = dynamic_loss_factor(
            self.decision_rate(direction),
            self.current_gap(direction),
            b.active_threshold,
            inverted,
            position,
            b.flip_score,
        )
        delta = -factor if inverted else factor
        actual = self.apply_threshold_delta(direction, delta)
        event = {
            "event_id": b.threshold_event_id,
            "kind": "loss",
            "inverted": inverted,
            "delta": delta,
            "applied": actual,
            "factor": factor,
            "position": position,
        }
        b.threshold_ledger.append(event)
        b._open[inverted].append(event)
        b.last_threshold_change = {
            "kind": "loss",
            "change": actual,
            "intended": delta,
            "entry_inverted": inverted,
            "position": position,
            "factor": factor,
        }
        # streak breaker (backstop): force the opposite mode for the next trade
        if (
            STREAK_BREAK_START > 0
            and b.loss_run >= STREAK_BREAK_START
            and (b.loss_run - STREAK_BREAK_START) % STREAK_BREAK_EVERY == 0
        ):
            b.kick = not inverted

    def threshold_change_text(self, direction):
        info = self.inv[direction].last_threshold_change
        if info is None:
            return "none yet"
        change = info["change"]
        intended = info["intended"]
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
        return f"0.0% (win: no unreversed {side} loss adjustment exists)"

    def record_inversion_result(self, meta, status):
        """
        Update real / virtual / inverted / non-inverted counters for ONE
        resolved trade in the bucket of the trade's own streak direction, and
        feed that direction's [THRESHOLD] detector.  Callers guarantee a single
        call per contract (the `resolved` set guards the normal path,
        assume_loss marks the contract resolved first).
        """
        if status not in ("won", "lost") or meta is None:
            return
        direction = meta.get("direction")
        if direction not in self.inv:
            print(
                f"[INVERT] contract has no valid direction ({direction!r}): "
                f"inversion buckets not updated"
            )
            return
        b = self.inv[direction]
        won = status == "won"
        inverted = meta["inverted"]

        # real: what actually happened
        if won:
            b.real_wins += 1
        else:
            b.real_losses += 1

        # virtual: what the ORIGINAL signal would have done.  A non-inverted
        # trade is the original signal; an inverted trade is its opposite, so
        # the outcome is reversed.
        virtual_win = won != inverted
        self.record_virtual_outcome(direction, virtual_win)

        # inverted / non-inverted: actual outcomes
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

        # [THRESHOLD] real outcome + the trade's own stored execution flag
        self.update_threshold(direction, inverted, won)

    def inversion_report(self, meta, status, contract_id):
        """Report adaptive state after counters include the current trade."""
        if status not in ("lost", "won"):
            return
        if meta is None:
            print(
                f"[INVERT] no inversion metadata for contract {contract_id}: not counted"
            )
            return
        direction = meta.get("direction")
        if direction not in self.inv:
            print(f"[INVERT] contract {contract_id}: unknown direction {direction!r}")
            return
        b = self.inv[direction]
        outcome = "WIN" if status == "won" else "LOSS"
        # decide both buckets so the "next signal" state is current for each
        modes = {d: ("ON" if self.decide_inversion(d) else "OFF") for d in DIRECTIONS}
        rate = self.virtual_rate_pct(direction)
        print("   ---------------- ADAPTIVE INVERSION ----------------")
        print(f"   Streak direction (bucket): {direction}")
        print(f"   Original signal: {meta['original']}")
        print(f"   Executed signal: {meta['executed']}")
        print(f"   Inverted: {'YES' if meta['inverted'] else 'NO'}")
        print(f"   Actual outcome: {outcome}")
        print(f"   [{direction}] Real Win Rate: {_rate_text(b.real_wins, b.real_losses)}")
        print(
            f"   [{direction}] Virtual Win Rate (ALL): "
            f"{_rate_text(b.virtual_wins, b.virtual_losses)}"
        )
        print(f"   [{direction}] Inverted Trades: {b.inv_wins}W {b.inv_losses}L")
        print(f"   [{direction}] Non-Inverted Trades: {b.noninv_wins}W {b.noninv_losses}L")
        print(f"   Cumulative (all directions): {self.wins}W {self.losses}L")
        print(f"   [{direction}] Baseline Threshold: {_pct_text(b.baseline_threshold)}")
        print(f"   [{direction}] Active Threshold: {_pct_text(b.active_threshold)}")
        print(
            f"   [{direction}] Threshold Ledger Events: "
            f"{len(b.threshold_ledger)} (append-only)"
        )
        print(
            f"   [{direction}] Unreversed Normal Losses: "
            f"{self.threshold_unreversed_losses(direction, False)}"
        )
        print(
            f"   [{direction}] Unreversed Inverted Losses: "
            f"{self.threshold_unreversed_losses(direction, True)}"
        )
        print(f"   [{direction}] Last Adjustment: {self.threshold_change_text(direction)}")
        reason = self.inversion_reason(direction)
        print(
            f"   [{direction}] Hysteresis Gap: {self.current_gap(direction):.1f}pp (dynamic)"
        )
        print(
            f"   Inversion for next {direction}-streak signal: "
            f"{modes[direction]} ({reason})"
        )
        # overview of every direction bucket (read-only, no cross-influence)
        for d in DIRECTIONS:
            o = self.inv[d]
            r = self.virtual_rate_pct(d)
            r_text = "n/a" if r is None else f"{r:.1f}%"
            print(
                f"   >> {d} bucket: virtual {r_text} "
                f"({o.virtual_wins}W {o.virtual_losses}L) | "
                f"threshold {_pct_text(o.active_threshold)} | "
                f"inversion {modes[d]}"
            )
        print("   ----------------------------------------------------")

    # [SEGMENT] ---------------------------------------------------------
    @staticmethod
    def segment_text(st):
        """e.g. 'UP seg 2 | DOWN seg 1'"""
        return " | ".join(f"{d} seg {st.segments[d]}" for d in DIRECTIONS)

    def roll_segment(self, st, symbol, direction, epoch, logs):
        """
        If this direction's decided samples reached SEGMENT_LIMIT, rebuild its
        stats from the latest SEGMENT_KEEP decided outcomes and start the next
        segment.
        """
        if not SEGMENT_ENABLED or SEGMENT_LIMIT <= 0:
            return

        bucket = st.stats[direction]
        decided = bucket["continuation"] + bucket["reversal"]
        if decided < SEGMENT_LIMIT:
            return

        keep_n = max(0, min(SEGMENT_KEEP, SEGMENT_LIMIT - 1))

        kept, kept_decided = [], 0
        for outcome in reversed(st.history[direction]):
            if kept_decided >= keep_n:
                break
            kept.append(outcome)
            if outcome != "neutral":
                kept_decided += 1
        kept.reverse()

        # rebuild the bucket from the carried-over outcomes only
        bucket["continuation"] = bucket["reversal"] = bucket["neutral"] = 0
        for outcome in kept:
            bucket[outcome] += 1
        st.history[direction] = kept

        old_seg = st.segments[direction]
        st.segments[direction] = old_seg + 1

        logs.append(
            f"\n>>> SEGMENT CHANGE | {timestamp(epoch)} | {symbol} | {direction} | "
            f"Segment {old_seg} -> {st.segments[direction]} | "
            f"N reached {decided} -> kept latest {kept_decided} | "
            f"Next segment ends at N={SEGMENT_LIMIT} "
            f"(+{SEGMENT_LIMIT - kept_decided} samples)"
        )

    # [LOSSLOG] ---------------------------------------------------------
    def build_signal_info(
        self,
        st,
        direction,
        contract_type,
        mode,
        look,
        decided,
        original_signal=None,
        inverted=False,
        long_loss_guard=None,
    ):
        """Light snapshot of the signal tick. Called AFTER the order is sent."""
        try:
            bucket = st.stats[direction]
            last = st.tick_log[-1]
            return {
                "idx": last["idx"],
                "direction": direction,
                "real_streak": st.count,
                "assumed": look,
                "contract": contract_type,
                "original_signal": original_signal,  # [INVERT]
                "inverted": inverted,  # [INVERT]
                "long_loss_guard": long_loss_guard,  # [LONG-LOSS GUARD]
                "stake": self.stake,
                "step": self.mg_step,
                "mode": mode,
                "bias": {
                    "dir": direction,
                    "cont": bucket["continuation"],
                    "rev": bucket["reversal"],
                    "N": decided,
                    "seg": st.segments[direction],
                },
            }
        except Exception:
            return None

    @staticmethod
    def _tick_by_idx(st, idx):
        for t in st.tick_log:
            if t["idx"] == idx:
                return t
        return None

    def build_trade_record(self, order, poc, contract_id, kind):
        """Compact checkpoint report for one resolved trade (kind: loss / win)."""
        st = self.symbols.get(order.symbol) if order is not None else None
        sig = order.signal if order is not None else None

        base = {
            "logged_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            f"{kind}_no": self.losses if kind == "loss" else self.wins,
            # consecutive-result count INCLUDING this trade (apply_result has run)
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
        look = sig["assumed"]
        sdir = sig["direction"]
        exp_idx = sig_idx + look

        entry_time = _to_int(poc.get("entry_tick_time"))
        exit_time = _to_int(poc.get("exit_tick_time"))
        entry_spot = _to_float(poc.get("entry_spot"))
        exit_spot = _to_float(poc.get("exit_spot"))

        # ---- locate the real entry tick (epoch match, else price match) ----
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

        # ---- locate the exit tick ----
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

        # ---- direction checks ----
        exp_ok = None if exp_t is None else exp_t["dir"] == sdir
        entry_ok = None if entry_t is None else entry_t["dir"] == sdir
        virtual_held = None
        if entry_t is not None:
            between = [t for t in st.tick_log if sig_idx < t["idx"] <= entry_t["idx"]]
            virtual_held = bool(between) and all(t["dir"] == sdir for t in between)

        # ---- tape: streak start -> exit, tagged ----
        start_idx = sig_idx - sig["real_streak"] + 1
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
            "streak": f"{sdir} real {sig['real_streak']} + assumed {look}",
            "order": f"{sig['contract']} stake {sig['stake']:.2f} step {sig['step']} ({sig['mode']})",
            "original_signal": sig.get("original_signal"),  # [INVERT]
            "executed_signal": sig["contract"],  # [INVERT]
            "inverted": "YES" if sig.get("inverted") else "NO",  # [INVERT]
            "bias": sig["bias"],
        }
        record["2_expected_tick"] = {
            "tick": _fmt_tick(exp_t),
            "price": exp_t["price"] if exp_t else None,
            "matches_streak_dir": exp_ok,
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
        record["4_direction_check"] = {
            "expected_tick_matched_streak": exp_ok,
            "entry_tick_matched_streak": entry_ok,
            "virtual_streak_held_until_entry": virtual_held,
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
        """Append one record to the JSON array file (atomic replace)."""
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
        """Never raises: logging must not disturb trading."""
        if status == "lost":
            kind, enabled, path, count = (
                "loss",
                LOSS_LOG_ENABLED,
                LOSS_LOG_FILE,
                self.losses,
            )
        elif status == "won":
            kind, enabled, path, count = "win", WIN_LOG_ENABLED, WIN_LOG_FILE, self.wins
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
    def update_windows(self, st, symbol, price, epoch, logs):
        """Resolve bias windows. Pure computation; log lines are buffered."""
        if not st.windows:
            return

        keep = []
        for w in st.windows:
            if w.start_price is None:  # still waiting for the entry tick
                w.wait -= 1
                if w.wait <= 0:
                    w.start_price = price
                keep.append(w)
                continue

            w.ticks_seen += 1
            if w.ticks_seen < BIAS_WINDOW:
                keep.append(w)
                continue

            start = w.start_price
            if price == start:
                outcome = "neutral"
            elif (price > start) == (w.direction == "UP"):
                outcome = "continuation"
            else:
                outcome = "reversal"

            # per-direction bucket
            st.stats[w.direction][outcome] += 1
            st.history[w.direction].append(outcome)  # [SEGMENT]

            if PRINT_BIAS_RESULTS:
                logs.append(
                    f"\nBIAS RESULT | {timestamp(epoch)} | {symbol} | "
                    f"Original: {w.direction} | Start: {start} | End: {price} | "
                    f"Change: {price - start:+.5f} | Outcome: {outcome.upper()} | "
                    f"Window: {BIAS_WINDOW} ticks"
                )
                logs.append(self.stats_line(symbol, st.stats))

            # [SEGMENT] slide the stats if this direction hit the limit
            self.roll_segment(st, symbol, w.direction, epoch, logs)

        st.windows = keep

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

        # [LOSSLOG] rolling tape (observational only); "cnt" is filled below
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

        # [TIMEOUT] watchdog: free the circuit if a contract never resolved
        await self.check_unresolved_timeout(st, symbol)

        if prev is None:
            print(f"RUN {self.uptime_text()} | {symbol} | {price} | Waiting")
            return

        logs = []
        self.update_windows(st, symbol, price, epoch, logs)

        moved = price != prev
        if price > prev:
            direction = "UP"
        elif price < prev:
            direction = "DOWN"
        else:  # flat tick: no move, so it keeps the previous tick's bucket
            direction = st.last_direction

        if moved:
            if st.direction == direction:
                st.count += 1
            else:
                st.direction, st.count = direction, 1
            st.last_direction = direction
        else:  # a flat tick breaks the displayed run
            st.direction, st.count = None, 0

        st.tick_log[-1]["cnt"] = st.count  # [LOSSLOG]

        if direction is None:  # no price move seen yet: nothing to bucket
            if logs:
                print("\n".join(logs))
            return

        note = ""
        # ---- [SIGNAL] every tick is a signal tick ----
        look = self.lookahead

        # Evidence window for the long-loss guard / segments: opens on the entry
        # tick (look ticks from now), closes BIAS_WINDOW ticks later, and is
        # recorded in the bucket of this tick's direction.
        st.windows.append(Window(direction, price if look == 0 else None, look))

        bucket = st.stats[direction]
        decided = bucket["continuation"] + bucket["reversal"]

        # ---- hot path: send BEFORE any printing ----
        if self.busy:  # one contract at a time: locked until the trade resolves
            note = " | [LOCKED] contract still open"
        else:
            # [SIGNAL] the original signal is BASE_SIGNAL (a fresh coin flip per
            # tick when RANDOM). [INVERT] / [DIRECTION] the tick's direction is
            # established first; the inversion decision then uses ONLY that
            # direction's bucket (virtual rate, threshold, ledger, hysteresis mode).
            original_signal = pick_base_signal()
            contract_type = original_signal
            inversion_requested = (
                original_signal in INVERSE_SIGNAL
                and self.decide_inversion(direction)
            )
            inversion_text = self.inversion_decision_text(
                direction, original_signal, inversion_requested
            )
            # Apply inversion first, then compare the intended execution
            # with symmetric directional evidence during a long loss run.
            contract_type = (
                INVERSE_SIGNAL[original_signal]
                if inversion_requested
                else original_signal
            )
            guard = None
            if original_signal in INVERSE_SIGNAL:
                guard = self.evaluate_long_loss_guard(
                    direction, bucket, contract_type
                )
                if guard["triggered"]:
                    contract_type = guard["supported_signal"]

            # Track the actual execution relative to the original signal.
            inverted = contract_type != original_signal

            mode = await self.place_order(
                symbol,
                contract_type,
                st.tick_idx,
                original_signal,
                inverted,
                direction,  # [DIRECTION]
            )
            if self.order is not None:
                self.order.long_loss_guard = guard
                self.publish(  # [PUBLISH] signal + live metrics, before any printing
                    {
                        "type": "signal",
                        "symbol": symbol,
                        "contract": contract_type,
                        "from": "parent",
                        "step": 0,
                        "via": ["parent"],  # lineage: loop guard
                        "metrics": self.live_metrics(),
                    }
                )

            # [LOSSLOG] attach the signal snapshot AFTER the send
            if LOSS_LOG_ENABLED and self.order is not None:
                self.order.signal = self.build_signal_info(
                    st,
                    direction,
                    contract_type,
                    mode,
                    look,
                    decided,
                    original_signal,
                    inverted,
                    guard,
                )

            note = (
                f" | [ORDER {contract_type}] stake {self.stake:.2f} {CURRENCY} | "
                f"step {self.mg_step} | {mode} | {direction}-bias N={decided} | "
                f"seg {st.segments[direction]}"  # [SEGMENT]
                f" | orig {original_signal} inv {'YES' if inverted else 'NO'}"  # [INVERT]
                f" | {inversion_text}"  # [DIRECTION] inversion decision
            )
            if inverted and not inversion_requested:
                note += " | (executed opposite of original via LONG-LOSS GUARD)"
            elif inversion_requested and not inverted:
                note += " | (inversion overridden back to original by LONG-LOSS GUARD)"
            if guard is not None:
                support_text = (
                    "n/a"
                    if guard["supported_signal"] is None
                    else guard["supported_signal"]
                )
                call_text = (
                    "n/a"
                    if guard["call_support_rate"] is None
                    else f"{guard['call_support_rate'] * 100:.1f}%"
                )
                put_text = (
                    "n/a"
                    if guard["put_support_rate"] is None
                    else f"{guard['put_support_rate'] * 100:.1f}%"
                )
                tag = (
                    "[LONG-LOSS GUARD]"
                    if guard["triggered"]
                    else "[LONG-LOSS CHECK]"
                )
                note += (
                    f" | {tag} CLS={guard['loss_streak']} "
                    f"CALL-support={call_text} PUT-support={put_text} "
                    f"N={guard['samples']} supported={support_text} "
                    f"({guard['reason']})"
                )

            note = (
                f" | TICK SIGNAL (base {original_signal}){note} | "
                f"Monitoring next {BIAS_WINDOW} ticks"
            )

        if PRINT_TICKS or note:
            logs.append(
                f"RUN {self.uptime_text()} [{self.reconnects}] | "
                f"{symbol} | {price:.2f} | "
                f"{(direction if moved else 'FLAT'):<4} [{st.count}]{note}"
            )
        if logs:
            print("\n".join(logs))

    # --------------------------------------------------------------- orders
    async def place_order(
        self,
        symbol,
        contract_type,
        signal_idx,
        original_signal=None,
        inverted=False,
        direction=None,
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

        # Flag first, send second: no window for a duplicate order.
        self.busy = True
        self.order = Order(symbol, contract_type, signal_idx, time.monotonic())
        # [INVERT] stored explicitly at creation; never derived from the outcome
        self.order.original_signal = (
            original_signal if original_signal is not None else contract_type
        )
        self.order.inverted = bool(inverted)
        self.order.direction = direction  # [DIRECTION] owning bucket, fixed now
        await self.send(payload)
        return mode

    async def refresh_proposals(self):
        """(Re)subscribe CALL/PUT proposals at the current stake."""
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
        if stake == self.stake and prop.get("id"):  # ignore stale stakes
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

        self.reset_streak = 0  # [DEMO RESET] buy accepted: balance is fine

        order.contract_id = int(contract_id)

        # [INVERT] keep the inversion record tied to the contract until it resolves
        self.trade_meta[order.contract_id] = {
            "original": order.original_signal,
            "executed": order.contract_type,
            "inverted": order.inverted,
            "direction": order.direction,  # [DIRECTION]
            "long_loss_guard": order.long_loss_guard,
        }

        rtt = (time.monotonic() - order.t_sent) * 1000
        balance = info.get("balance_after")
        balance_text = f"{float(balance):.2f} USD" if balance is not None else "n/a"
        bal = _to_float(balance)  # [STAKE] remember the balance for stake capping
        if bal is not None:
            self.balance = bal

        # [LOSSLOG] the latest tick received when the confirmation arrived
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
        """Ticks between the signal tick and the contract's entry tick."""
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

    # [TIMEOUT] ---------------------------------------------------------
    async def check_unresolved_timeout(self, st, symbol):
        """
        Called on every tick. Once a confirmed contract is overdue the circuit
        stays locked while its real status is queried (one query per tick);
        only QUERY_MAX_FAILURES failed queries lead to an assumed loss.
        """
        order = self.order
        if (
            not (STATUS_QUERY_ENABLED or ASSUME_LOSS_ON_TIMEOUT)
            or order is None
            or order.contract_id is None
            or order.confirm_idx is None
            or order.symbol != symbol
        ):
            return

        # [FIX] a contract that already resolved must never be queried or
        # booked as an assumed loss: just free the circuit.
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
            # the previous query got no answer before this tick: it failed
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
        """One-shot status request (no subscribe): bypasses a stalled stream."""
        await self.send(
            {
                "proposal_open_contract": 1,
                "contract_id": int(contract_id),
                "req_id": REQ_POC_QUERY,
            }
        )

    def on_query_unsettled(self, data, poc):
        """A status query was answered, but the contract is not settled yet."""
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
        """Treat an unresolved contract as lost and reopen the circuit."""
        contract_id = order.contract_id

        # [FIX] never book an assumed loss for a contract that already resolved
        if contract_id in self.resolved:
            self.release()
            return

        self.resolved.add(contract_id)  # a late result must not count twice
        self.assumed_losses.add(contract_id)

        old_stake = self.stake
        profit = -old_stake
        info = self.apply_result("lost", profit)
        self.unresolved += 1
        self.update_min_bankroll()

        # [INVERT] an assumed loss is treated as a loss everywhere else, so it
        # is counted once here too (the late result is ignored by on_late_poc).
        # [THRESHOLD] the same single call also feeds the threshold detector
        # of the trade's own direction bucket.
        meta = self.trade_meta.pop(contract_id, None)
        self.record_inversion_result(meta, "lost")

        # [FIX] release in finally: a printing error can no longer leave the
        # circuit locked on a contract that is already counted.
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
            print(f"   Segment: {self.segment_text(st)}")
            if self.streak_line():  # [STREAKS]
                print(f"   {self.streak_line()}")
            print("==========================================")
            print(f"   Min bankroll: {self.min_bankroll:.2f} USD ")
            print(f"   Net P&L: {self.net_pl:+.2f} USD     [TGTPL {target_status}]")
            print("==========================================")
            self.inversion_report(meta, "lost", contract_id)  # [INVERT]
            print()

            self.stop_if_target_reached()
            self.stop_if_session_loss_reached()  # [STAKE]
        finally:
            self.release()

        if USE_PROPOSALS and self.stake != old_stake:
            await self.refresh_proposals()

    async def on_late_poc(self, data, poc, contract_id):
        """A contract already counted as an assumed loss reported back."""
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
        """[RECOVERY] Peak capital needed: amount lost so far + next stake."""
        need = max(0.0, -self.net_pl) + self.stake
        if need > self.min_bankroll:
            self.min_bankroll = need

    def stop_if_target_reached(self):
        """Stop the bot once cumulative session net P&L reaches the target."""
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
        """[STAKE] Optional hard stop on the session drawdown."""
        if BOLD_MAX_SESSION_LOSS is None or self.net_pl > -BOLD_MAX_SESSION_LOSS:
            return False
        print(
            f"\nSession loss limit reached: {self.net_pl:+.2f} USD "
            f"(limit: -{BOLD_MAX_SESSION_LOSS:.2f} USD)."
        )
        print("Stopping bot. No further trades will be opened.")
        raise SystemExit(0)

    # [STAKE] -----------------------------------------------------------
    def bold_stake(self):
        """Stake such that ONE win lands the session at TARGET_PL.

        Capped by MAX_STAKE and the known balance, floored at BASE_STAKE.
        """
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
        """Update P&L and the stake. Returns an info message.

        The original martingale/recovery logic runs first (it also maintains
        the win/loss counters). In STAKE_MODE == "bold" the next stake is then
        overridden by the bold sizing.
        """
        info = self._apply_result_martingale(status, profit)
        self.note_resolved(status, profit)  # [BEST] broadcast the new last-N results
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
        """Original P&L / martingale / recovery update. Returns an info message."""
        self.net_pl += profit
        self.max_pl = max(self.max_pl, self.net_pl)
        self.min_pl = min(self.min_pl, self.net_pl)

        if status == "won":
            self.wins += 1
            prev_win_streak = self.win_streak  # [STREAKS]
            self.win_streak += 1
            self.count_streak(  # [STREAKS]
                self.win_streak_counts, prev_win_streak, self.win_streak
            )
            self.loss_streak = 0
            self.longest_win = max(self.longest_win, self.win_streak)
            traded_stake = self.stake  # stake of the trade that just won
            self.stake, self.mg_step = BASE_STAKE, 0

            # [RECOVERY] still below zero after a win -> size the next stake
            # so a single win recovers the deficit and ends above zero.
            if RECOVERY_ENABLED and self.net_pl < 0 and profit > 0 and traded_stake > 0:
                rate = profit / traded_stake  # realised payout rate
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
            prev_loss_streak = self.loss_streak  # [STREAKS]
            self.loss_streak += 1
            self.count_streak(  # [STREAKS]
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

        late_id = poc.get("contract_id")  # [TIMEOUT]
        if late_id is not None and late_id in self.assumed_losses:
            await self.on_late_poc(data, poc, late_id)
            return

        if not poc.get("is_sold"):
            self.on_query_unsettled(data, poc)  # [TIMEOUT]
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
            elif data.get("req_id") == REQ_POC_QUERY:  # [TIMEOUT]
                # one-shot reply carries no subscription id: drop the stalled stream
                await self.send({"forget_all": "proposal_open_contract"})
                print(f"[QUERY] Contract {contract_id} resolved via status query")

            status = poc.get("status")
            profit = float(poc.get("profit", 0.0))

            order = self.order
            lag = None
            if order is not None and order.contract_id == contract_id:
                lag = self.record_lag(order, poc.get("entry_tick_time"))

            # [SEGMENT] capture segment info for the report
            seg_symbol = order.symbol if order is not None else SYMBOLS[0]
            seg_state = self.symbols.get(seg_symbol)
            seg_text = self.segment_text(seg_state) if seg_state is not None else "n/a"

            old_stake = self.stake
            info = self.apply_result(status, profit)
            self.update_min_bankroll()  # [RECOVERY]

            # [INVERT] update real / virtual / inverted / non-inverted counters once,
            # in the bucket of the trade's own streak direction [DIRECTION].
            # [THRESHOLD] the same call feeds that direction's threshold detector,
            # using the trade's own stored `inverted` flag.  The contract is
            # already in `resolved`, so a repeated event never gets here.
            meta = self.trade_meta.pop(contract_id, None)
            self.record_inversion_result(meta, status)

            if info:
                print(info)

            # [LOSSLOG] losses -> loss file, wins -> win file; the order must be
            # the one that just resolved
            if status in ("lost", "won"):
                trade_order = (
                    order
                    if order is not None and order.contract_id == contract_id
                    else None
                )
                self.log_trade(trade_order, poc, contract_id, status)

            # ---- report ----
            decided = self.wins + self.losses
            win_rate = self.wins / decided * 100 if decided else 0
            min_bankroll = self.min_bankroll  # [RECOVERY] deficit + next stake, peak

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
            print(f"   Segment: {seg_text}")  # [SEGMENT]
            if self.streak_line():  # [STREAKS]
                print(f"   {self.streak_line()}")
            print("==========================================")
            print(f"   Min bankroll: {min_bankroll:.2f} USD ")
            print(f"   Net P&L: {self.net_pl:+.2f} USD     [TGTPL {target_status}]")
            print("==========================================")
            self.inversion_report(meta, status, contract_id)  # [INVERT]
            print()

            self.stop_if_target_reached()
            self.stop_if_session_loss_reached()  # [STAKE]
        finally:
            # [FIX] always free the circuit once the result has been counted
            self.release()

        if USE_PROPOSALS and self.stake != old_stake:
            await self.refresh_proposals()

    # [DEMO RESET] -------------------------------------------------------
    async def reset_demo_and_resume(self):
        """Reset the exhausted demo balance, then let the bot trade as usual."""
        try:
            self.reset_streak += 1
            if self.reset_streak > DEMO_RESET_MAX_IN_A_ROW:
                print(
                    f"[DEMO RESET] {DEMO_RESET_MAX_IN_A_ROW} resets in a row without a "
                    "successful trade (stake may exceed the reset balance). Exiting."
                )
                sys.exit(1)
            new_balance = None
            for attempt in range(1, DEMO_RESET_ATTEMPTS + 1):
                try:
                    new_balance = await asyncio.to_thread(reset_demo_balance_blocking)
                    break
                except Exception as error:
                    print(
                        f"[DEMO RESET] attempt {attempt}/{DEMO_RESET_ATTEMPTS} "
                        f"failed: {str(error)}"
                    )
                    if attempt == DEMO_RESET_ATTEMPTS:
                        print("[DEMO RESET] could not reset the balance. Exiting.")
                        sys.exit(1)
                    await asyncio.sleep(2 * attempt)
            self.balance = new_balance  # None = unknown until the next buy reports it
            print("[DEMO RESET] done. Resuming trading.")
            self.release()
        finally:
            self.resetting = False

    def on_error(self, data):
        err = data["error"]
        print(f"\n[!] API error response: {err.get('message', err)}")
        if (
            err.get("message", err)
            == "Your account balance is insufficient to buy this contract."
        ):
            if ACCOUNT_TYPE == "demo":  # [DEMO RESET] reset instead of stopping
                if not self.resetting:
                    print("Demo balance exhausted. Resetting it and resuming...")
                    self.resetting = True
                    self.busy = True  # keep the circuit locked while resetting
                    self.order = None
                    asyncio.create_task(self.reset_demo_and_resume())
                return
            print("Account blown 💀. Exiting gracefully...")
            sys.exit(0)
        if data.get("req_id") == REQ_POC_QUERY:  # [TIMEOUT]
            order = self.order
            if order is not None and order.query_outstanding:
                order.query_outstanding = False
                order.query_failures += 1
                print(
                    f"[QUERY] attempt {order.query_attempts}/{QUERY_MAX_FAILURES} "
                    f"for contract {order.contract_id}: API error"
                )
            return
        # A failed buy must not leave the bot blocked forever.
        if data.get("req_id") == REQ_BUY and (
            self.order is None or self.order.contract_id is None
        ):
            self.release()

    # ------------------------------------------------------------ connection
    async def heartbeat(self):
        """App-level ping every 20s for the Deriv balancer."""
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
            and order.contract_id not in self.resolved  # [FIX]
        ):
            # A contract was open when we dropped: re-attach to its result.
            await self.subscribe_contract(order.contract_id)
        else:
            self.release()  # unknown fate of an in-flight buy; unblock trading

        await self.send({"ticks": SYMBOLS, "subscribe": 1, "req_id": REQ_TICKS})
        if USE_PROPOSALS:
            await self.refresh_proposals()

    async def read_loop(self):
        async for raw in self.ws:
            data = loads(raw)
            msg_type = data.get("msg_type")

            if msg_type == "tick":  # hot path first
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
        if PUBLISH_ENABLED:  # [PUBLISH] stays up across Deriv reconnects
            try:
                await websockets.serve(self.client_handler, PUBLISH_HOST, PUBLISH_PORT)
                print(
                    f"[PUBLISH] live feed on ws://{PUBLISH_HOST}:{PUBLISH_PORT} "
                    f"(token {'ON' if PUBLISH_TOKEN else 'OFF'})"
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
                    print(  # [SIGNAL]
                        f"SIGNAL=TICK | BASE_SIGNAL={BASE_SIGNAL} | "
                        f"BIAS_WINDOW={BIAS_WINDOW} | "
                        f"LOOKAHEAD={self.lookahead} (auto={AUTO_LOOKAHEAD}) | "
                        f"PROPOSALS={USE_PROPOSALS}"
                    )
                    print(  # [STAKE]
                        f"STAKE_MODE={STAKE_MODE} | PAYOUT_RATE={PAYOUT_RATE} | "
                        f"TARGET_PL={TARGET_PL} | MAX_STAKE={MAX_STAKE} | "
                        f"BOLD_MAX_SESSION_LOSS={BOLD_MAX_SESSION_LOSS}"
                    )
                    print(  # [SEGMENT]
                        f"SEGMENTS={SEGMENT_ENABLED} | "
                        f"SEGMENT_LIMIT={SEGMENT_LIMIT} | SEGMENT_KEEP={SEGMENT_KEEP}"
                    )
                    print(  # [TIMEOUT]
                        f"UNRESOLVED_TIMEOUT_TICKS={UNRESOLVED_TIMEOUT_TICKS} | "
                        f"STATUS_QUERY={STATUS_QUERY_ENABLED} "
                        f"(max failures {QUERY_MAX_FAILURES}) | "
                        f"ASSUME_LOSS_ON_TIMEOUT={ASSUME_LOSS_ON_TIMEOUT}"
                    )
                    print(  # [LOSSLOG]
                        f"LOSS_LOG={LOSS_LOG_ENABLED} | LOSS_LOG_FILE={LOSS_LOG_FILE} | "
                        f"WIN_LOG={WIN_LOG_ENABLED} | WIN_LOG_FILE={WIN_LOG_FILE}"
                    )
                    print(  # [INVERT] / [DIRECTION]
                        f"INVERSION_THRESHOLD={INVERSION_THRESHOLD:.0f}% (baseline, per direction) "
                        f"(invert PUT/CALL when the streak direction's virtual win "
                        f"rate <= that direction's active threshold)"
                    )
                    print(
                        f"FACTOR=dynamic {FACTOR_MIN:g}-{FACTOR_MAX:g}pp | "
                        f"TARGET={STREAK_TARGET_BASE:g}-{STREAK_TARGET_MAX:g} losses | "
                        f"STREAK_BREAK={STREAK_BREAK_START}/{STREAK_BREAK_EVERY} | "
                        f"BOUNDS=[{THRESHOLD_MIN}, {THRESHOLD_MAX}]"
                    )
                    print(  # [DIRECTION]
                        "DIRECTION_AWARE_INVERSION=ON | "
                        + " | ".join(
                            f"{d}: ACTIVE_THRESHOLD={_pct_text(self.inv[d].active_threshold)} "
                            f"LEDGER_EVENTS={len(self.inv[d].threshold_ledger)}"
                            for d in DIRECTIONS
                        )
                    )
                    print(
                        f"VIRTUAL_WIN_RATE_MODE=ALL | "
                        f"HYSTERESIS_GAP=dynamic {HYSTERESIS_GAP_MIN:g}-{HYSTERESIS_GAP_CAP:g}pp"
                    )
                    print(
                        f"LONG_LOSS_GUARD={'ON' if LONG_LOSS_GUARD_ENABLED else 'OFF'} | "
                        f"START_CLS={LONG_LOSS_GUARD_START} | "
                        f"MIN_SAMPLES={LONG_LOSS_GUARD_MIN_SAMPLES} | "
                        f"SUPPORT={LONG_LOSS_GUARD_SUPPORT_RATE * 100:.1f}% | "
                        f"MIN_EDGE={LONG_LOSS_GUARD_MIN_EDGE * 100:.1f}pp"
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
