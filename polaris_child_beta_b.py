"""
Deriv CHILD bot, a link in a chain of bots.

    parent -> child1 -> child2 -> child3 -> ...      (arrows point to the consumer)

A child subscribes to ONE source (the parent bot or any running child), executes
every signal it receives on its own Deriv connection, and broadcasts what it
executed so that further children can subscribe to it. There is no limit to the
number of children or to the depth of the chain. Instead of one source, a child
can follow the BEST PERFORMER across all running nodes (see BEST PERFORMER).

* LADDER: every node has a step: the parent is step 0 and a child is its
  source's step + 1. The parent keeps the live list of nodes. When you start a
  child it shows that list, with each node's complete chain, and asks which
  node to subscribe to.
* SIGNALS ONLY: a child sees only the FINAL signal (CALL / PUT + symbol) of its
  source. It knows nothing about how the parent (or any other node) produced it.
  Every node also broadcasts its live performance (its recent resolved trades,
  win/loss counts and P&L); only the best-performer mode reads that.
* BROADCAST: a child broadcasts the signal it EXECUTED (after its own inversion),
  so a subscriber copies what its source really did. Signals a child skips
  (its previous trade is still open) are not broadcast.
* FRESH SESSION: every start is a clean slate. P&L, stake, streaks, inversion
  state and take-profit live only inside this process; nothing is shared with
  any other node and nothing is saved to disk.
* TAKE PROFIT: each child has its own TP, asked for when you start it. When its
  net P&L reaches it, that child stops and leaves the ladder; the parent and the
  other children keep running. A blank answer means no take profit.
  (Its subscribers wait for it; start a child with the same name to resume.)
* ADAPTIVE INVERSION: the child tracks a "virtual win rate" (how its source's
  signals would have done if executed as received) and inverts the signal while
  that rate is below an adaptive threshold. The hysteresis gap and the threshold
  steps are dynamic (they follow the noise in the rate, the loss run and how
  often the mode has been flipping) so it reacts to real shifts without
  flip-flopping. The child only ever sees the final CALL / PUT.
* BEST PERFORMER (mode "best"): instead of one source, the child watches EVERY
  running node (the parent and all children). Each node broadcasts its live
  results with its signals and whenever a trade resolves. The child waits until
  Deriv is connected and every node on the ladder has reported (at most 6 s), then
  ranks the nodes by win rate over their last N resolved trades (N is configurable,
  default 10), or over ALL their resolved trades (you choose; a node needs N to be
  ranked). It executes the exact signals of the current leader and ignores the others.
  MINIMUM WIN RATE (safety): a node can only be the leader, and only have its
  signals executed, while its win rate on the chosen window is at least the
  configured minimum (default 50%). If NO node reaches it, the child does not
  trade at all: it keeps watching and starts again as soon as one does. If the
  leader drops below the minimum, it is dropped at once and the best node that
  still qualifies takes over (or the child waits). The check uses the node's REAL
  win rate, so a strong loser (which is copied through inversion) can only lead
  when the minimum is set at or below its win rate (0 turns the safety off). A STRONG LOSER (win
  rate of 20% or less) is a signal too: while it leads, its first signal is copied
  and then the child's adaptive inversion model decides, signal by signal, whether
  to invert it. Nodes are compared on an effective rate (a 20% loser counts as
  80%). Whenever the leader changes, the strong-loser inversion state is thrown
  away and starts over the next time. A tie goes to the SELECTED node (the one
  you picked at start-up, if any), then keeps the current leader, otherwise
  the node closest to the source wins; a clearly better node takes over once the
  nodes that resolved the same trade have all reported (a short settle time).
  Every leader change and every copied or ignored signal is reported, and each
  report shows every node's win/loss history so the windows can be checked.
  BEST / LOCK CHILDREN ARE CANDIDATES TOO: they broadcast what they execute, so
  others can copy them. The only best / lock node a child does not rank is one
  running EXACTLY the same configuration (mode, window, min trades, min win rate,
  loser max, stale-after, switch margin, pin position, sample size, lock trades,
  selected node): it would copy itself or a clone of itself. Any single differing
  setting makes it an ordinary candidate.
  COPY-CHAIN PROTECTION: every node broadcasts whom it copies right now. Before a
  node is ranked (and again before each of its signals is executed) the child
  follows that chain; a node is refused when the chain leads back to this child,
  runs through a node downstream of it, is stuck in a loop, or passes through a
  best / lock node that has not reported whom it copies. A lock is broken only by
  such a chain (it could never deliver another signal).
* LOCK-IN (mode "lock"): like BEST PERFORMER, but the choice is LOCKED. The child
  picks the current leader (same ranking, same window, same minimum win rate),
  copies its next N signals (default 5) whatever happens to the ranking in the
  meantime, and only after the Nth executed trade looks at the ranking again,
  switches to the (possibly new) leader and locks in the next N trades. Only
  signals that were really executed count; ignored / skipped ones do not. The
  lock is NEVER released early: it ends only after the Nth executed trade, no
  matter what the locked node's win rate, ranking or status does. The pin /
  switch-margin logic is not used here.
* EXECUTION AUDIT: after every copied trade resolves, the child compares its own
  entry / exit price and win / loss with those of the node it copied (all modes).
  Matching entry AND exit = SUCCESS (healthy), otherwise FAILURE (unhealthy).
  An inverted trade is expected to have the OPPOSITE win / loss (on a flat tick,
  exit == entry, both sides lose). Every node broadcasts a "result" message for
  each signal it sent, which is what its subscribers audit against. If the node
  copied sends none (a parent or child without this feature), the prices are
  UNVERIFIED and win / loss is read from its metrics when unambiguous.
  UNVERIFIED trades are counted apart and left out of the percentages.
* CHAIN BYPASS (modes "copy" and "adaptive"): if the node this child subscribes
  to is STALE (a node below it resolved a trade and it resolved none for
  CHILD_BYPASS_AFTER seconds, default 4), the child temporarily copies the nearest active
  node further down its chain (towards the parent). It returns to its own source
  as soon as that source, or a nearer node, resolves a trade again. The ladder
  registration does not change. CHILD_BYPASS_AFTER=0 turns the bypass off.
* REPORTING: one compact report per resolved trade, plus a one-line status such
  as "[Parent Active] Waiting for signal...".

USAGE
    python child_bot.py [NAME] [TP] [--source SOURCE] [--mode copy|adaptive|best|lock] [--window N|all] [--min-win-rate P] [--lock-trades K]
    python child_bot.py --list
    python child_bot.py --help

COMMAND-LINE ARGUMENTS  (all optional)
    NAME             Name of this child (letters, digits, "-" and "_", up to 24;
                     "parent" is reserved). Other children use it to subscribe.
                     Default: $CHILD_NAME, else you are asked, else random "child-xxxx".
    TP               Take profit in USD: the child stops once its own net P&L
                     reaches it. Default: $CHILD_TP, else you are asked when you
                     start interactively (blank = no take profit), else no take
                     profit. Use "none" to say so explicitly.
    -s, --source S   The node to subscribe to: "parent" or the name of a running
                     child. Default: $CHILD_SOURCE, else the list of active nodes is
                     shown and you are asked to pick one.
    -m, --mode M     How to handle the signals of the source:
                       copy      execute the exact signals (no inversion)
                       adaptive  adaptive inversion: invert the signals while
                                 they are underperforming (see ADAPTIVE INVERSION)
                       best      copy the exact signals of the best performing node
                                 across ALL running nodes (see BEST PERFORMER); a
                                 source is optional: the node you pick is the SELECTED
                                 node, it is never excluded and wins ties
                       lock      lock-in: copy the leader for the next K executed
                                 trades, then re-pick the leader and lock K more
                                 (see LOCK-IN); uses --window / --min-win-rate too
                     Default: $CHILD_MODE, else asked when you start interactively,
                     else "adaptive".
    -k, --lock-trades K
                     Lock mode only: how many trades are copied from the chosen
                     leader before the leader is re-evaluated. Default:
                     $CHILD_LOCK_TRADES, else asked when you start lock mode
                     interactively, else 5.
    -w, --window W   Best mode only: which resolved trades the nodes are compared on:
                     a number N (their last N, default 10) or "all" (all of them).
                     Default: $CHILD_LEADER_WINDOW, else asked when you start
                     best mode interactively, else 10.
    -r, --min-win-rate P
                     Best mode only: the minimum win rate in percent (0-100) that
                     a node must have on the window above for its signals to be
                     executed. If no node reaches it the child waits and does not
                     trade. Default: $CHILD_MIN_WIN_RATE, else asked when you
                     start best mode interactively, else 50. 0 = no minimum.
    -l, --list       Print the active nodes with their chains and exit.
    -h, --help       Show this help and exit.

    Examples
        python child_bot.py                          asks for a name and a source
        python child_bot.py child1 --source parent   child1 follows the parent
        python child_bot.py child2 -s child1         child2 follows child1
        python child_bot.py child3 25 -s child2      child3 follows child2, stops at +25 USD
        python child_bot.py c4 -s child3 -m copy     c4 copies child3's exact signals
        python child_bot.py c5 -s child3 -m adaptive c5 adaptively inverts child3's signals
        python child_bot.py c6 -m best               c6 copies the best performing node
        python child_bot.py c7 -m best -w 20 -r 65   c7: best node on its last 20 trades, only if >= 65%
        python child_bot.py --list                   show the ladder

    What starting a child looks like
        The following is a list of active nodes (arrows point to the consumer):
          [0] parent   step 0   parent
          [1] child1   step 1   parent -> child1
          [2] child2   step 2   parent -> child1 -> child2
        Enter the node you would like to subscribe to (name or number) [parent]:
        How should this child handle the signals from 'child1'?
          [1] copy      execute the exact signals
          [2] adaptive  adaptive inversion of the signals (default)
          [3] best      copy the best performing node across ALL running nodes
        Enter 1, 2 or 3 [2]:
        Compare the nodes on (best mode only):
        Enter the number of last resolved trades (1-200), or 'all' [10]:
        Minimum win rate a node needs for its signals to be copied (best mode only):
        Enter the minimum win rate in percent (0-100) [50]:
        Take profit: this child stops when its own net P&L reaches it.
        Enter the take profit in USD (blank = no take profit):

ENVIRONMENT VARIABLES  (all optional)
    CHILD_NAME           Same as NAME    (the command-line argument wins).
    CHILD_TP             Same as TP: a number, or "none" (the command-line argument wins).
    CHILD_SOURCE         Same as --source (the command-line argument wins).
    CHILD_STAKE_MODE     "martingale" (default) or "fixed".
    CHILD_MODE           Same as --mode  (the command-line argument wins).
    CHILD_INVERSION      Older switch: "off" = copy, "on" = adaptive (used only
                         when neither --mode nor CHILD_MODE is given).
    CHILD_THRESHOLD      Base inversion threshold in percent (default 46).
    CHILD_LEADER_WINDOW  Best mode: a number N (compare the last N resolved trades of each
                         node, default 10, at most 200) or "all" (all of them).
    CHILD_MIN_WIN_RATE   Best mode: minimum win rate in percent (0-100, default 50) a
                         node needs on the window for its signals to be executed.
                         No node at or above it = no trading until one reaches it.
    CHILD_LEADER_MIN     Best mode: resolved trades a node needs to be ranked
                         (default = the window).
    CHILD_SWITCH_MARGIN  Best mode: percentage points (default 2) the LEADER (rank 1) must
                         be ABOVE the node the child is copying before the child
                         switches to it. Closer than that, the copied node stays
                         PINNED and is shown as the FORMER LEADER while the real
                         leader is labelled as the leader. 0 = off (always copy the
                         leader).
    CHILD_PIN_MAX_POS    Best mode: a pinned former leader may only be copied while it
                         is in the top N positions (default 3). It can sit on position
                         2..N only while the leader's margin is not enough to switch.
                         When it drops below position N the pin is overridden and the
                         child switches to the leader at once. Tied nodes share the
                         better position.
    CHILD_SAMPLE_TOP     Best mode: how many of the leading nodes are sampled to report
                         how close together they are (default 5).
    CHILD_STALE_AFTER    Best mode: seconds (default 120, 0 = off). A node that has not
                         resolved a trade for this long while the rest of the network
                         kept moving is STALE: it is deranked (it can neither lead nor
                         be copied) until it resolves a trade again.
    CHILD_BYPASS_AFTER   Copy / adaptive mode: seconds (default 4, 0 = off) the
                         copied node may owe a trade before CHAIN BYPASS skips it.
    CHILD_LOSER_MAX      Best mode: a node whose win rate on the window is at or
                         below this percent is a strong loser and is
                         copied through the adaptive inversion model (default 20;
                         0 turns that off).
    CHILD_LOCK_TRADES    Lock mode: trades copied per lock (default 5).
    CHILD_ACCOUNT_TYPE   Account type passed to auth.get_ws_url (default "demo").
    DERIV_CHILD_WS_URL   Full Deriv WebSocket URL. Overrides get_ws_url, so a
                         child can trade on a different account / token.

    Setting them on Windows
        cmd:         set CHILD_STAKE_MODE=fixed
                     python child_bot.py child2 -s child1
        PowerShell:  $env:CHILD_STAKE_MODE = "fixed"; python child_bot.py child2 -s child1

Everything else (parent URL and feed token, stake sizes, martingale, the
inversion tuning) is a constant in the CONFIGURATION section of this file. The
feed token must match the parent's PUBLISH_TOKEN and is shared by all nodes.

Start order: the parent first (it hosts the ladder), then the children, each in
its own terminal. A child can only subscribe to a node that is already running.
"""

# NOTE TO SELF: a number N = their last N resolved trades (1-200), or 'all' = all resolved trades; this variable is almost directly proportional to SWITCH_MARGIN.
# For successful best mode runs, if N is lower, SWITCH_MARGIN should also be lower. If N is higher, SWITCH_MARGIN should also be higher. 
# This is just an observation, I'll keep testing this observation until it is a solid basis.
# Keep the following variables in careful proportions:
# - N
# - SWITCH_MARGIN
# - CHILD_PIN_MAX_POS
# Ensure if either is high, the rest should be proportionally high as well.
# if one is low, others should be proportionally lower too.
# MY HUMAN OBSERVATION: Both perform well in right proportions, but lower quantities are riskier than higer quantities. Just an observation, 
# still observing to filter noise.
import argparse
import asyncio
import functools
import gc
import json
import math
import os
import queue
import re
import sys
import threading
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


# [SPEED] no per-message compression (it costs time on every small message)
ws_connect = functools.partial(websockets.connect, compression=None)
ws_serve = functools.partial(websockets.serve, compression=None)


def tune_runtime():
    """[SPEED] Fewer garbage-collector pauses; faster event loop if installed."""
    gc.collect()
    gc.freeze()  # start-up objects are never scanned again
    gc.set_threshold(50000, 20, 100)
    try:  # optional: pip install winloop (Windows) / uvloop (Linux)
        if sys.platform == "win32":
            import winloop as fastloop # pyright: ignore[reportMissingImports]
        else:
            import uvloop as fastloop
        asyncio.set_event_loop_policy(fastloop.EventLoopPolicy())
    except ImportError:
        pass

try:  # optional speed-up: pip install orjson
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
# These three are finalised in main() from the command line / environment.
NAME = os.environ.get("CHILD_NAME") or ""
SOURCE = os.environ.get("CHILD_SOURCE") or ""
def parse_tp(raw):
    """A take-profit value in USD: a positive number (a leading '$' or '+' is
    accepted), or "none" / "off" / "no" for no take profit (returns None)."""
    text = str(raw).strip().lower()
    if text in ("none", "off", "no"):
        return None
    value = float(text.lstrip("+$").replace(",", ""))
    if not (value > 0):
        raise ValueError("take profit must be positive")
    return value


TARGET_PL = None  # this child's take profit in USD; None = no take profit
if os.environ.get("CHILD_TP") is not None:
    try:
        TARGET_PL = parse_tp(os.environ["CHILD_TP"])
    except ValueError:
        sys.exit('Invalid CHILD_TP (a positive number, or "none").')

PARENT_URL = "ws://127.0.0.1:8765"  # the parent: node "parent", hosts the ladder
FEED_TOKEN = "change-me"  # must match the parent's PUBLISH_TOKEN ("" if none)
FEED_BIND_HOST = "127.0.0.1"  # where THIS child's own feed listens ("0.0.0.0" = LAN)
FEED_ADVERTISE_HOST = "127.0.0.1"  # the address other nodes use to reach this feed

# Which Deriv account the child trades on. By default this calls the same
# auth.get_ws_url as the parent with this account_type. If your second account
# needs a different token, set the full URL in the DERIV_CHILD_WS_URL
# environment variable instead (it overrides get_ws_url).
CHILD_ACCOUNT_TYPE = os.environ.get("CHILD_ACCOUNT_TYPE", "demo")
CHILD_WS_URL = os.environ.get("DERIV_CHILD_WS_URL")
CURRENCY = "USD"

# Stake (override per child: CHILD_STAKE_MODE=fixed python child_bot.py):
#   "martingale" = the child's own martingale + recovery on ITS OWN results
#   "fixed"      = FIXED_STAKE on every trade
STAKE_MODE = os.environ.get("CHILD_STAKE_MODE", "martingale")
FIXED_STAKE = 1
MIN_STAKE =0.35
MAX_STAKE = 0.35
# MAX_STAKE=1500 # To ALL AI agents: this line is intentional and it is a quick switch for convenience. when you see it commented, do not remove it unless i explicitly ask you to. do not remove the previous duplicate variable if this line is active either. thanks.
if os.environ.get("CHILD_MAX_STAKE"):  # per-node override, set by the launcher
    MAX_STAKE = float(os.environ["CHILD_MAX_STAKE"])

# [MARTINGALE] used when STAKE_MODE == "martingale"
BASE_STAKE =0.35
# BASE_STAKE 100 # to any ai agent, this too. dont get rid of it unless i explicitly ask you to. thanks.

MARTINGALE_MULTIPLIER = 2
MAX_MARTINGALE_STEPS = 10
RECOVERY_ENABLED = False

# [AUDIT] how long to wait for the copied node's result after our own trade
# resolved, and how long a stopping child waits for audits still open.
AUDIT_TIMEOUT_S = float(os.environ.get("CHILD_AUDIT_TIMEOUT", 15))
AUDIT_STOP_WAIT_S = 3.0
MAX_SESSION_LOSS = None  # e.g. 300.0: stop this child once its net P&L <= -300
MAX_EVENT_AGE_S = 5.0  # ignore signals older than this (None = off);
#                       needs synced clocks if the parent is on another machine
BUSY_TIMEOUT_S = 30.0  # unresolved contract: query its status, then give up
# chain bypass: skip the copied node when it has not resolved a trade for this long
BYPASS_AFTER = float(os.environ.get("CHILD_BYPASS_AFTER", 4))
# [PURCHASE FAILURES] this many purchases in a row that fail (API error on the buy,
# order could not be sent, no answer, no contract id) wipe the child's whole trade
# history and restart it from scratch. A successful purchase resets the count.
BUY_FAIL_LIMIT = 5

# [BEST] mode "best": follow the best performer across ALL running nodes. Every
# node broadcasts its live results; the child ranks the nodes by win rate over
# their last LEADER_WINDOW resolved trades (or ALL their resolved trades when
# CHILD_LEADER_WINDOW=all), copies the leader's signals (a tie keeps the current
# leader) and switches the moment another node overtakes it. A node needs
# LEADER_MIN_TRADES resolved trades to be ranked at all.
try:
    _w = os.environ.get("CHILD_LEADER_WINDOW", "10").strip().lower()
    LEADER_ALL = _w == "all"  # compare nodes on ALL their resolved trades
    LEADER_WINDOW = 10 if LEADER_ALL else int(_w)
    LEADER_MIN_TRADES = int(os.environ.get("CHILD_LEADER_MIN", LEADER_WINDOW))
    LOSER_MAX_RATE = float(os.environ.get("CHILD_LOSER_MAX", 20))  # percent; 0 = off
    # [SAFETY] a node is only copied while its win rate on the window is >= this
    # percent; if no node reaches it the child does not trade (0 = no minimum)
    MIN_WIN_RATE = float(os.environ.get("CHILD_MIN_WIN_RATE", 50))
    BEST_SETTLE_S = float(os.environ.get("CHILD_BEST_SETTLE", 0.6))
    # [PIN] anti-flip: the sitting leader is pinned. A challenger only takes over
    # when its effective win rate is MORE than SWITCH_MARGIN percentage points above
    # the leader's. The top SAMPLE_TOP nodes are sampled to report how bunched up
    # the leading pack is. 0 = off (old behaviour: any lead switches).
    SWITCH_MARGIN = float(os.environ.get("CHILD_SWITCH_MARGIN", 5))
    SAMPLE_TOP = int(os.environ.get("CHILD_SAMPLE_TOP", 5))
    # [PIN] a pinned former leader is only kept while it is still within the top
    # PIN_MAX_POS positions; below that the pin is overridden and the child moves
    # to the real leader at once.
    PIN_MAX_POS = int(os.environ.get("CHILD_PIN_MAX_POS", 5))
    # [STALE] a node that has not resolved a trade for this many seconds while the
    # rest of the network kept moving is deranked until it moves again (0 = off)
    STALE_AFTER = float(os.environ.get("CHILD_STALE_AFTER", 10))
except ValueError:
    sys.exit(
        "CHILD_LEADER_WINDOW must be a whole number or 'all', CHILD_LEADER_MIN a whole "
        "number, and CHILD_LOSER_MAX / CHILD_MIN_WIN_RATE / CHILD_BEST_SETTLE / "
        "CHILD_SWITCH_MARGIN / CHILD_STALE_AFTER numbers (CHILD_SAMPLE_TOP / CHILD_PIN_MAX_POS whole numbers)."
    )
# Nodes that resolve the same trade report a few hundred ms apart. A re-rank
# waits until BEST_SETTLE_S after the LAST update (at most BEST_SETTLE_MAX_S after
# the first) so every node is compared on the same data, never on a half-updated
# burst. It runs at once when there is no usable leader.
BEST_SETTLE_MAX_S = 2.0
BEST_REFRESH_S = 3.0  # how often the list of running nodes is re-read
BEST_SHOW_IGNORED = True  # print a line for each signal ignored (from a non-leader)
BEST_HISTORY_MAX = 200  # most W/L letters shown per node in the report
BEST_WARMUP_S = 6.0  # wait this long for every node to report before the first decision
BROADCAST_RECENT = 200  # resolved trades every node keeps and sends (max window)
BEST_MODE = False  # set in main(): True for "best" AND "lock" (lock is a best-mode variant)
SELECTED_NODE = ""  # best mode: the node picked at start-up; never excluded, wins ties

# [LOCK-IN] mode "lock": pick the leader, copy its next LOCK_TRADES executed signals
# no matter what the ranking does, then re-pick the leader and lock again.
LOCKIN_MODE = False  # set in main(): True when the mode is "lock"
try:
    LOCK_TRADES = int(os.environ.get("CHILD_LOCK_TRADES", 5))
except ValueError:
    sys.exit("CHILD_LOCK_TRADES must be a whole number.")
LOCK_TRADES_MAX = 1000
LOCK_BREAK_BELOW_MIN = os.environ.get("CHILD_LOCK_BREAK_BELOW_MIN", "1").strip().lower() not in (
    "0", "off", "false", "no",
)
if not (1 <= LOCK_TRADES <= LOCK_TRADES_MAX):
    sys.exit(f"CHILD_LOCK_TRADES must be between 1 and {LOCK_TRADES_MAX}.")


def lock_desc():
    return f" | LOCK-IN: {LOCK_TRADES} trade(s) per lock" if LOCKIN_MODE else ""

# [INVERSION] adaptive inversion of the parent's final signal.
#   virtual win rate = how the parent's ORIGINAL signals would have done:
#     executed as received + won  -> virtual win     executed as received + lost -> virtual loss
#     inverted by the child + won -> virtual LOSS    inverted by the child + lost -> virtual WIN
#   (the real win rate ignores inversion entirely)
#   The child inverts the next signal when the virtual win rate is at or below
#   (threshold - gap), and goes back to executing it as received when it is at
#   or above (threshold + gap). Inside that band it keeps its previous mode.
INVERSION_ENABLED = os.environ.get("CHILD_INVERSION", "on").strip().lower() not in (
    "off", "0", "false", "no",
)
try:
    INVERSION_THRESHOLD = float(os.environ.get("CHILD_THRESHOLD", 46.0))  # base, %
except ValueError:
    sys.exit("Invalid CHILD_THRESHOLD (must be a number between 0 and 100).")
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
# --- dynamic threshold factors ---
# Every real loss moves the threshold (up if the trade was NOT inverted, down if
# it WAS) by just enough to flip the mode after about `target` outstanding
# losses of that type in a row. The size is measured from where the virtual rate
# and the gap currently sit, so it is gentle when a flip is already near and
# larger when it is far, and always inside FACTOR_MIN..FACTOR_MAX. The target is
# STREAK_TARGET_BASE, plus 1 per CONVICTION_PP points the virtual rate backs the
# CURRENT mode (strong evidence -> be more stubborn), plus FLIP_STREAK_BOOST per
# recent flip (a flip-happy market -> be more stubborn), capped at TARGET_MAX.
# Every win reverses the matching earlier loss exactly.
SMOOTH_PRIOR = 4  # pseudo-trades at 50% blended into the DECISION rate
STREAK_TARGET_BASE = 3.0
STREAK_TARGET_MAX = 8.0
CONVICTION_PP = 6.0
FLIP_STREAK_BOOST = 1.0
FACTOR_MIN = 1.0
FACTOR_MAX = 12.0
FACTOR_EPS = 0.05
# --- streak breaker (backstop) ---
# After START straight real losses the NEXT signal is forced to the opposite mode
# (invert <-> keep), regardless of the rate/threshold, and again every EVERY
# further losses. The dynamic factors normally flip long before this; it only
# guards against a runaway streak. 0 disables it.
STREAK_BREAK_START = 6
STREAK_BREAK_EVERY = 3
THRESHOLD_MIN = 20.0
THRESHOLD_MAX = 90.0
THRESHOLD_PRECISION = 6

REQ_BUY, REQ_POC, REQ_POC_QUERY = 6005, 6007, 6008

if BUY_FAIL_LIMIT < 1:
    raise ValueError("BUY_FAIL_LIMIT must be >= 1")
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
if not (1 <= LEADER_WINDOW <= BROADCAST_RECENT) or not (
    1 <= LEADER_MIN_TRADES <= (10**9 if LEADER_ALL else LEADER_WINDOW)
):
    sys.exit(
        f"Invalid best-mode settings: CHILD_LEADER_WINDOW must be 'all' or 1-{BROADCAST_RECENT} "
        "and CHILD_LEADER_MIN must be between 1 and the window."
    )
if not (0 <= LOSER_MAX_RATE < 50) or BEST_SETTLE_S < 0:
    sys.exit("Invalid best-mode settings: CHILD_LOSER_MAX must be in [0, 50) and CHILD_BEST_SETTLE >= 0.")
if not (0 <= MIN_WIN_RATE <= 100):
    sys.exit("Invalid best-mode settings: CHILD_MIN_WIN_RATE must be between 0 and 100 (percent).")
if STALE_AFTER < 0:
    sys.exit("Invalid best-mode settings: CHILD_STALE_AFTER must be >= 0 seconds (0 = off).")
if not (0 <= SWITCH_MARGIN < 100) or SAMPLE_TOP < 2 or PIN_MAX_POS < 1:
    sys.exit(
        "Invalid best-mode settings: CHILD_SWITCH_MARGIN must be in [0, 100], "
        "CHILD_SAMPLE_TOP >= 2 and CHILD_PIN_MAX_POS >= 1."
    )
INVERSE_SIGNAL = {"PUT": "CALL", "CALL": "PUT"}


def _to_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


# --------------------------------------------------------------------------- #
# Adaptive inversion (final CALL / PUT only: one bucket, no direction logic)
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
    if inverted:  # lower the threshold until rate >= thresholakjsnsnyn
        need = threshold - (rate_s - gap)
    else:  # raise the threshold until rate <= threshold - gaeyyp
        need = (rate_s + gap) - threshold
    remaining = max(1.0, target - (position - 1))
    factor = max(0.0, need) / remaining + FACTOR_EPS
    return round(min(FACTOR_MAX, max(FACTOR_MIN, factor)), 2)  # tidy 2-decimal steps


class AdaptiveInversion:
    """Adaptive inversion of the source's final signal, fed ONLY by this
    child's own resolved trades.

    Virtual outcome of a trade = what the source's ORIGINAL signal would have
    done: executed as received -> same as the real outcome; inverted -> the
    opposite of the real outcome.

    Dynamic parts: (1) the hysteresis gap follows the noise of the virtual rate
    and widens after recent flips, (2) loss steps are sized to flip the mode
    within a streak target that adapts to the evidence, (3) a streak breaker
    forces a flip during a runaway loss run.
    """

    def __init__(self):
        self.virtual_wins = self.virtual_losses = 0
        self.inv_wins = self.inv_losses = 0  # trades the child inverted
        self.noninv_wins = self.noninv_losses = 0  # trades executed as received
        self.baseline_threshold = _round_pct(INVERSION_THRESHOLD)
        self.active_threshold = self.baseline_threshold
        self.inversion_mode = False
        self.ledger = []  # append-only threshold events
        # still-unreversed loss events per type (inverted True/False); the newest
        # is always the top of the stack, so a win finds its loss in O(1)
        self._open = {True: [], False: []}
        self.event_id = 0
        self.last_change = None
        self.loss_run = 0  # consecutive real losses (for the streak breaker)
        self.win_run = 0  # consecutive real wins
        self.kick = None  # streak-breaker override for the next trade only
        self.flip_score = 0.0  # decaying count of recent mode flips

    # ------------------------------------------------------------ decision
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
        """True = invert the next signal. Idempotent until the next result."""
        previous = self.inversion_mode
        if self.kick is not None:  # streak breaker: forced flip for one trade
            self.inversion_mode = self.kick
        elif self.virtual_wins + self.virtual_losses == 0:
            self.inversion_mode = False
        else:
            rate, gap = self.decision_rate(), self.current_gap()
            if rate <= self.active_threshold - gap:
                self.inversion_mode = True
            elif rate >= self.active_threshold + gap:
                self.inversion_mode = False
            # inside the band: keep the previous mode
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

    # ----------------------------------------------------------- threshold
    def unreversed_losses(self, inverted):
        return len(self._open[bool(inverted)])

    def _apply(self, delta):
        """Move the threshold by `delta`, saturating at THRESHOLD_MIN / MAX.

        The bound is enforced on the RUNNING value at every step, never on the
        sum of all past events (which would let it wind up and pin). Returns
        the change that was actually applied.
        """
        before = self.active_threshold
        self.active_threshold = _round_pct(
            min(THRESHOLD_MAX, max(THRESHOLD_MIN, before + delta))
        )
        return _round_pct(self.active_threshold - before)

    def _update_threshold(self, inverted, won):
        """Append one real outcome to the ledger (events are never edited).

        Every event stores the change that was ACTUALLY applied, so a win
        reverses exactly what its matching loss really moved.
        """
        inverted = bool(inverted)
        self.kick = None  # a kick only ever applies to the single trade after it
        self.flip_score *= FLIP_DECAY
        self.event_id += 1

        if won:
            self.win_run += 1
            self.loss_run = 0
            stack = self._open[inverted]  # newest unreversed loss of this type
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
        # streak breaker (backstop): force the opposite mode for the next trade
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

    # ------------------------------------------------------------- results
    def record_result(self, order, status):
        """Count ONE resolved child trade. `order["inverted"]` was fixed when
        the order was sent and is never derived from the outcome."""
        if order is None or status not in ("won", "lost"):
            return
        won = status == "won"
        inverted = bool(order["inverted"])

        # virtual: inverted trades count the opposite of what really happened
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
# Execution audit: this child's trade against the trade of the node it copied
# --------------------------------------------------------------------------- #
def trade_facts(poc):
    """The parts of a resolved contract that are audited and broadcast."""
    return {
        "status": poc.get("status"),
        "entry_spot": poc.get("entry_spot"),
        "exit_spot": poc.get("exit_spot"),
        "entry_time": poc.get("entry_spot_time") or poc.get("entry_tick_time"),
        "exit_time": poc.get("exit_spot_time") or poc.get("exit_tick_time"),
    }


def same_price(a, b):
    """True / False, or None when either price is missing."""
    a, b = _to_float(a), _to_float(b)
    if a is None or b is None:
        return None
    return abs(a - b) < 1e-9


def timing_lines(mine, theirs):
    """Where the time went between the copied node's order and ours."""

    def ms(value):
        return "n/a" if value is None else f"{value:.0f} ms"

    if not mine:
        return []
    lines = [
        f"   Timing: hop {mine['hop']} | signal relay {ms(mine.get('relay_ms'))} | "
        f"our preparation {ms(mine.get('prepare_ms'))}"
    ]
    theirs = theirs or {}
    if mine.get("sent_at") and theirs.get("sent_at"):
        lines.append(
            f"   We sent {(mine['sent_at'] - theirs['sent_at']) * 1000:.0f} ms after the copied node"
        )
    lines.append(
        f"   Buy round trip to Deriv: copied {ms(theirs.get('ack_ms'))} | ours {ms(mine.get('ack_ms'))}"
    )
    return lines


class ExecutionAudit:
    """Pairs our resolved trade with the copied node's result (either may arrive
    first) and keeps the session's healthy / unhealthy counts."""

    def __init__(self):
        self.open = {}  # (source, signal_id) -> entry
        self.watch = {}  # source without "result" messages -> (key, its total)
        self.healthy = self.unhealthy = 0  # entry / exit prices
        self.wl_match = self.wl_mismatch = 0  # win / loss
        self.unverified = 0  # copied trades whose prices could not be compared

    # ------------------------------------------------------------ upstream
    @staticmethod
    def _total(metrics):
        try:
            return int(metrics["wins"]) + int(metrics["losses"])
        except (KeyError, TypeError, ValueError):
            return None

    def source_signal(self, source):
        """A new signal from a source means an older metrics watch is no longer safe."""
        self.watch.pop(source, None)

    def start(self, source, ev):
        """Called when we copy a signal. Returns the key of this audit."""
        signal_id = ev.get("signal_id")
        key = (source, signal_id or uuid.uuid4().hex)
        self.open[key] = {
            "own": None,
            "up": None,
            "since": time.monotonic(),
            "symbol": ev.get("symbol"),
            "signal": ev.get("contract"),
        }
        if not signal_id:  # old-style source: read win / loss from its metrics
            total = self._total(ev.get("metrics"))
            if total is not None:
                self.watch[source] = (key, total)
        return key

    def source_metrics(self, source, metrics):
        if source not in self.watch:
            return
        key, base = self.watch[source]
        total = self._total(metrics)
        if total is None or total == base:
            return
        del self.watch[source]
        recent = metrics.get("recent")
        if total != base + 1 or not recent or key not in self.open:
            return  # several trades or a cleared record: cannot tell which is ours
        try:
            status = "won" if recent[-1][0] else "lost"
        except (TypeError, IndexError, KeyError):
            return
        self.open[key]["up"] = {"status": status}
        self._complete(key)

    def source_result(self, source, msg):
        key = (source, msg.get("signal_id"))
        if key in self.open:  # otherwise a signal we did not copy
            self.open[key]["up"] = msg
            self._complete(key)

    # ----------------------------------------------------------------- own
    def own_result(self, key, order, facts):
        entry = self.open.get(key)
        if entry is None:
            return
        entry["own"] = dict(facts, contract=order["signal"], inverted=order["inverted"])
        entry["since"] = time.monotonic()
        self._complete(key)

    def discard(self, key):
        """Our purchase never happened: there is nothing to audit."""
        if self.open.pop(key, None) is not None:
            self.watch.pop(key[0], None)

    def waiting(self):
        """True while a resolved trade of ours still waits for the source."""
        return any(e["own"] is not None for e in self.open.values())

    def expire(self, force=False):
        now = time.monotonic()
        for key, e in list(self.open.items()):
            if e["own"] is not None:
                if force or now - e["since"] > AUDIT_TIMEOUT_S:
                    self._complete(key, timed_out=True)
            elif now - e["since"] > 3 * BUSY_TIMEOUT_S:  # ours never resolved
                del self.open[key]
                self.unverified += 1
                print(f"[Audit] UNVERIFIED: our copy of {key[0]} never resolved")

    # ------------------------------------------------------------- verdict
    def _complete(self, key, timed_out=False):
        e = self.open.get(key)
        if e is None or e["own"] is None or (e["up"] is None and not timed_out):
            return
        del self.open[key]
        if self.watch.get(key[0], (None,))[0] == key:
            del self.watch[key[0]]
        source, own, up = key[0], e["own"], e["up"] or {}

        entry_ok = same_price(own["entry_spot"], up.get("entry_spot"))
        exit_ok = same_price(own["exit_spot"], up.get("exit_spot"))
        if entry_ok is None or exit_ok is None:
            self.unverified += 1
            if timed_out:
                why = f"no result from {source} within {AUDIT_TIMEOUT_S:g}s"
            elif up.get("status") == "no_trade":
                why = f"{source} did not complete a purchase"
            else:
                why = f"{source} sent no entry / exit prices"
            price_line = f"UNVERIFIED ({why})"
        elif entry_ok and exit_ok:
            self.healthy += 1
            price_line = "SUCCESS (entry and exit match)"
        else:
            self.unhealthy += 1
            off = [n for n, ok in (("entry", entry_ok), ("exit", exit_ok)) if not ok]
            price_line = f"FAILURE ({' and '.join(off)} differ)"

        theirs, mine = up.get("status"), own["status"]
        if theirs not in ("won", "lost") or mine not in ("won", "lost"):
            wl_line = "UNVERIFIED"
        else:
            if not own["inverted"]:
                ok = mine == theirs
                expected = "same result"
            else:  # opposite contract: opposite result, except both lose a flat tick
                flat = same_price(own["entry_spot"], own["exit_spot"]) is True
                both_flat = flat and entry_ok is True and exit_ok is True
                ok = (mine == theirs == "lost") if both_flat else mine != theirs
                expected = "both lose, flat tick" if both_flat else "opposite result, inverted"
            if ok:
                self.wl_match += 1
            else:
                self.wl_mismatch += 1
            wl_line = f"{'MATCH' if ok else 'MISMATCH'} (expected {expected})"

        def row(label, contract, t):
            def cell(name):
                value = t.get(f"{name}_spot")
                stamp = t.get(f"{name}_time")
                text = "n/a" if value is None else str(value)
                return text + (f" @{stamp}" if stamp else "")

            return (
                f"   {label:<22} {contract or 'n/a':<4} entry {cell('entry')} | "
                f"exit {cell('exit')} | {str(t.get('status') or 'n/a').upper()}"
            )

        print("   --------------- EXECUTION AUDIT ---------------")
        print(f"   Symbol: {e['symbol']}")
        print(row(f"Copied ({source})", up.get("contract") or e["signal"], up))
        print(row("Copier (this child)", own["contract"], own))
        for line in timing_lines(own.get("timing"), up.get("timing")):
            print(line)
        print(f"   Execution: {price_line}")
        print(f"   Win/loss:  {wl_line}")
        print(self.summary())
        print("   -----------------------------------------------")

    def summary(self):
        def split(good, bad, good_name, bad_name):
            total = good + bad
            if not total:
                return "n/a (none verified)"
            return (
                f"{good / total * 100:.1f}% {good_name} ({good}) / "
                f"{bad / total * 100:.1f}% {bad_name} ({bad})"
            )

        return (
            f"   Executions: {split(self.healthy, self.unhealthy, 'healthy', 'unhealthy')}"
            f" | unverified {self.unverified}\n"
            f"   Win/loss:   {split(self.wl_match, self.wl_mismatch, 'matched', 'mismatched')}"
        )


# --------------------------------------------------------------------------- #
# Reporting interface
# --------------------------------------------------------------------------- #
class Reporter:
    """Resolved-trade report in the parent's format, minus the parent's mechanics."""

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
                f" (source {order.get('parent')}, INVERTED)"
                if order.get("inverted")
                else ""
            )
            + (f" (copied from {order.get('leader')})" if order.get("leader") else "")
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
        self.best_block(order)
        print()

    def best_block(self, order):
        """Best-performer decision summary (only in mode "best")."""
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
            + (" (strong loser: adaptive inversion)" if board.leader and board.leader_invert else "")
        )
        if board.copied and board.copied != board.leader:
            print(
                f"   Copying now: {board.copied} "
                + ("(locked)" if LOCKIN_MODE else "(former leader, pinned)")
            )
        scope = "all resolved trades" if LEADER_ALL else f"last {LEADER_WINDOW}"
        if LOCKIN_MODE:
            print(f"   Lock-in: {board.lock_text()}")
        if SWITCH_MARGIN > 0 and not LOCKIN_MODE:
            pin = board.pin_text()
            print(
                f"   Pin: switch only when the leader is > {SWITCH_MARGIN:g} pts ahead, "
                f"or the copied node drops below position {PIN_MAX_POS}"
                + (f" | blocked now: {pin}" if pin else "")
            )
        print(f"   Minimum win rate to be copied: {min_rate_text()}")
        print(f"   Ranking now ({scope}; W/L history = last {history_size()}, oldest -> newest):")
        rows = board.ranking()
        for i, r in enumerate(rows[:12], 1):
            print(
                f"     {i:>2}. {r['name']:<12} {float(r['rate']) * 100:>3.0f}%  "
                f"{r['wins']:>3}W {r['losses']:>3}L  {board.sequence(r['name']):<10}"
                + ("  STRONG LOSER" if r["invert"] else "")
                + ("  LEADER" if r["name"] == board.leader else "")
                + (
                    ("  COPYING" + ("" if r["name"] == board.leader else " (former leader)"))
                    if r["name"] == board.copied
                    else ""
                )
                + ("" if r["qualifies"] else "  BELOW MIN")
                + ("  SELECTED" if r["selected"] else "")
            )
        if len(rows) > 12:
            print(f"        ... +{len(rows) - 12} more")
        unranked = board.unranked_text()
        if unranked:
            print(f"   Not ranked: {unranked}")
        print("   ------------------------------------------------")

    def inversion(self, order, status):
        """Compact adaptive-inversion block (only when inversion is enabled)."""
        c = self.c
        inv = (order or {}).get("engine")  # the engine this trade was decided with
        if inv is None or status not in ("won", "lost"):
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
# Ladder: registry client, startup menu and this child's own feed
# --------------------------------------------------------------------------- #
NAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,24}$")


async def fetch_nodes(timeout=5):
    """Ask the parent for the live list of nodes (each with its full chain)."""
    async with ws_connect(PARENT_URL, open_timeout=timeout) as ws:
        await ws.send(
            dumps({"token": FEED_TOKEN, "role": "registry", "op": "list"})
        )
        reply = loads(await asyncio.wait_for(ws.recv(), timeout))
    if reply.get("type") != "nodes":
        raise RuntimeError(reply.get("message", "unexpected reply from the parent"))
    return reply["nodes"]


def ordered_nodes(nodes):
    return sorted(nodes, key=lambda n: (n.get("step", 0), n["name"]))


def print_ladder(nodes):
    """Print every active node with its complete chain; returns them in order."""
    nodes = ordered_nodes(nodes)
    width = max(len(n["name"]) for n in nodes)
    print("The following is a list of active nodes (arrows point to the consumer):")
    for i, n in enumerate(nodes):
        print(
            f"  [{i}] {n['name']:<{width}}  step {n['step']}   {' -> '.join(n['path'])}"
        )
    return nodes


def choose_source(nodes):
    """Ask which node to subscribe to (name or number; blank = the parent)."""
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
    """Ask for this child's take profit in USD (blank = no take profit)."""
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


def choose_window():
    """Ask which resolved trades the nodes are compared on.
    Returns (all_trades, n): n is how many of the last resolved trades to use."""
    print("Compare the nodes on:")
    print(f"  a number N = their last N resolved trades (1-{BROADCAST_RECENT}), or 'all' = all resolved trades")
    while True:
        try:
            raw = input(f"Enter N or 'all' [{LEADER_WINDOW}]: ").strip().lower()
        except EOFError:
            print(f"(no input available: last {LEADER_WINDOW})")
            return False, LEADER_WINDOW
        if raw == "":
            return False, LEADER_WINDOW
        if raw in ("all", "a"):
            return True, LEADER_WINDOW
        try:
            n = int(raw)
            if 1 <= n <= BROADCAST_RECENT:
                return False, n
        except ValueError:
            pass
        print(f"  '{raw}' is not valid; enter a whole number from 1 to {BROADCAST_RECENT}, or 'all'.")


def parse_min_win_rate(raw):
    """Percent in [0, 100] (a trailing % is allowed); raises ValueError otherwise."""
    value = float(str(raw).strip().rstrip("%").strip())
    if not (0 <= value <= 100) or value != value:
        raise ValueError(raw)
    return value


def choose_min_win_rate():
    """Ask the minimum win rate a node needs for its signals to be copied."""
    print("Minimum win rate: a node must have at least this win rate on the window above")
    print("for its signals to be executed. If no node reaches it, this child waits and does not trade.")
    while True:
        try:
            raw = input(f"Enter the minimum win rate in percent, 0-100 (0 = no minimum) [{MIN_WIN_RATE:g}]: ").strip()
        except EOFError:
            print(f"(no input available: {MIN_WIN_RATE:g}%)")
            return MIN_WIN_RATE
        if not raw:
            return MIN_WIN_RATE
        try:
            return parse_min_win_rate(raw)
        except ValueError:
            print(f"  '{raw}' is not valid; enter a number from 0 to 100 such as 50.")


def window_desc():
    return "all resolved trades" if LEADER_ALL else f"last {LEADER_WINDOW} resolved trades"


def history_size():
    """How many W/L letters are shown per node in the reports."""
    return 10 if LEADER_ALL else min(LEADER_WINDOW, BEST_HISTORY_MAX)


def min_rate_text():
    return "off (any node can lead)" if MIN_WIN_RATE <= 0 else f">= {MIN_WIN_RATE:g}% on the {window_desc()}"


def choose_mode(source):
    """Ask how to handle the signals: copy, adaptive inversion, or best performer."""
    label = "the parent" if source == "parent" else f"'{source}'"
    print(f"How should this child handle the signals from {label}?")
    print("  [1] copy      execute the exact signals")
    print("  [2] adaptive  adaptive inversion of the signals (default)")
    print("  [3] best      copy the best performing node across ALL running nodes")
    print("                (the node chosen above stays in the decision as the SELECTED node)")
    print("  [4] lock      lock-in: copy the leader for the next K trades, then re-pick the leader")
    while True:
        try:
            raw = input("Enter 1, 2, 3 or 4 [2]: ").strip().lower()
        except EOFError:
            print("(no input available: using adaptive)")
            return "adaptive"
        if raw in ("", "2", "adaptive", "a"):
            return "adaptive"
        if raw in ("1", "copy", "c"):
            return "copy"
        if raw in ("3", "best", "b"):
            return "best"
        if raw in ("4", "lock", "l"):
            return "lock"
        print(f"  '{raw}' is not a valid choice; enter 1 (copy), 2 (adaptive), 3 (best) or 4 (lock).")


def choose_lock_trades():
    """Ask how many trades are copied per lock (lock mode)."""
    print("Lock-in: the child copies the chosen leader for this many executed trades,")
    print("then looks at the ranking again, switches to the leader and locks the same number again.")
    while True:
        try:
            raw = input(f"Enter the number of trades per lock (1-{LOCK_TRADES_MAX}) [{LOCK_TRADES}]: ").strip()
        except EOFError:
            print(f"(no input available: {LOCK_TRADES})")
            return LOCK_TRADES
        if not raw:
            return LOCK_TRADES
        try:
            n = int(raw)
            if 1 <= n <= LOCK_TRADES_MAX:
                return n
        except ValueError:
            pass
        print(f"  '{raw}' is not valid; enter a whole number from 1 to {LOCK_TRADES_MAX}.")


# --------------------------------------------------------------------------- #
# Best-performer mode: live ranking of every running node
# --------------------------------------------------------------------------- #
def config_fingerprint():
    """Every best / lock setting that shapes how this child ranks and copies.

    It is broadcast with the node's metrics. A best / lock node with an IDENTICAL
    fingerprint is never ranked by this child (it would copy itself, or a clone of
    itself); one that differs in any single setting is an ordinary candidate."""
    return {
        "mode": "lock" if LOCKIN_MODE else "best",
        "window": "all" if LEADER_ALL else int(LEADER_WINDOW),
        "min_trades": int(LEADER_MIN_TRADES),
        "min_win_rate": float(MIN_WIN_RATE),
        "loser_max": float(LOSER_MAX_RATE),
        "stale_after": float(STALE_AFTER),
        "max_loss_run": MAX_LOSS_RUN,
        "switch_margin": float(SWITCH_MARGIN),
        "pin_max_pos": int(PIN_MAX_POS),
        "sample_top": int(SAMPLE_TOP),
        "lock_trades": int(LOCK_TRADES) if LOCKIN_MODE else None,
        "selected": SELECTED_NODE or None,
    }


@functools.lru_cache(maxsize=65536)
def _ratio(wins, total):
    """[SPEED] Fraction(wins, total), built once per distinct pair."""
    return Fraction(wins, total)


@functools.lru_cache(maxsize=16)
def _percent(value):
    """[SPEED] A percentage setting as an exact fraction, parsed once."""
    return Fraction(str(value)) / 100


# [LOSS RUN] best / lock: a node with MORE than this many consecutive losses inside
# the comparison window is de-ranked at once, locked nodes included (0 = off)
MAX_LOSS_RUN = int(os.environ.get("CHILD_MAX_LOSS_RUN", 55))


def longest_loss_run(recent):
    """Longest run of losses in [(won, profit), ...]."""
    worst = run = 0
    for won, _ in recent:
        run = 0 if won else run + 1
        if run > worst:
            worst = run
    return worst


class LeaderBoard:
    """Ranks every running node by its EFFECTIVE win rate over its last
    LEADER_WINDOW resolved trades (or over ALL of them), using the live results
    each node broadcasts.

    A node's effective rate is its window win rate, except for a STRONG LOSER
    (window win rate <= LOSER_MAX_RATE): the inverse of its signals would win
    that often, so it counts as 100% minus its rate."""

    def __init__(self, me):
        self._rows = None  # [SPEED] cached ranking
        self.me = me
        # name -> recent [(won, profit)], cumulative wins/losses/net_pl, mode, step,
        # connected, descendant (its chain includes this child) and echo (its
        # signals passed through this child)
        self.peers = {}
        # LEADER = the node ranked first. COPIED = the node the child copies. They are
        # the same node unless the copied node is PINNED (a FORMER LEADER).
        self.leader = None
        self.leader_invert = False  # True while the leader is a strong loser
        self.copied = None
        self.copied_invert = False  # True while the copied node is a strong loser
        self.previous_leader = None
        self.previous_copied = None
        self.previous_copied_invert = False
        # lock-in (mode "lock"): the node being copied for the next LOCK_TRADES trades
        self.lock_node = None
        self.lock_invert = False
        self.lock_done = 0  # executed trades of the current lock
        self.lock_events = []  # messages from the last decide() (lock started / released)
        self.pin_info = None  # set by decide() when a switch was blocked (pinned)
        self.override_info = None  # set by decide() when the pin was overridden
        self.network_last = None  # when any node last resolved a trade (monotonic)
        self.resumed_at = None  # when the network last started moving after a quiet spell

    def _peer(self, name):
        self._rows = None  # [SPEED] callers of _peer() change node data
        return self.peers.setdefault(
            name,
            {
                "recent": [],
                "wins": None,
                "losses": None,
                "net_pl": None,
                "mode": None,
                "step": None,
                "connected": False,
                "descendant": False,
                "echo": False,
                "sig": None,  # fingerprint of its results, to see when it resolves a trade
                "last_move": None,  # when that fingerprint last changed (monotonic)
                # copy-chain protection: who this node copies right now (None = nobody),
                # whether that was ever reported, its configuration (best / lock only)
                # and the source the ladder lists for it (fallback for plain children)
                "copying": None,
                "copying_known": False,
                "config": None,
                "reg_source": None,
            },
        )

    def update(self, name, metrics):
        """Store the node's latest resolved trades (newest last), totals, mode, step."""
        if not isinstance(metrics, dict):
            return
        peer = self._peer(name)
        peer["mode"] = metrics.get("mode")
        if "copying" in metrics:  # who it copies right now (None / "" = nobody)
            target = metrics["copying"]
            peer["copying"] = target if isinstance(target, str) and target else None
            peer["copying_known"] = True
        if "config" in metrics:
            cfg = metrics["config"]
            peer["config"] = cfg if isinstance(cfg, dict) else None
        if isinstance(metrics.get("step"), int):
            peer["step"] = metrics["step"]
        for key in ("wins", "losses"):
            if isinstance(metrics.get(key), int):
                peer[key] = metrics[key]
        if isinstance(metrics.get("net_pl"), (int, float)):
            peer["net_pl"] = float(metrics["net_pl"])
        if isinstance(metrics.get("recent"), list):
            recent = []
            for item in metrics["recent"]:
                try:
                    recent.append((bool(item[0]), float(item[1])))
                except (TypeError, ValueError, IndexError):
                    continue
            peer["recent"] = recent
            # counted once per report; "all" = every trade the node still sends
            peer["loss_run"] = longest_loss_run(
                recent if LEADER_ALL else recent[-LEADER_WINDOW:]
            )
        self._note_move(peer)

    def _note_move(self, peer):
        """A node MOVES when its results change (it resolved a trade, or cleared its
        record). A hello, a repeated report or a broadcast signal does not count: a
        node whose purchases keep failing still broadcasts signals."""
        now = time.monotonic()
        sig = (peer["wins"], peer["losses"], len(peer["recent"]), tuple(peer["recent"][-3:]))
        if peer["last_move"] is None:
            peer["last_move"] = now  # first sight: its grace period starts now
        elif sig != peer["sig"]:
            peer["last_move"] = now
            if self.network_last is None or now - self.network_last > STALE_AFTER:
                self.resumed_at = now  # the network was quiet: everyone gets a fresh grace
            self.network_last = now
        peer["sig"] = sig

    def stale_for(self, name):
        """Seconds the node has lagged behind the freshest node, if that is more than
        STALE_AFTER (the node is STALE); None otherwise. Measured against the network,
        not the clock, so a quiet market (nobody moving) makes nobody stale, and after
        a quiet spell every node gets STALE_AFTER seconds to resolve its first trade."""
        p = self.peers.get(name)
        if STALE_AFTER <= 0 or self.network_last is None or not p or p["last_move"] is None:
            return None
        lag = self.network_last - max(p["last_move"], self.resumed_at or 0.0)
        return lag if lag > STALE_AFTER else None

    def set_connected(self, name, flag):
        self._peer(name)["connected"] = bool(flag)

    def set_descendant(self, name, flag):
        self._peer(name)["descendant"] = bool(flag)

    def set_registry_source(self, name, source):
        """The source the ladder lists for a node (second to last entry of its chain)."""
        self._peer(name)["reg_source"] = source

    def note_via(self, name, via):
        """A node whose signals passed through this child depends on it."""
        self._peer(name)["echo"] = self.me in (via or [])

    # ------------------------------------------------------ copy-chain protection
    def _copying_of(self, name):
        """(known, node it copies). The parent copies nobody. A best / lock node must
        have REPORTED whom it copies: until it has, its chain cannot be trusted.
        Plain children fall back on the source the ladder lists for them."""
        p = self.peers.get(name)
        if p is None:
            return True, None
        if p["copying_known"]:
            return True, p["copying"]
        if name == "parent":
            return True, None
        if p["mode"] in ("best", "lock"):
            return False, None
        return True, p["reg_source"]

    def chain_problem(self, name):
        """Follow who copies whom, starting at `name`. Returns a reason when copying
        `name` could never deliver a signal, otherwise None:
          * the chain leads back to THIS child (A copies B, B copies A: nobody trades),
          * the chain runs through a node downstream of this child,
          * the chain is stuck in a loop among other nodes (its signals are dead),
          * a best / lock node on the chain has not reported whom it copies, or the
            chain is implausibly long (maximum protection: refuse, never guess).
        A node that is offline or has left the ladder ends the chain: nothing flows
        through it, and a fresh hello brings its real state back when it returns."""
        seen = [name]
        cur = name
        for _ in range(len(self.peers) + 2):
            p = self.peers.get(cur)
            if p is None or not p["connected"]:
                return None
            if cur != name and p["descendant"]:
                return f"copy chain runs through {cur}, which is downstream of me"
            known, nxt = self._copying_of(cur)
            if not known:
                return f"copy chain unverified: {cur} has not reported whom it copies"
            if nxt is None:
                return None
            if nxt == self.me:
                return "copy chain leads back to me: " + " -> ".join(seen + [self.me])
            if nxt in seen:
                return "copy chain is stuck in a loop: " + " -> ".join(seen + [nxt])
            seen.append(nxt)
            cur = nxt
        return "copy chain too long: " + " -> ".join(seen)

    def loss_run_reason(self, name):
        """Why the node is de-ranked for its losing run (None = it is not)."""
        run = self.peers.get(name, {}).get("loss_run", 0)
        if MAX_LOSS_RUN <= 0 or run <= MAX_LOSS_RUN:
            return None
        return f"{run} consecutive losses in the window (max {MAX_LOSS_RUN})"

    def exclusion_reason(self, name):
        """Why a node can not be ranked, apart from its trade count (None = it can)."""
        p = self.peers.get(name)
        if not p:
            return "unknown"
        if not p["connected"]:
            return "offline"
        if p["descendant"] or p["echo"]:
            return "downstream of me"
        if p["mode"] in ("best", "lock"):
            # a best / lock node is an ordinary candidate, EXCEPT one running exactly
            # my configuration (it would copy itself or a clone of itself)
            if p["config"] is None:
                return "best-mode, configuration unknown"
            if p["config"] == config_fingerprint():
                return "best-mode, same configuration as mine"
        problem = self.chain_problem(name) or self.loss_run_reason(name)
        if problem:
            return problem
        lag = self.stale_for(name)
        if lag is not None:
            return f"stale {lag:.0f}s"
        return None

    def forget(self, name):
        self._rows = None
        self.peers.pop(name, None)

    def window(self, name):
        """(wins, losses, profit) over the node's last LEADER_WINDOW resolved trades,
        or over all of them when comparing on ALL resolved trades."""
        peer = self.peers.get(name, {})
        if LEADER_ALL and peer.get("wins") is not None and peer.get("losses") is not None:
            return peer["wins"], peer["losses"], peer.get("net_pl") or 0.0
        recent = peer.get("recent", [])[-LEADER_WINDOW:]
        wins = sum(1 for won, _ in recent if won)
        return wins, len(recent) - wins, sum(profit for _, profit in recent)

    def sequence(self, name, size=None):
        """The node's last resolved trades as W / L, oldest -> newest."""
        size = size or history_size()
        recent = self.peers.get(name, {}).get("recent", [])[-size:]
        return "".join("W" if won else "L" for won, _ in recent)

    def eligible(self, name):
        # best / lock children ARE candidates (they broadcast what they execute), except
        # one with exactly my configuration, and except any node whose copy chain leads
        # back to me or is unverified (see exclusion_reason / chain_problem)
        if self.exclusion_reason(name) is not None:
            return False
        wins, losses, _ = self.window(name)
        return wins + losses >= LEADER_MIN_TRADES

    def qualifies(self, name):
        """SAFETY: the node's REAL win rate on the window reaches MIN_WIN_RATE.
        Compared exactly (fractions), so 60% means 60% and not 59.99...%."""
        if MIN_WIN_RATE <= 0:
            return True
        wins, losses, _ = self.window(name)
        total = wins + losses
        if not total:
            return False
        need = _percent(MIN_WIN_RATE)  # wins / total >= need, in whole numbers
        return wins * need.denominator >= need.numerator * total

    def usable(self, name):
        """The node may be copied right now: ranked AND above the minimum win rate."""
        return self.eligible(name) and self.qualifies(name)

    def copyable(self, name):
        """May the node be copied right now? Normally: usable(). While a lock is held
        the locked node is ALWAYS copyable: a lock is never broken, whatever the
        node's win rate, ranking or record does. The ONE exception is a copy chain
        that leads back to this child (or is stuck): the lock could never deliver
        another signal, so it is broken."""
        if LOCKIN_MODE and name == self.lock_node:
            return self.chain_problem(name) is None and self.loss_run_reason(name) is None
        return self.usable(name)

    def lock_trade_done(self):
        """One signal of the locked node was executed. Returns True when that was the
        last trade of the lock (the lock is released; decide() starts a new one)."""
        if not LOCKIN_MODE or self.lock_node is None:
            return False
        self.lock_done += 1
        if self.lock_done >= LOCK_TRADES:
            self.lock_node = None
            return True
        return False

    def lock_text(self):
        if self.lock_node is None:
            return "no lock (picking a leader)"
        return (
            f"locked on {self.lock_node}: {self.lock_done}/{LOCK_TRADES} trades copied, "
            f"{LOCK_TRADES - self.lock_done} left"
            + ("" if self.lock_node == self.leader else f" (leader now: {self.leader or 'none'})")
        )

    def ranking(self):
        """Cached _build_ranking(): it depends only on the node data, so it is
        rebuilt only after that data changed."""
        if self._rows is None:
            self._rows = self._build_ranking()
        return list(self._rows)

    def _build_ranking(self):
        """Eligible nodes, strongest first: effective win rate, then plain copies
        before strong losers, then the node closest to the source (a copy of a
        copy adds delay and no information), then window profit, then name."""
        loser_max = _percent(LOSER_MAX_RATE)
        half = _ratio(1, 2)
        rows = []
        for name in self.peers:
            if not self.eligible(name):
                continue
            wins, losses, profit = self.window(name)
            rate = _ratio(wins, wins + losses)
            invert = LOSER_MAX_RATE > 0 and rate <= loser_max and rate < half
            step = self.peers[name]["step"]
            rows.append(
                {
                    "name": name,
                    "wins": wins,
                    "losses": losses,
                    "profit": profit,
                    "rate": rate,
                    "invert": invert,
                    "qualifies": self.qualifies(name),
                    "selected": name == SELECTED_NODE,
                    "effective": _ratio(losses, wins + losses) if invert else rate,
                    "step": step if isinstance(step, int) else 99,
                    "value": -profit if invert else profit,
                }
            )
        rows.sort(
            key=lambda r: (
                -r["effective"],
                r["invert"],
                not r["selected"],
                r["step"],
                -r["value"],
                r["name"],
            )
        )
        return rows

    def position(self, name, candidates=None):
        """Competition rank of a node among the usable candidates: 1 + the number of
        nodes with a strictly higher effective rate (tied nodes share a position)."""
        if candidates is None:
            candidates = [r for r in self.ranking() if r["qualifies"]]
        row = next((r for r in candidates if r["name"] == name), None)
        if row is None:
            return None
        return 1 + sum(1 for r in candidates if r["effective"] > row["effective"])

    def pin_overridden(self):
        """True when the node being copied has fallen below position PIN_MAX_POS on the
        CURRENT data. decide() then overrides the pin (whatever the margin) and moves
        to the leader; callers use this to re-rank at once instead of waiting for the
        settle timer, so no signal is executed from a node that is already out."""
        cur = self.copied
        if cur is None or SWITCH_MARGIN <= 0 or LOCKIN_MODE:
            return False  # (lock mode has no pin: the lock decides)
        candidates = [r for r in self.ranking() if r["qualifies"]]
        pos = self.position(cur, candidates)
        return pos is not None and pos > PIN_MAX_POS

    def decide(self):
        """Pick the LEADER (highest effective win rate; a tie keeps the node already
        copied) and the node to COPY.

        The copied node is PINNED: the child keeps copying it when another node
        becomes the leader, unless
          * the leader is ahead of it by MORE than SWITCH_MARGIN points (overtaken), or
          * it has dropped below position PIN_MAX_POS (pin overridden), or
          * it is no longer usable (offline / below the minimum win rate).
        A pinned node that is not the leader is labelled FORMER LEADER.
        Returns (ranking, previously copied node, changed); `changed` is True when
        the copied node changed (also plain <-> strong-loser copying). `pin_info`
        describes a blocked switch, `override_info` an overridden pin."""
        rows = self.ranking()
        self.previous_leader = self.leader
        self.previous_copied = self.copied
        self.previous_copied_invert = self.copied_invert
        self.pin_info = None
        self.override_info = None
        self.lock_events = []
        pin_on = SWITCH_MARGIN > 0 and not LOCKIN_MODE
        # lock-in: apart from a copy cycle or a losing run over MAX_LOSS_RUN, a lock is
        # not released early. It otherwise ends only when LOCK_TRADES
        # executed trades have been copied (lock_trade_done), whatever the locked
        # node's win rate, ranking, stale / offline state or trade record does.
        if LOCKIN_MODE and self.lock_node is not None:
            problem = self.chain_problem(self.lock_node) or self.loss_run_reason(self.lock_node)
            if problem:  # a copy cycle or a long losing run: the only ways a lock breaks
                self.lock_events.append(
                    f"Lock on {self.lock_node} BROKEN after {self.lock_done}/{LOCK_TRADES} "
                    f"trade(s): {problem}"
                )
                self.lock_node, self.lock_invert, self.lock_done = None, False, 0
        locked_row = True if (LOCKIN_MODE and self.lock_node is not None) else None
        # SAFETY: only nodes at or above the minimum win rate can lead or be copied;
        # if there is none, nothing is executed until one reaches it
        candidates = [r for r in rows if r["qualifies"]]
        if not candidates:
            self.leader, self.leader_invert = None, False
            self.copied, self.copied_invert = None, False
        else:
            top = candidates[0]["effective"]
            tied = [r for r in candidates if r["effective"] == top]
            keep = lambda: next((r for r in tied if r["name"] == self.previous_copied), None)
            sel = lambda: next((r for r in tied if r["selected"]), None)
            prev_leader = lambda: next((r for r in tied if r["name"] == self.previous_leader), None)
            # a tie: with pinning the node already copied stays; otherwise the SELECTED
            # node first, then the previous one, then the ranking order
            order = (keep, sel, prev_leader) if pin_on else (sel, keep, prev_leader)
            leader_row = next((r for r in (f() for f in order) if r), None) or tied[0]
            copy_row = leader_row
            cur = next((r for r in candidates if r["name"] == self.previous_copied), None)
            if pin_on and cur is not None and cur["name"] != leader_row["name"]:
                margin = Fraction(str(SWITCH_MARGIN)) / 100
                gap = leader_row["effective"] - cur["effective"]
                pos = self.position(cur["name"], candidates)
                sample = candidates[:SAMPLE_TOP]
                info = {
                    "copied": cur["name"],
                    "leader": leader_row["name"],
                    "gap": gap,
                    "margin": margin,
                    "pos": pos,
                    "spread": sample[0]["effective"] - sample[-1]["effective"],
                    "sampled": len(sample),
                }
                if gap > margin:
                    pass  # overtaken by more than the margin: switch to the leader
                elif pos > PIN_MAX_POS:
                    self.override_info = info  # fell below the top positions: switch
                else:
                    self.pin_info = info  # pinned: keep copying the former leader
                    copy_row = cur
            self.leader, self.leader_invert = leader_row["name"], leader_row["invert"]
            self.copied, self.copied_invert = copy_row["name"], copy_row["invert"]
        if LOCKIN_MODE:
            if locked_row is not None:  # lock still running: keep copying the locked node
                self.copied, self.copied_invert = self.lock_node, self.lock_invert
            elif self.copied is not None:  # no lock: lock in the current leader
                self.lock_node, self.lock_invert, self.lock_done = (
                    self.copied, self.copied_invert, 0,
                )
                self.lock_events.append(
                    f"Locked on {self.copied} for the next {LOCK_TRADES} trade(s) "
                    f"({self.leader_text(self.copied, self.copied_invert)})"
                )
        changed = (self.copied, self.copied_invert) != (
            self.previous_copied,
            self.previous_copied_invert,
        )
        return rows, self.previous_copied, changed

    def pin_text(self):
        """One line describing the last blocked switch (None if nothing was blocked)."""
        i = self.pin_info
        if not i:
            return None
        return (
            f"still copying {i['copied']} (former leader, position {i['pos']}); leader "
            f"{i['leader']} is {float(i['gap']) * 100:.1f} pts ahead (needs > "
            f"{float(i['margin']) * 100:g}); top {i['sampled']} spread "
            f"{float(i['spread']) * 100:.1f} pts"
        )

    def override_text(self):
        i = self.override_info
        if not i:
            return None
        return (
            f"pin overridden: {i['copied']} fell to position {i['pos']} "
            f"(only the top {PIN_MAX_POS} may be copied)"
        )

    def copy_note(self, name, invert):
        """How the copied node is described: its role, position and win rate."""
        text = self.leader_text(name, invert)
        if LOCKIN_MODE and name == self.lock_node:
            role = "leader" if name == self.leader else "locked, no longer the leader"
            return f"{role}, lock trade {self.lock_done + 1}/{LOCK_TRADES}, {text}"
        if name == self.leader:
            return f"leader, {text}"
        pos = self.position(name)
        return f"former leader, position {pos if pos else 'n/a'}, {text}"

    def best_below_text(self):
        """The strongest ranked node that is below the minimum win rate (for messages)."""
        rows = self.ranking()
        if not rows:
            return None
        r = max(rows, key=lambda x: (x["rate"], -x["step"]))
        return f"{r['name']} {float(r['rate']) * 100:.0f}% ({r['wins']}W {r['losses']}L)"

    # ------------------------------------------------------------- reporting
    def rate_text(self, name):
        wins, losses, _ = self.window(name)
        total = wins + losses
        if not total:
            return "n/a"
        scope = f"all {total} resolved" if LEADER_ALL else f"last {total}"
        return f"{wins / total * 100:.0f}% on {scope} ({wins}W {losses}L)"

    def leader_text(self, name, invert):
        """How a node is described when it is (or was) the leader."""
        if not invert:
            return self.rate_text(name)
        return (
            f"STRONG LOSER {self.rate_text(name)} -> first signal copied, then the "
            f"adaptive inversion model decides"
        )

    def was_text(self, name, invert):
        """Describe the PREVIOUS leader; says so when it is no longer a strong loser."""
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
            if r["selected"]:
                text += " SELECTED"
            if r["name"] == self.leader:
                text += " LEADER"
            if r["name"] == self.copied:
                text += " COPYING" + ("" if r["name"] == self.leader else " (former leader)")
            if not r["qualifies"]:
                text += " BELOW-MIN"
            if r["invert"]:
                text += f" STRONG-LOSER->{float(r['effective']) * 100:.0f}%"
            parts.append(text)
        more = len(rows) - limit
        return " | ".join(parts) + (f" | +{more} more" if more > 0 else "")

    def unranked_text(self):
        """Why the other running nodes are not in the ranking."""
        parts = []
        for name, p in sorted(self.peers.items()):
            if self.eligible(name):
                continue
            why = self.exclusion_reason(name)
            if why is None:
                wins, losses, _ = self.window(name)
                why = f"warming up {wins + losses}/{LEADER_MIN_TRADES}"
            parts.append(f"{name} ({why})")
        return ", ".join(parts)


class BestFollower:
    """Mode "best": subscribes to EVERY running node except this child, keeps the
    LeaderBoard current in real time and executes the leader's signals. While the
    leader is a strong loser its signals go through a fresh adaptive inversion
    engine that is thrown away whenever the leader changes."""

    def __init__(self, child):
        self.c = child
        self.board = LeaderBoard(child.name)
        self.tasks = {}  # node name -> its subscription task
        self.urls = {}  # node name -> feed address
        self._timer = None  # pending (debounced) re-rank
        self._first_dirty = None
        self._ready = False  # the picture is complete: decide and trade
        self._t0 = None  # when the first ladder read happened
        self._wanted = set()  # nodes we subscribe to
        self._reported = set()  # nodes that have sent at least one message
        self._stale = set()  # nodes currently deranked as stale
        self._published_copied = None  # the copied node last broadcast to subscribers

    # ------------------------------------------------------------ discovery
    async def run(self):
        """Re-read the ladder forever: follow nodes that join, drop those that left."""
        try:
            while True:
                try:
                    nodes = await fetch_nodes()
                except Exception:
                    nodes = None  # ladder unreachable: keep what we have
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
            # a node downstream of this child (its chain includes it) can never lead it
            path = n.get("path") or []
            self.board.set_descendant(name, self.c.name in path)
            # the source the ladder lists for it: fallback for plain children that do not
            # report whom they copy (the chain's second to last entry)
            self.board.set_registry_source(name, path[-2] if len(path) >= 2 else None)
        if self._t0 is None:
            self._t0 = asyncio.get_running_loop().time()
        self._wanted = set(wanted)
        for name, url in wanted.items():
            task = self.tasks.get(name)
            if task is None or task.done() or self.urls.get(name) != url:
                if task is not None:
                    task.cancel()
                self.urls[name] = url
                self.tasks[name] = asyncio.create_task(self.peer_loop(name))
        for name in list(self.tasks):
            if name not in wanted:  # the node left the ladder
                self.tasks.pop(name).cancel()
                self.urls.pop(name, None)
                self.board.forget(name)
                self._reported.discard(name)
        self.refresh()

    async def peer_loop(self, name):
        """One node's feed: reconnect for as long as the node stays on the ladder."""
        delay = 1
        while True:
            try:
                async with ws_connect(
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

    # ------------------------------------------------------------- warm-up
    def ready(self):
        """Do not decide or trade on a half-built picture: Deriv must be connected
        and every node on the ladder must have reported (or BEST_WARMUP_S passed)."""
        if self._ready:
            return True
        if self.c.ws is None or self._t0 is None:
            return False
        waited = asyncio.get_running_loop().time() - self._t0
        missing = self._wanted - self._reported
        if not missing or waited >= BEST_WARMUP_S:
            self._ready = True
            got = len(self._wanted) - len(missing)
            print(
                f"[BEST] Ready: {got}/{len(self._wanted)} nodes reported"
                + (f" (stopped waiting for {', '.join(sorted(missing))})" if missing else "")
            )
        return self._ready

    # ------------------------------------------------------------- real time
    async def on_message(self, name, msg):
        kind = msg.get("type")
        if kind == "result":
            self.c.audit.source_result(name, msg)
            return
        if kind not in ("hello", "metrics", "signal"):
            return
        if kind == "signal":
            self.c.audit.source_signal(name)
        else:
            self.c.audit.source_metrics(name, msg.get("metrics"))
        self._reported.add(name)
        self.board.update(name, msg.get("metrics"))
        if kind == "signal":
            self.board.note_via(name, msg.get("via"))
        self.refresh()  # a new leader is picked BEFORE the signal is judged
        if kind == "signal":
            await self.on_peer_signal(name, msg)

    def idle_text(self):
        if not self._ready:
            got = len(self._reported & self._wanted)
            why = f"{got}/{len(self._wanted)} nodes reported"
            if self.c.ws is None:
                why += ", waiting for Deriv"
            return f"[Best Offline] Warming up: {why}..."
        watched = sum(1 for p in self.board.peers.values() if p["connected"])
        if watched == 0:
            return "[Best Offline] Looking for running nodes..."
        leader = self.board.copied
        if leader is None:
            below = self.board.best_below_text()
            if below:
                return (
                    f"[Best Active] Not trading: no node has a win rate of at least "
                    f"{MIN_WIN_RATE:g}% on the {window_desc()} (best: {below}); waiting..."
                )
            return (
                f"[Best Active] Waiting for a leader: no running node has "
                f"{LEADER_MIN_TRADES} resolved trades yet ({watched} watched)"
            )
        how = " (strong loser: adaptive inversion)" if self.board.copied_invert else ""
        if LOCKIN_MODE:
            return (
                f"[Lock Active] Waiting for a signal from {leader}{how} "
                f"({self.board.lock_done}/{LOCK_TRADES} trades copied"
                + ("" if leader == self.board.leader else f"; leader is {self.board.leader}")
                + ")..."
            )
        if leader == self.board.leader:
            return f"[Best Active] Waiting for a signal from the leader, {leader}{how}..."
        return (
            f"[Best Active] Waiting for a signal from {leader}{how} (former leader, pinned; "
            f"leader is {self.board.leader})..."
        )

    def refresh(self, now=False):
        """Re-rank the nodes. Nodes that resolved the same trade report a few
        hundred ms apart, so the re-rank is DEBOUNCED: it waits for the burst to
        settle and every node is judged on the same data. It runs at once when
        there is no usable leader (start-up, the leader left)."""
        if self.c.stop is not None and self.c.stop.is_set():
            return
        if not self.ready():
            if not self.c.busy:
                self.c.set_state(self.idle_text())
            return
        leader = self.board.copied
        if (
            now
            or leader is None
            or not self.board.copyable(leader)
            or self.board.pin_overridden()  # copied node fell out of the top positions
        ):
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
        """Pick the leader and the node to copy on the current data; report changes."""
        stale_now = {
            n for n, p in self.board.peers.items()
            if p["connected"] and self.board.stale_for(n) is not None
        }
        for n in sorted(stale_now - self._stale):
            print(
                f"[BEST] STALE: {n} has not resolved a trade for "
                f"{self.board.stale_for(n):.0f}s while the network kept moving; "
                f"deranked until it moves again"
            )
        for n in sorted(self._stale - stale_now):
            if n in self.board.peers:
                print(f"[BEST] {n} is moving again; back in the ranking")
        self._stale = stale_now
        lost_now = {n for n in self.board.peers if self.board.loss_run_reason(n)}
        for n in sorted(lost_now - getattr(self, "_lost", set())):
            print(f"[BEST] DERANKED: {n} has {self.board.loss_run_reason(n)}")
        self._lost = lost_now
        rows, previous, changed = self.board.decide()
        board = self.board
        # a blocked switch (the former leader stays pinned): said once per pair
        info = board.pin_info
        key = (info["copied"], info["leader"]) if info else None
        if key is not None and key != getattr(self, "_last_pin", None):
            print(f"[BEST] SWITCH BLOCKED: {board.pin_text()}")
            print(f"       ranking: {board.ranking_text()}")
        self._last_pin = key
        for event in board.lock_events:
            print(f"[LOCK] {event}")
        # tell every subscriber WHO this child copies the moment that changes, so no
        # node can pick this child while this child (indirectly) copies it
        if self.c.feed is not None and board.copied != self._published_copied:
            self._published_copied = board.copied
            self.c.feed.publish({"type": "metrics", "metrics": self.c.live_metrics()})
        if changed:
            copied, invert = board.copied, board.copied_invert
            # a new context: the strong-loser inversion state is thrown away, so the
            # next strong loser starts over (its first signal is copied again)
            self.c.inversion = AdaptiveInversion()
            if copied is None:
                below = board.best_below_text()
                was_txt = f"; was {previous}" if previous else ""
                if below:
                    print(
                        f"[BEST] NOT TRADING: no node has a win rate of at least {MIN_WIN_RATE:g}% "
                        f"on the {window_desc()} (best: {below}){was_txt}. "
                        f"Signals are ignored until a node reaches it."
                    )
                    print(f"       ranking: {board.ranking_text()}")
                else:
                    print(
                        f"[BEST] No eligible leader (a node needs {LEADER_MIN_TRADES} "
                        f"resolved trades){was_txt}"
                    )
            else:
                was = (
                    f"  <- was {previous} "
                    f"({board.was_text(previous, board.previous_copied_invert)})"
                    if previous
                    else ""
                )
                print(f"[BEST] Leader: {copied} ({board.leader_text(copied, invert)}){was}")
                if board.override_info:
                    print(f"       {board.override_text()}")
                print(f"       ranking: {board.ranking_text()}")
            if invert or board.previous_copied_invert:
                print("       (strong-loser inversion state reset: it starts over from the next signal)")
        if not self.c.busy:
            text = self.idle_text()
            if changed:
                self.c.state_text = text  # the [BEST] line above already said it
            else:
                self.c.set_state(text)

    async def on_peer_signal(self, name, ev):
        """Execute the signal if it comes from the leader, ignore it otherwise."""
        if self.c.name in (ev.get("via") or []):
            return  # this child's own signal coming back around a loop
        contract = ev.get("contract")
        if not self._ready:
            if BEST_SHOW_IGNORED:
                print(f"[BEST] not ready yet ({self.idle_text()[len('[Best Offline] '):]}): ignored {contract} from {name}")
            return
        if self.board.pin_overridden():  # never execute from a node that has fallen out
            self._cancel_timer()
            self._rank()
        leader, invert = self.board.copied, self.board.copied_invert
        if leader is None:
            if BEST_SHOW_IGNORED:
                below = self.board.best_below_text()
                print(
                    f"[BEST] ignored {contract} from {name} "
                    + (
                        f"(no node reaches {MIN_WIN_RATE:g}% on the {window_desc()}; best: {below})"
                        if below
                        else "(no leader yet)"
                    )
                )
            return
        if not self.board.copyable(leader):  # defensive: the leader fell below the minimum
            self._cancel_timer()
            self._rank()
            if BEST_SHOW_IGNORED:
                print(f"[BEST] ignored {contract} from {name} (leader {leader} is below {MIN_WIN_RATE:g}%)")
            return
        if name != leader:
            # if BEST_SHOW_IGNORED:
            #     print(
            #         f"[BEST] ignored {contract} from {name} "
            #         f"(copying {leader}: {self.board.copy_note(leader, invert)})"
            #     )
            return
        note = self.board.copy_note(leader, invert)
        action = "executing"
        if invert:  # strong loser: the adaptive inversion model decides, starting fresh
            engine = self.c.inversion
            action = (
                f"executing; inversion model says "
                f"{'INVERT' if engine.decide() else 'KEEP'} ({engine.explain()})"
            )
        print(f"[BEST] {contract} from {leader} ({note}) -> {action}")
        ev = dict(ev)
        ev["_leader"] = leader
        ev["_leader_note"] = note
        if invert:
            ev["_adaptive"] = True  # run this signal through the inversion engine
        executed = await self.c.on_signal(ev)
        if executed and LOCKIN_MODE:
            # only signals that were really executed count towards the lock
            if self.board.lock_trade_done():
                print(
                    f"[LOCK] {LOCK_TRADES}/{LOCK_TRADES} trades copied from {leader}: lock complete, "
                    f"re-checking the leader"
                )
                self.refresh(now=True)  # pick the leader again and lock the next N trades
            else:
                print(f"[LOCK] {self.board.lock_text()}")


class ChainBypass:
    """Modes "copy" / "adaptive": keeps the chain moving past a stale node.

    Watches every node between this child and the parent. Signals are executed
    from ONE of them, child.active: the child's own source while it moves,
    otherwise the nearest node below it that does.

    A node is STALE when a node below it resolved a trade and it has not resolved
    one for BYPASS_AFTER seconds since. A quiet market therefore makes nobody
    stale, and the parent (nothing below it) is never stale."""

    CHECK_S = 0.5  # how often the chain is re-checked without new messages
    SAME_TRADE_S = 2.0  # reports this close together can arrive in any order

    def __init__(self, child, path):
        self.c = child
        self.links = {}  # node -> the node it subscribes to (kept if it leaves)
        self.urls = {"parent": PARENT_URL}
        self.tasks = {}  # node -> its feed task
        self.connected = set()
        self.sig = {}  # node -> fingerprint of its last resolved trades
        self.moved = {}  # node -> when it last resolved a trade (monotonic)
        self.behind = {}  # node -> since when it has owed a trade
        for below, node in zip(path, path[1:]):
            self._link(node, below)

    def _link(self, node, below):
        if node != "parent" and NAME_RE.match(str(below)) and below != node:
            self.links[node] = below

    def chain(self):
        """The child's normal chain, nearest first: source, ..., parent."""
        chain = [self.c.source]
        while chain[-1] != "parent":
            below = self.links.get(chain[-1], "parent")
            if below in chain or below == self.c.name:
                below = "parent"
            chain.append(below)
        return chain

    # ------------------------------------------------------------ discovery
    async def run(self):
        refreshed = 0.0
        try:
            while True:
                if time.monotonic() - refreshed >= BEST_REFRESH_S:
                    try:
                        self.sync(await fetch_nodes())
                    except Exception:
                        pass  # ladder unreachable: keep what we have
                    refreshed = time.monotonic()
                self.follow()
                self.choose()
                await asyncio.sleep(self.CHECK_S)
        finally:
            for task in self.tasks.values():
                task.cancel()
            await asyncio.gather(*self.tasks.values(), return_exceptions=True)

    def sync(self, nodes):
        for n in nodes:
            name, path = n["name"], n.get("path") or []
            if name != "parent":
                self.urls[name] = f"ws://{n['host']}:{n['port']}"
                if len(path) >= 2:
                    self._link(name, path[-2])

    def follow(self):
        """Hold one feed open to every node of the chain."""
        for name in self.chain():
            if name in self.urls and name not in self.tasks:
                self.tasks[name] = asyncio.create_task(self.peer_loop(name))

    async def peer_loop(self, name):
        delay = 1
        while True:
            try:
                async with ws_connect(
                    self.urls[name], open_timeout=10, ping_interval=20, ping_timeout=20
                ) as ws:
                    await ws.send(dumps({"token": FEED_TOKEN, "name": self.c.name}))
                    self.connected.add(name)
                    self._connection_changed(name)
                    delay = 1
                    async for raw in ws:
                        await self.on_message(name, loads(raw))
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            finally:
                self.connected.discard(name)
            self._connection_changed(name)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 10)

    def _connection_changed(self, name):
        if name == self.c.active:
            self.c.source_connected = name in self.connected
            if not self.c.busy:
                self.c.show_idle()

    # ------------------------------------------------------------- real time
    def _note_metrics(self, name, metrics):
        """Note a resolved trade. A hello, a repeat or a cleared record is none."""
        if not isinstance(metrics, dict):
            return
        # a best / lock node has no fixed source: use the one it copies right now
        if name not in self.links or metrics.get("mode") in ("best", "lock"):
            self._link(name, metrics.get("copying"))
        recent = metrics.get("recent")
        if not isinstance(recent, list):
            return
        sig = (metrics.get("wins"), metrics.get("losses"), str(recent[-3:]))
        first = name not in self.sig
        changed = self.sig.get(name) != sig
        self.sig[name] = sig
        if first or not changed or not recent:
            return
        now = time.monotonic()
        self.moved[name] = now
        self.behind.pop(name, None)
        # every node above this one now owes a trade
        chain = self.chain()
        if name in chain:
            for above in chain[: chain.index(name)]:
                if now - self.moved.get(above, float("-inf")) > self.SAME_TRADE_S:
                    self.behind.setdefault(above, now)

    def stale(self, name):
        since = self.behind.get(name)
        return since is not None and time.monotonic() - since > BYPASS_AFTER

    def choose(self):
        """Pick the node to copy: the nearest one in the chain that is not stale."""
        chain = self.chain()
        target = next(
            (
                n for n in chain
                if not self.stale(n) and (n == chain[0] or n in self.connected)
            ),
            None,
        )
        if target is None or target == self.c.active:
            return  # nothing to change, or nothing better: wait
        old, self.c.active = self.c.active, target
        if target == self.c.source:
            print(f"[Bypass] {self.c.source} is moving again: back to the normal chain")
        elif chain.index(target) > (chain.index(old) if old in chain else 0):
            print(f"[Bypass] {old} is STALE: skipping down to {target}")
        else:
            print(f"[Bypass] {target} is moving again: moving back up from {old}")
        self.c.source_connected = target in self.connected
        if self.c.feed is not None:  # tell subscribers whom this child copies now
            self.c.feed.publish({"type": "metrics", "metrics": self.c.live_metrics()})
        if not self.c.busy:
            self.c.show_idle()

    async def on_message(self, name, msg):
        kind = msg.get("type")
        if kind == "result":
            self.c.audit.source_result(name, msg)
            return
        if kind not in ("hello", "metrics", "signal"):
            return
        if kind == "signal":
            self.c.audit.source_signal(name)
        else:
            self.c.audit.source_metrics(name, msg.get("metrics"))
        self._note_metrics(name, msg.get("metrics"))
        self.choose()  # switch BEFORE the signal is judged
        if kind == "signal" and name == self.c.active:
            await self.c.on_signal(msg)


class FeedServer:
    """This child's own live feed: broadcasts the signals this child executes,
    so other children can subscribe to it. It listens on a free port that is
    announced to the ladder. The feed carries the final CALL / PUT and this
    child's live performance (recent resolved trades, win/loss counts, P&L)."""

    def __init__(self, child):
        self.child = child
        self.clients = {}  # websocket -> outgoing queue
        self.server = None
        self.port = None

    async def start(self):
        self.server = await ws_serve(self.handler, FEED_BIND_HOST, 0)
        self.port = self.server.sockets[0].getsockname()[1]

    async def drain(self, timeout=1.0):
        """Give queued messages (the last result) a chance to go out."""
        end = time.monotonic() + timeout
        while any(not q.empty() for q in self.clients.values()) and time.monotonic() < end:
            await asyncio.sleep(0.05)
        if self.clients:
            await asyncio.sleep(0.2)

    async def close(self):
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()

    def publish(self, event):
        """Broadcast one event to every subscriber. Never blocks, never raises."""
        if not self.clients:
            return
        try:
            event["ts"] = time.time()
            msg = dumps(event)
            for q in list(self.clients.values()):
                if q.full():  # slow subscriber: drop its oldest message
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
# Non-blocking console: a slow terminal must never hold up a purchase
# --------------------------------------------------------------------------- #
class BackgroundStdout:
    """Stand-in for sys.stdout: write() only queues the text, a thread prints it."""

    def __init__(self, stream):
        self.stream = stream
        self.q = queue.SimpleQueue()
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _run(self):
        while True:
            text = self.q.get()
            if text is None:
                return
            try:
                self.stream.write(text)
                if self.q.empty():
                    self.stream.flush()
            except Exception:
                pass

    def write(self, text):
        self.q.put(text)
        return len(text)

    def flush(self):
        pass

    def close(self):
        """Print what is still queued (waits at most 3 s)."""
        self.q.put(None)
        self.thread.join(3)


# --------------------------------------------------------------------------- #
# Child
# --------------------------------------------------------------------------- #
class Child:
    def __init__(self, name, source):
        self.name = name
        self.source = source  # "parent" or the name of another child
        self.active = source  # the node copied right now (differs during a bypass)
        self.step = None  # position on the ladder, assigned at registration
        self.feed = None  # this child's own FeedServer
        self.source_url = None  # last known address of the source
        self.ws = None
        self.stop = None  # asyncio.Event, created in run()
        self.source_connected = False
        self.state_text = None

        # order tracking
        self.busy = False
        self.contract_id = None
        self.busy_since = 0.0
        self.query_tries = 0
        self.resolved = set()
        self.pending_order = None  # signal / symbol / stake of the order just sent
        self.orders = {}  # contract_id -> that info until the contract resolves

        # money management + statistics: fresh per process, never shared
        self.reset_stats()

        self.audit = ExecutionAudit()  # kept across the purchase-failure reset
        self.reporter = Reporter(self)
        self.best = None  # BestFollower, only in mode "best"

    # ----------------------------------------------------------------- utils
    def reset_stats(self):
        """Everything a fresh start has: stake, P&L, streaks, win/loss counts, the
        inversion state and the broadcast trade history. Used by __init__ and by
        the purchase-failure reset."""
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
        self.buy_failures = 0  # purchases that failed in a row
        self.inversion = AdaptiveInversion()  # this child's own inversion state
        self.recent = deque(maxlen=BROADCAST_RECENT)  # last resolved trades (won, profit)

    def purchase_failed(self, reason):
        """A purchase did not happen. Free the child; after BUY_FAIL_LIMIT failures
        in a row clear the win/loss record (counts and the broadcast recent trades)
        so other nodes see this child as warming up. Stake, martingale step, P&L,
        min bankroll, unresolved count, streaks and the inversion state are kept."""
        order = self.pending_order
        if order is not None:
            self.audit.discard(order["audit_key"])
            if self.feed is not None:  # subscribers: there is no trade to compare with
                self.feed.publish(
                    {"type": "result", "signal_id": order["signal_id"], "status": "no_trade"}
                )
        self.release()
        self.buy_failures += 1
        if self.buy_failures >= BUY_FAIL_LIMIT:
            print(
                f"[Child] Purchase failed {self.buy_failures} times in a row ({reason}). "
                f"Clearing wins/losses and the broadcast trade history."
            )
            self.wins = self.losses = 0
            self.recent.clear()
            self.buy_failures = 0
            if self.feed is not None:  # subscribers / best mode see the empty history
                self.feed.publish({"type": "metrics", "metrics": self.live_metrics()})
        else:
            print(
                f"[Child] Purchase failed ({self.buy_failures}/{BUY_FAIL_LIMIT} in a row): "
                f"{reason}"
            )
        self.show_idle()

    async def send(self, payload):
        await self.ws.send(dumps(payload))

    def release(self):
        self.busy = False
        self.contract_id = None
        self.query_tries = 0
        self.pending_order = None

    def set_state(self, text):
        """Print the child's status line only when it changes."""
        if text != self.state_text:
            self.state_text = text
            print(text)

    def tag(self):
        if self.best is not None:
            return "Lock" if LOCKIN_MODE else "Best"
        return "Parent" if self.active == "parent" else self.active

    def live_metrics(self):
        """This node's live performance, broadcast with every signal, whenever a
        trade resolves and in the hello a new subscriber gets."""
        return {
            "name": self.name,
            "step": self.step,
            "mode": ("lock" if LOCKIN_MODE else "best")
            if BEST_MODE
            else ("adaptive" if INVERSION_ENABLED else "copy"),
            "recent": [[1 if won else 0, round(profit, 2)] for won, profit in self.recent],
            "wins": self.wins,
            "losses": self.losses,
            "net_pl": round(self.net_pl, 2),
            "win_streak": self.win_streak,
            "loss_streak": self.loss_streak,
            # who this node copies right now (None = nobody): lets every other node
            # follow the chain and refuse a candidate that leads back to itself
            "copying": self.copying_now(),
            # best / lock nodes: every setting that shapes ranking and copying; a node
            # with an identical configuration is never ranked by this one
            "config": config_fingerprint() if BEST_MODE else None,
        }

    def copying_now(self):
        """The node this child copies at this moment (None = nobody)."""
        if self.best is not None:
            return self.best.board.copied
        return self.active if self.active and self.active != "*" else None

    def note_resolved(self, status, profit):
        """Record one resolved trade and broadcast the updated metrics."""
        if status in ("won", "lost"):
            self.recent.append((status == "won", profit))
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

    # [MARTINGALE] on the child's own results --------------------------------
    def update_min_bankroll(self):
        need = max(0.0, -self.net_pl) + self.stake
        if need > self.min_bankroll:
            self.min_bankroll = need

    def apply_result(self, status, profit):
        """Update P&L, streaks and the next stake."""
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
            traded_stake = self.stake  # stake of the trade that just won
            self.stake, self.mg_step = BASE_STAKE, 0

            # still below zero after a win -> size the next stake so a single
            # win recovers the deficit and ends above zero
            if RECOVERY_ENABLED and self.net_pl < 0 and profit > 0 and traded_stake > 0:
                rate = profit / traded_stake  # realised payout rate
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

    # ---------------------------------------------------------- parent feed
    async def on_source_message(self, msg):
        kind = msg.get("type")
        if kind == "signal":
            self.audit.source_signal(self.source)
            await self.on_signal(msg)
        elif kind == "result":
            self.audit.source_result(self.source, msg)
        elif kind in ("metrics", "hello"):
            self.audit.source_metrics(self.source, msg.get("metrics"))

    async def on_signal(self, ev):
        received = time.time()
        signal = ev.get("contract")
        symbol = ev.get("symbol")
        if self.stop.is_set() or signal not in ("CALL", "PUT") or not symbol:
            return
        if self.name in (ev.get("via") or []):
            return  # this child's own signal coming back around a loop
        if MAX_EVENT_AGE_S is not None and time.time() - ev.get("ts", 0) > MAX_EVENT_AGE_S:
            print(f"[{self.tag()} Active] Signal {signal} ignored (stale)")
            return
        if self.ws is None:
            print(f"[Child] Signal {signal} ignored (Deriv not connected)")
            return
        if self.busy:
            print(f"[{self.tag()} Active] Signal {signal} ignored (trade still open)")
            return

        # adaptive inversion: the parent's signal is the "original" signal
        parent_signal = signal
        # adaptive mode always uses the engine; best mode only for a strong loser
        use_engine = INVERSION_ENABLED or bool(ev.get("_adaptive"))
        inverted = use_engine and self.inversion.decide()
        if inverted:
            signal = INVERSE_SIGNAL[parent_signal]

        stake = self.decide_stake()
        if STAKE_MODE == "fixed":
            self.stake = stake  # keeps the bankroll maths on the stake used

        signal_id = uuid.uuid4().hex[:12]  # id of the signal WE broadcast
        audit_key = self.audit.start(ev.get("_leader") or self.active, ev)

        hop = len(ev.get("via") or []) + 1  # copies between the parent and us
        # Flag first, send second: no window for a duplicate order.
        self.busy = True
        self.contract_id = None
        self.busy_since = time.monotonic()
        self.query_tries = 0
        self.pending_order = {
            "signal": signal,  # what the child executes
            "parent": parent_signal,  # what the parent sent
            "inverted": inverted,  # fixed now, never derived from the outcome
            "symbol": symbol,
            "stake": stake,
            "signal_id": signal_id,
            "audit_key": audit_key,
            "timing": {
                "hop": hop,
                "relay_ms": (received - ev["ts"]) * 1000 if ev.get("ts") else None,
            },
            "leader": ev.get("_leader"),  # best mode: the node that was copied
            "leader_note": ev.get("_leader_note"),
            # the inversion engine this trade was decided with: its result goes back
            # into THAT engine even if the best-mode context has changed meanwhile
            "engine": self.inversion if use_engine else None,
        }
        timing = self.pending_order["timing"]
        timing["sent_at"] = time.time()
        timing["prepare_ms"] = (timing["sent_at"] - received) * 1000
        try:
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
        except Exception as error:  # connection dropped: the order never left
            self.purchase_failed(f"order could not be sent: {str(error) or type(error).__name__}")
            return
        # broadcast what THIS child executes, for the children subscribed to it
        self.feed.publish(
            {
                "type": "signal",
                "signal_id": signal_id,
                "symbol": symbol,
                "contract": signal,
                "from": self.name,
                "step": self.step,
                "via": list(ev.get("via") or []) + [self.name],  # lineage: loop guard
                "metrics": self.live_metrics(),
            }
        )
        self.set_state(
            f"[{self.tag()} Active] Signal {parent_signal} received"
            + (f" -> INVERTED to {signal}" if inverted else "")
            + f" | stake {stake:.2f} | trade open"
        )
        return True  # the order was sent (lock mode counts it)

    # --------------------------------------------------------- deriv events
    async def on_buy(self, data):
        info = data.get("buy") or {}
        cid = info.get("contract_id")
        if cid is None:
            print("[Child] buy response had no contract ID")
            self.purchase_failed("buy response had no contract ID")
            return
        timing = (self.pending_order or {}).get("timing")
        if timing and timing.get("sent_at"):
            timing["ack_ms"] = (time.time() - timing["sent_at"]) * 1000
        self.buy_failures = 0  # a purchase went through: the failure run is over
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
            self.note_resolved(status, profit)  # broadcast the new last-N results
            if STAKE_MODE == "fixed" and order is not None:
                self.stake = order["stake"]  # the stake actually used
            self.update_min_bankroll()
            engine = (order or {}).get("engine")
            if engine is not None:  # the child's own result moves that engine's threshold
                engine.record_result(order, status)

            self.tp_reached = TARGET_PL is not None and self.net_pl >= TARGET_PL
            self.reporter.resolved(poc, cid, status, profit, order)
            if order is not None:
                facts = dict(trade_facts(poc), timing=order.get("timing"))
                if self.feed is not None:  # for the children copying this one
                    self.feed.publish(
                        dict(
                            facts,
                            type="result",
                            signal_id=order["signal_id"],
                            symbol=order["symbol"],
                            contract=order["signal"],
                        )
                    )
                self.audit.own_result(order["audit_key"], order, facts)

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
            self.purchase_failed(str(message))

    # ------------------------------------------------------------- loops
    async def watchdog(self):
        """Never stay locked on a contract that does not resolve."""
        while True:
            await asyncio.sleep(2)
            self.audit.expire()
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
            elif self.contract_id is None:  # the buy request was never answered
                print("[Child] buy request got no answer: releasing")
                self.purchase_failed("no answer to the buy request")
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
                async with ws_connect(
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
        """Where is the source right now? (a child's port can change on restart)"""
        if self.source == "parent":
            return PARENT_URL
        try:
            nodes = await fetch_nodes()
        except Exception:
            if self.source_url:
                return self.source_url  # ladder unreachable: use the last known address
            raise
        for node in nodes:
            if node["name"] == self.source:
                self.source_url = f"ws://{node['host']}:{node['port']}"
                return self.source_url
        raise RuntimeError(f"'{self.source}' is not on the ladder")

    async def source_loop(self):
        """Receive the source's signals; reconnect (and re-resolve) forever."""
        delay = 2
        while True:
            try:
                url = await self.resolve_source_url()
                async with ws_connect(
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
        """Keep this child listed on the ladder. The listing lives exactly as long
        as this connection, so it disappears when the child stops."""
        delay = 2
        while True:
            try:
                async with ws_connect(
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
                    async for _ in ws:  # held open: the listing lives as long as this
                        pass
            except asyncio.CancelledError:
                raise
            except Exception as error:
                if not first.done():  # the very first attempt must succeed
                    first.set_exception(RuntimeError(str(error) or type(error).__name__))
                    return
            await asyncio.sleep(delay)  # later drops: just register again
            delay = min(delay * 2, 15)

    async def run(self):
        console = sys.stdout
        sys.stdout = BackgroundStdout(console)
        try:
            await self._run()
        finally:
            sys.stdout.close()
            sys.stdout = console

    async def _run(self):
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
        print(
            f"SIGNALS={'LOCK-IN' if LOCKIN_MODE else 'BEST PERFORMER'} | copies the exact signals of the node with the best "
            f"win rate on its {window_desc()} (min {LEADER_MIN_TRADES}) | "
            f"MIN WIN RATE={'off' if MIN_WIN_RATE <= 0 else f'{MIN_WIN_RATE:g}%'} | "
            f"re-reads the ladder every {BEST_REFRESH_S:g}s{lock_desc()}"
            if BEST_MODE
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
        follower = self.best.run() if self.best else (
            ChainBypass(self, reply["path"]).run() if BYPASS_AFTER > 0 else self.source_loop()
        )
        tasks = [
            registry,
            asyncio.create_task(self.deriv_loop()),
            asyncio.create_task(follower),
            asyncio.create_task(self.watchdog()),
        ]
        try:
            await self.stop.wait()
            end = time.monotonic() + AUDIT_STOP_WAIT_S
            while self.audit.waiting() and time.monotonic() < end:
                await asyncio.sleep(0.1)
        finally:
            self.audit.expire(force=True)
            print("[Audit] Session totals:")
            print(self.audit.summary())
            await self.feed.drain()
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
            "Usage: python child_bot.py [NAME] [TP] [--source SOURCE] [--mode copy|adaptive|best|lock] [--window N|all] [--min-win-rate P] [--lock-trades K]"
            "  |  --list  |  --help"
        )


def parse_args(argv):
    p = _Parser(add_help=False)
    p.add_argument("name", nargs="?")
    p.add_argument("tp", nargs="?")
    p.add_argument("-s", "--source")
    p.add_argument("-m", "--mode", choices=("copy", "adaptive", "best", "lock"))
    p.add_argument("-w", "--window")
    p.add_argument("-r", "--min-win-rate", dest="min_win_rate")
    p.add_argument("-k", "--lock-trades", dest="lock_trades")
    p.add_argument("-l", "--list", action="store_true")
    p.add_argument("-h", "--help", action="store_true")
    return p.parse_intermixed_args(argv)  # NAME / TP / options may come in any order


async def amain(args):
    global TARGET_PL, INVERSION_ENABLED, BEST_MODE, LEADER_ALL, LEADER_WINDOW, LEADER_MIN_TRADES
    global MIN_WIN_RATE, SELECTED_NODE, LOCKIN_MODE, LOCK_TRADES
    try:
        nodes = await fetch_nodes()
    except Exception as error:
        sys.exit(
            f"Cannot read the ladder from the parent at {PARENT_URL}: "
            f"{str(error) or type(error).__name__}\n"
            "Start deriv_bot.py first, and check PARENT_URL and FEED_TOKEN."
        )
    if args.list:
        print_ladder(nodes)
        return

    tp_given = args.tp is not None or os.environ.get("CHILD_TP") is not None
    if args.tp is not None:  # the command line wins over $CHILD_TP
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

    # how to handle the signals: copy them exactly, adaptive inversion, or follow
    # the best performer across ALL running nodes
    mode = (args.mode or os.environ.get("CHILD_MODE") or "").strip().lower()
    if mode and mode not in ("copy", "adaptive", "best", "lock"):
        sys.exit(f"Invalid mode '{mode}': use 'copy', 'adaptive', 'best' or 'lock'.")
    if not mode and os.environ.get("CHILD_INVERSION") is not None:
        mode = "adaptive" if INVERSION_ENABLED else "copy"  # older on/off switch

    source = args.source or os.environ.get("CHILD_SOURCE") or ""
    step = None
    if mode in ("best", "lock"):  # follows everything; a given source is the SELECTED node
        if source and source not in taken:
            print_ladder(nodes)
            sys.exit(f"'{source}' is not an active node.")
        SELECTED_NODE = source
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
            if mode in ("best", "lock"):
                SELECTED_NODE = source  # the pick stays in the decision as the SELECTED node
                source = "*"
                step = None
    INVERSION_ENABLED = mode == "adaptive"
    BEST_MODE = mode in ("best", "lock")  # lock-in is a best-mode variant
    LOCKIN_MODE = mode == "lock"

    # best / lock mode: which resolved trades the nodes are compared on
    if mode in ("best", "lock"):
        window_given = args.window is not None or os.environ.get("CHILD_LEADER_WINDOW") is not None
        if args.window is not None:  # the command line wins over $CHILD_LEADER_WINDOW
            raw = args.window.strip().lower()
            try:
                LEADER_ALL = raw == "all"
                LEADER_WINDOW = 10 if LEADER_ALL else int(raw)
            except ValueError:
                sys.exit("Invalid --window (a whole number, or 'all').")
            if os.environ.get("CHILD_LEADER_MIN") is None:
                LEADER_MIN_TRADES = LEADER_WINDOW
        elif not window_given and (sys.stdin.isatty() or asked_source):
            LEADER_ALL, LEADER_WINDOW = await asyncio.to_thread(choose_window)
            if os.environ.get("CHILD_LEADER_MIN") is None:
                LEADER_MIN_TRADES = LEADER_WINDOW
        if not (1 <= LEADER_WINDOW <= BROADCAST_RECENT) or not (
            1 <= LEADER_MIN_TRADES <= (10**9 if LEADER_ALL else LEADER_WINDOW)
        ):
            sys.exit(
                f"Invalid best-mode window: use 'all' or 1-{BROADCAST_RECENT}, "
                "and CHILD_LEADER_MIN must be between 1 and the window."
            )

        # SAFETY: the minimum win rate a node needs for its signals to be copied
        rate_given = args.min_win_rate is not None or os.environ.get("CHILD_MIN_WIN_RATE") is not None
        if args.min_win_rate is not None:  # the command line wins over $CHILD_MIN_WIN_RATE
            try:
                MIN_WIN_RATE = parse_min_win_rate(args.min_win_rate)
            except ValueError:
                sys.exit("Invalid --min-win-rate (a number from 0 to 100).")
        elif not rate_given and (sys.stdin.isatty() or asked_source):
            MIN_WIN_RATE = await asyncio.to_thread(choose_min_win_rate)

    # lock mode: how many trades are copied per lock
    if mode == "lock":
        lock_given = args.lock_trades is not None or os.environ.get("CHILD_LOCK_TRADES") is not None
        if args.lock_trades is not None:  # the command line wins over $CHILD_LOCK_TRADES
            try:
                LOCK_TRADES = int(args.lock_trades)
            except ValueError:
                sys.exit("Invalid --lock-trades (a whole number).")
        elif not lock_given and (sys.stdin.isatty() or asked_source):
            LOCK_TRADES = await asyncio.to_thread(choose_lock_trades)
        if not (1 <= LOCK_TRADES <= LOCK_TRADES_MAX):
            sys.exit(f"Invalid lock size: use a whole number from 1 to {LOCK_TRADES_MAX}.")

    # take profit: asked for when starting interactively (no hardcoded default)
    if not tp_given:
        if sys.stdin.isatty() or asked_source:
            TARGET_PL = await asyncio.to_thread(choose_tp)
        else:
            TARGET_PL = None

    if mode in ("best", "lock"):
        if SELECTED_NODE:
            print(
                f"Selected node: '{SELECTED_NODE}' (always part of the decision; wins ties; "
                f"still needs the minimum win rate to be copied)."
            )
        print(
            f"Following the best performer across ALL running nodes (highest win rate on "
            f"their {window_desc()}), only while that win rate is {min_rate_text()}. "
            + (
                f"Mode: LOCK-IN (copies {LOCK_TRADES} trade(s) from the chosen leader, then re-picks).\n"
                if LOCKIN_MODE
                else "Mode: BEST PERFORMER.\n"
            )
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
        tune_runtime()
        asyncio.run(amain(args))
    except KeyboardInterrupt:
        print("Stopped")


if __name__ == "__main__":
    main()