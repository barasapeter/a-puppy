"""
Fixed Martingale Pre-Fetch with Dual Connections & WebSocket Recovery - Worker Version
Enhanced with Consistent Event Storage Schema

Fix applied: DerivClient (client_experiment2.py) now runs a single background
reader task that owns ws.recv() for the whole life of a connection and
dispatches replies to the correct caller via a req_id -> Future map. This
worker has been updated to match:

  - The tick stream is now consumed via `tick_client.subscribe(...)` +
    `tick_client.recv_streaming()` instead of iterating `tick_client.ws`
    directly. Iterating the raw socket directly would now race against
    DerivClient's own internal reader loop, since both would be calling
    ws.recv()/iterating the same connection concurrently.
  - `execution_client` and `polling_client` can now safely be used from
    multiple concurrent trades (via `_resolve_trade` tasks) because
    DerivClient.send() no longer risks stealing another caller's reply --
    that was the root cause of "Could not determine outcome for contract"
    once more than one trade was active at once.
"""

import asyncio
import json
import logging
import os
import random
import sys
import time
import traceback
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime
from enum import Enum
from typing import Any

from dotenv import load_dotenv

from api_rate_limiter import AsyncRateLimiter
from core.auth import get_ws_url
from client import DerivClient, DerivClientError
from contract_resolution import (
    ContractAPIError,
    ContractOutcome,
    ContractResponseError,
    parse_contract_update,
)
from redis_manager import (
    LedgerError,
    LeaseLostError,
    RiskRevisionConflict,
    redis_manager,
)
from worker_control import WorkerControl
from head_predictor import (
    HORIZON as AUTOPILOT_MISS_HORIZON,
    latest_trail_window,
    alternating_autopilot_loss_mode,
    predict_head,
    should_keep_fired_signal,
    win_rate,
)
from core.time_utils import EAT, eat_now, utc_now, utc_now_iso

# ==================== EVENT STORAGE SCHEMA ====================


class EventLevel(Enum):
    """Event severity levels"""

    DEBUG = "debug"
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"
    SUCCESS = "success"
    TRADE = "trade"


class EventCategory(Enum):
    """Event categories for better organization"""

    SYSTEM = "system"
    CONFIGURATION = "configuration"
    CONNECTION = "connection"
    TRADE = "trade"
    MARKET = "market"
    MARTINGALE = "martingale"
    STATISTICS = "statistics"
    ERROR = "error"
    PERFORMANCE = "performance"


@dataclass
class BaseEvent:
    """Base event structure"""

    worker_id: str
    event_type: str
    category: str
    level: str
    timestamp: str
    message: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class DetailedEvent(BaseEvent):
    """Detailed event with additional context"""

    title: str | None = None
    description: str | None = None
    data: dict[str, Any] | None = None
    duration_ms: float | None = None
    metadata: dict[str, Any] | None = None


@dataclass
class TradeEvent(DetailedEvent):
    """Specialized trade event"""

    trade_id: str | None = None
    symbol: str | None = None
    signal: str | None = None
    stake: float | None = None
    entry_price: float | None = None
    exit_price: float | None = None
    profit: float | None = None
    result: str | None = None
    balance_after: float | None = None


@dataclass
class MarketEvent(DetailedEvent):
    """Market data event"""

    symbol: str | None = None
    price: float | None = None
    streak: int | None = None
    latency_ms: float | None = None
    tick_interval_ms: float | None = None


@dataclass
class SystemEvent(DetailedEvent):
    """System/performance event"""

    cpu_usage: float | None = None
    memory_usage: float | None = None
    uptime_seconds: float | None = None
    active_connections: int | None = None


# ==================== EVENT STORAGE MANAGER ====================


class EventStorageManager:
    """Manages event storage with consistent schema"""

    def __init__(self, worker_id: str, logger: logging.Logger | None = None):
        self.worker_id = worker_id
        self.logger = logger
        self.event_count = 0
        self.start_time = utc_now()
        self._event_queue = asyncio.Queue()
        self._is_processing = False
        self._storage_task = None

    async def start(self):
        """Start background event processing"""
        if not self._is_processing:
            self._is_processing = True
            self._storage_task = asyncio.create_task(self._process_events())

    async def stop(self):
        """Stop background event processing"""
        self._is_processing = False
        if self._storage_task:
            self._storage_task.cancel()
            await asyncio.gather(self._storage_task, return_exceptions=True)

    async def _process_events(self):
        """Process events from queue"""
        while self._is_processing:
            try:
                event = await self._event_queue.get()
                await self._store_event(event)
                self._event_queue.task_done()
            except asyncio.CancelledError:
                break
            except Exception as e:  # noqa: BLE001
                if self.logger:
                    self.logger.error(f"Event processing error: {e}")

    async def _store_event(self, event: BaseEvent):
        """Store event in Redis"""
        try:
            # Convert event to dict
            event_dict = event.to_dict()

            # Add metadata
            event_dict["_id"] = (
                f"{self.worker_id}_{self.event_count}_{int(time.time())}"
            )
            event_dict["_processed_at"] = utc_now_iso()
            event_dict["_event_index"] = self.event_count

            self.event_count += 1

            # Store in Redis
            await redis_manager.store_event(
                self.worker_id, event.event_type, event_dict
            )

            if self.logger and event.level != EventLevel.DEBUG.value:
                log_level = getattr(logging, event.level.upper(), logging.INFO)
                self.logger.log(log_level, f"📝 {event.event_type}: {event.message}")

        except Exception as e:  # noqa: BLE001
            if self.logger:
                self.logger.error(f"Failed to store event: {e}")

    async def store_event(self, event: BaseEvent):
        """Queue event for storage"""
        await self._event_queue.put(event)

    # ============ FACTORY METHODS ============

    async def system_event(
        self,
        event_type: str,
        level: EventLevel,
        message: str,
        title: str | None = None,
        description: str | None = None,
        data: dict | None = None,
        **kwargs,
    ):
        """Create and store a system event"""
        event = SystemEvent(
            worker_id=self.worker_id,
            event_type=f"system_{event_type}",
            category=EventCategory.SYSTEM.value,
            level=level.value,
            timestamp=utc_now_iso(),
            message=message,
            title=title,
            description=description,
            data=data,
            **kwargs,
        )
        await self.store_event(event)
        return event

    async def config_event(
        self,
        event_type: str,
        level: EventLevel,
        message: str,
        title: str | None = None,
        description: str | None = None,
        data: dict | None = None,
    ):
        """Create and store a configuration event"""
        event = DetailedEvent(
            worker_id=self.worker_id,
            event_type=f"config_{event_type}",
            category=EventCategory.CONFIGURATION.value,
            level=level.value,
            timestamp=utc_now_iso(),
            message=message,
            title=title,
            description=description,
            data=data,
        )
        await self.store_event(event)
        return event

    async def connection_event(
        self,
        event_type: str,
        level: EventLevel,
        message: str,
        title: str | None = None,
        description: str | None = None,
        data: dict | None = None,
        duration_ms: float | None = None,
    ):
        """Create and store a connection event"""
        event = DetailedEvent(
            worker_id=self.worker_id,
            event_type=f"connection_{event_type}",
            category=EventCategory.CONNECTION.value,
            level=level.value,
            timestamp=utc_now_iso(),
            message=message,
            title=title,
            description=description,
            data=data,
            duration_ms=duration_ms,
        )
        await self.store_event(event)
        return event

    async def trade_event(
        self,
        event_type: str,
        level: EventLevel,
        message: str,
        title: str | None = None,
        description: str | None = None,
        trade_id: str | None = None,
        symbol: str | None = None,
        signal: str | None = None,
        stake: float | None = None,
        entry_price: float | None = None,
        exit_price: float | None = None,
        profit: float | None = None,
        result: str | None = None,
        balance_after: float | None = None,
        data: dict | None = None,
    ):
        """Create and store a trade event"""
        event = TradeEvent(
            worker_id=self.worker_id,
            event_type=f"trade_{event_type}",
            category=EventCategory.TRADE.value,
            level=level.value,
            timestamp=utc_now_iso(),
            message=message,
            title=title,
            description=description,
            trade_id=trade_id,
            symbol=symbol,
            signal=signal,
            stake=stake,
            entry_price=entry_price,
            exit_price=exit_price,
            profit=profit,
            result=result,
            balance_after=balance_after,
            data=data,
        )
        await self.store_event(event)
        return event

    async def market_event(
        self,
        event_type: str,
        level: EventLevel,
        message: str,
        title: str | None = None,
        description: str | None = None,
        symbol: str | None = None,
        price: float | None = None,
        streak: int | None = None,
        latency_ms: float | None = None,
        tick_interval_ms: float | None = None,
        data: dict | None = None,
    ):
        """Create and store a market event"""
        event = MarketEvent(
            worker_id=self.worker_id,
            event_type=f"market_{event_type}",
            category=EventCategory.MARKET.value,
            level=level.value,
            timestamp=utc_now_iso(),
            message=message,
            title=title,
            description=description,
            symbol=symbol,
            price=price,
            streak=streak,
            latency_ms=latency_ms,
            tick_interval_ms=tick_interval_ms,
            data=data,
        )
        await self.store_event(event)
        return event

    async def martingale_event(
        self,
        event_type: str,
        level: EventLevel,
        message: str,
        title: str | None = None,
        description: str | None = None,
        data: dict | None = None,
    ):
        """Create and store a martingale event"""
        event = DetailedEvent(
            worker_id=self.worker_id,
            event_type=f"martingale_{event_type}",
            category=EventCategory.MARTINGALE.value,
            level=level.value,
            timestamp=utc_now_iso(),
            message=message,
            title=title,
            description=description,
            data=data,
        )
        await self.store_event(event)
        return event

    async def stats_event(
        self,
        event_type: str,
        level: EventLevel,
        message: str,
        title: str | None = None,
        description: str | None = None,
        data: dict | None = None,
    ):
        """Create and store a statistics event"""
        event = DetailedEvent(
            worker_id=self.worker_id,
            event_type=f"stats_{event_type}",
            category=EventCategory.STATISTICS.value,
            level=level.value,
            timestamp=utc_now_iso(),
            message=message,
            title=title,
            description=description,
            data=data,
        )
        await self.store_event(event)
        return event

    async def error_event(
        self,
        event_type: str,
        level: EventLevel,
        message: str,
        title: str | None = None,
        description: str | None = None,
        error: str | None = None,
        traceback: str | None = None,
        data: dict | None = None,
    ):
        """Create and store an error event"""
        error_data = data or {}
        if error:
            error_data["error"] = error
        if traceback:
            error_data["traceback"] = traceback

        event = DetailedEvent(
            worker_id=self.worker_id,
            event_type=f"error_{event_type}",
            category=EventCategory.ERROR.value,
            level=level.value,
            timestamp=utc_now_iso(),
            message=message,
            title=title,
            description=description,
            data=error_data,
        )
        await self.store_event(event)
        return event


# ==================== TERMINAL COLORS ====================


class C:
    RESET = "\033[0m"
    BOLD = "\033[1m"
    DIM = "\033[2m"
    ITALIC = "\033[3m"
    UNDERLINE = "\033[4m"
    GREEN = "\033[38;5;46m"
    RED = "\033[38;5;196m"
    YELLOW = "\033[38;5;220m"
    CYAN = "\033[38;5;51m"
    BLUE = "\033[38;5;33m"
    MAGENTA = "\033[38;5;201m"
    GREY = "\033[38;5;244m"
    WHITE = "\033[38;5;255m"
    ORANGE = "\033[38;5;208m"
    PINK = "\033[38;5;205m"
    PURPLE = "\033[38;5;129m"

    @staticmethod
    def pl(value):
        color = C.GREEN if value > 0 else C.RED if value < 0 else C.GREY
        sign = "+" if value > 0 else ""
        return f"{color}{sign}{value:.2f}{C.RESET}"


class ColorFormatter(logging.Formatter):
    """Custom formatter with timestamp and colors"""

    LEVEL_COLORS = {  # noqa: RUF012
        logging.DEBUG: C.GREY,
        logging.INFO: C.WHITE,
        logging.WARNING: C.YELLOW,
        logging.ERROR: C.RED,
        logging.CRITICAL: C.RED + C.BOLD,
    }

    def formatTime(self, record, datefmt=None):
        """Format timestamp as HH:MM:SS.mmm"""
        ct = datetime.fromtimestamp(record.created, EAT)
        return ct.strftime("%H:%M:%S.%f")[:-3]

    def format(self, record):
        """Format log record with timestamp and level"""
        # Get timestamp
        timestamp = f"{C.GREY}{self.formatTime(record)}{C.RESET}"

        # Get level with color
        level_color = self.LEVEL_COLORS.get(record.levelno, C.WHITE)
        level = f"{level_color}{record.levelname:<8}{C.RESET}"

        # Get message
        message = record.getMessage()

        # Return formatted line
        return f"{timestamp} {level} {message}"


# ==================== SESSION P&L TRACKER ====================


class SessionStats:
    def __init__(self, initial_balance=15.0, currency="USD"):
        self.initial_balance = initial_balance
        self.currency = currency
        self.net_pl = 0.0
        self.wins = 0
        self.losses = 0
        self.voids = 0
        self.trades = 0
        self.start_time = utc_now()
        self.trade_history = []
        self.pending_trades = {}
        self.consecutive_wins = 0
        self.consecutive_losses = 0
        self.max_consecutive_wins = 0
        self.max_consecutive_losses = 0
        self.max_drawdown = 0.0
        self.peak_balance = initial_balance
        self.min_balance = initial_balance
        self.max_net_pl = 0.0
        self.min_net_pl = 0.0
        self.inverted_trades = 0
        self.inverted_wins = 0
        self.inverted_losses = 0
        self.inverted_voids = 0
        self.inverted_net_pl = 0.0
        self.event_manager = None

    def set_event_manager(self, event_manager):
        self.event_manager = event_manager

    def to_state(self):
        """Return the durable portion of the session risk ledger."""
        return {
            "initial_balance": self.initial_balance,
            "currency": self.currency,
            "net_pl": self.net_pl,
            "wins": self.wins,
            "losses": self.losses,
            "voids": self.voids,
            "trades": self.trades,
            "trade_history": self.trade_history,
            "consecutive_wins": self.consecutive_wins,
            "consecutive_losses": self.consecutive_losses,
            "max_consecutive_wins": self.max_consecutive_wins,
            "max_consecutive_losses": self.max_consecutive_losses,
            "max_drawdown": self.max_drawdown,
            "peak_balance": self.peak_balance,
            "min_balance": self.min_balance,
            "max_net_pl": self.max_net_pl,
            "min_net_pl": self.min_net_pl,
            "inverted_trades": self.inverted_trades,
            "inverted_wins": self.inverted_wins,
            "inverted_losses": self.inverted_losses,
            "inverted_voids": self.inverted_voids,
            "inverted_net_pl": self.inverted_net_pl,
        }

    def _rebuild_lifecycle_metrics(self):
        """Rebuild derived extrema and streaks from canonical trade history.

        Voids are neutral and are omitted from the monitoring trade trail, so
        they neither advance nor break a win/loss streak.
        """
        if not self.trade_history:
            return

        running_pl = 0.0
        win_streak = 0
        loss_streak = 0
        max_win_streak = 0
        max_loss_streak = 0
        balances = [float(self.initial_balance)]
        pl_values = [0.0]
        for trade in self.trade_history:
            profit = float(trade.get("profit", 0.0))
            running_pl += profit
            pl_values.append(running_pl)
            balances.append(
                float(trade.get("balance", self.initial_balance + running_pl))
            )
            if profit > 0:
                win_streak += 1
                loss_streak = 0
                max_win_streak = max(max_win_streak, win_streak)
            elif profit < 0:
                loss_streak += 1
                win_streak = 0
                max_loss_streak = max(max_loss_streak, loss_streak)

        self.consecutive_wins = win_streak
        self.consecutive_losses = loss_streak
        self.max_consecutive_wins = max_win_streak
        self.max_consecutive_losses = max_loss_streak
        self.peak_balance = max(balances)
        self.min_balance = min(balances)
        self.max_net_pl = max(pl_values)
        self.min_net_pl = min(pl_values)

    def restore_state(self, state):
        """Restore a previously checkpointed session without replacing hooks."""
        if not isinstance(state, dict):
            raise ConnectionError(error_msg) from e
        for name in (
            "initial_balance",
            "currency",
            "net_pl",
            "wins",
            "losses",
            "voids",
            "trades",
            "trade_history",
            "consecutive_wins",
            "consecutive_losses",
            "max_consecutive_wins",
            "max_consecutive_losses",
            "max_drawdown",
            "peak_balance",
            "min_balance",
            "max_net_pl",
            "min_net_pl",
            "inverted_trades",
            "inverted_wins",
            "inverted_losses",
            "inverted_voids",
            "inverted_net_pl",
        ):
            if name in state:
                setattr(self, name, state[name])

        # These values are derived. Rebuilding every restore repairs stale or
        # historically buggy cached counters without changing trade totals.
        self._rebuild_lifecycle_metrics()

    def get_current_balance(self):
        return self.initial_balance + self.net_pl

    def get_drawdown_percent(self):
        current = self.get_current_balance()
        if self.peak_balance > 0:
            return ((self.peak_balance - current) / self.peak_balance) * 100
        return 0.0

    def record(
        self,
        profit,
        contract_id,
        signal,
        stake,
        entry_price,
        exit_price,
        *,
        status=None,
        raw_signal=None,
        inverted=False,
        autopilot=False,
    ):
        self.net_pl += profit
        self.trades += 1
        if profit > 0:
            self.wins += 1
            self.consecutive_wins += 1
            self.consecutive_losses = 0
            if self.consecutive_wins > self.max_consecutive_wins:
                self.max_consecutive_wins = self.consecutive_wins
        elif profit < 0:
            self.losses += 1
            self.consecutive_wins = 0
            self.consecutive_losses += 1
            if self.consecutive_losses > self.max_consecutive_losses:  # noqa: PLR1730
                self.max_consecutive_losses = self.consecutive_losses
        else:
            # Cancelled/tied/zero-profit contracts are real terminal outcomes,
            # but they must not be treated as risk losses, advance recovery, or
            # split the visible win/loss streak.
            self.voids += 1

        if inverted:
            self.inverted_trades += 1
            self.inverted_net_pl += profit
            if profit > 0:
                self.inverted_wins += 1
            elif profit < 0:
                self.inverted_losses += 1
            else:
                self.inverted_voids += 1

        current_balance = self.get_current_balance()
        if current_balance > self.peak_balance:  # noqa: PLR1730
            self.peak_balance = current_balance
        if current_balance < self.min_balance:
            self.min_balance = current_balance
        if self.net_pl > self.max_net_pl:
            self.max_net_pl = self.net_pl
        if self.net_pl < self.min_net_pl:
            self.min_net_pl = self.net_pl
        drawdown = self.get_drawdown_percent()
        if drawdown > self.max_drawdown:  # noqa: PLR1730
            self.max_drawdown = drawdown

        trade_record = {
            "time": utc_now_iso(),
            "contract_id": contract_id,
            "signal": signal,
            "stake": stake,
            "entry_price": entry_price,
            "exit_price": exit_price,
            "profit": profit,
            "result": status
            or ("WON" if profit > 0 else "LOST" if profit < 0 else "VOID"),
            "balance": current_balance,
            "drawdown": f"{drawdown}%",
            "raw_signal": raw_signal or signal,
            "inverted": bool(inverted),
            "autopilot": bool(autopilot),
        }
        self.trade_history.append(trade_record)

        # Store trade event
        if self.event_manager:
            asyncio.create_task(
                self.event_manager.trade_event(
                    "recorded",
                    EventLevel.TRADE,
                    f"Trade {contract_id} {trade_record['result']}",
                    title=f"Trade {trade_record['result']}",
                    description=f"{signal} trade {trade_record['result']} with profit {profit:.2f}",
                    trade_id=str(contract_id),
                    symbol="R_100",
                    signal=signal,
                    stake=stake,
                    entry_price=entry_price,
                    exit_price=exit_price,
                    profit=profit,
                    result=trade_record["result"],
                    balance_after=current_balance,
                    data={
                        "trade_number": self.trades,
                        "raw_signal": raw_signal or signal,
                        "inverted": bool(inverted),
                    },
                )
            )

    def summary_line(self):
        win_rate = (self.wins / self.trades * 100) if self.trades else 0.0
        pl_color = C.GREEN if self.net_pl >= 0 else C.RED
        active = (
            f" | {C.YELLOW}Active: {len(self.pending_trades)}{C.RESET}"
            if self.pending_trades
            else ""
        )
        dd = (
            f" | {C.RED}DD: {self.max_drawdown:.1f}%{C.RESET}"
            if self.max_drawdown > 0
            else ""
        )
        return (
            f"{C.BOLD}📊 SESSION{C.RESET} | Trades: {C.CYAN}{self.trades}{C.RESET} "
            f"| Wins: {C.GREEN}{self.wins}{C.RESET} | Losses: {C.RED}{self.losses}{C.RESET} "
            f"| Win Rate: {C.CYAN}{win_rate:.1f}%{C.RESET} "
            f"| Net P/L: {pl_color}{C.BOLD}{self.net_pl:+.2f} {self.currency}{C.RESET}"
            f"{active}{dd}"
        ), {
            "trades": self.trades,
            "wins": self.wins,
            "losses": self.losses,
            # Stream raw numbers; formatting belongs to display clients and
            # must not discard precision from monitoring/event data.
            "win_rate": win_rate,
            "net_pl": self.net_pl,
            "drawdown": self.get_drawdown_percent(),
            "active": len(self.pending_trades),
            "balance": self.initial_balance + self.net_pl,
            "max_balance": self.peak_balance,
            "min_balance": self.min_balance,
            "max_pl": round(self.max_net_pl, 10),
            "min_pl": round(self.min_net_pl, 10),
            "max_loss_streak": self.max_consecutive_losses,
            "max_win_streak": self.max_consecutive_wins,
        }

    def detailed_summary(self):
        if not self.trade_history:
            return "No trades executed."

        lines = [
            f"\n{C.BOLD}{C.CYAN}═══════════════════════════════════════════════════════════{C.RESET}",
            f"{C.BOLD}📊 SESSION DETAILED SUMMARY{C.RESET}",
            f"{C.GREY}Started: {self.start_time.astimezone(EAT).strftime('%Y-%m-%d %H:%M:%S')} EAT{C.RESET}",
            f"{C.GREY}Duration: {utc_now() - self.start_time}{C.RESET}",
            "",
            f"{C.BOLD}Performance:{C.RESET}",
            f"  Trades: {self.trades}  Wins: {C.GREEN}{self.wins}{C.RESET}  Losses: {C.RED}{self.losses}{C.RESET}  Win Rate: {C.CYAN}{(self.wins/self.trades*100):.1f}%{C.RESET}",
            f"  Net P/L: {C.pl(self.net_pl)} {self.currency}",
            f"  Current Balance: {C.WHITE}{self.get_current_balance():.2f} {self.currency}{C.RESET}",
            f"  Max Drawdown: {C.RED}{self.max_drawdown:.1f}%{C.RESET}",
            f"  Max Consecutive Losses: {C.RED}{self.max_consecutive_losses}{C.RESET}",
            "",
            f"{C.BOLD}{C.UNDERLINE}Trade History:{C.RESET}",
        ]

        for i, trade in enumerate(self.trade_history, 1):
            result_color = C.GREEN if trade["result"] == "WON" else C.RED
            lines.append(
                f"  #{i:2d} {trade['time'][11:19]} {trade['signal']:4s} "
                f"Stake: {trade['stake']:5.2f}  Entry: {trade['entry_price']:.3f}  "
                f"Exit: {trade['exit_price']:.3f}  {result_color}{trade['result']:4s}{C.RESET}  "
                f"P/L: {C.pl(trade['profit'])}  Bal: {trade['balance']:.2f}"
            )

        lines.append(
            f"{C.CYAN}═══════════════════════════════════════════════════════════{C.RESET}"
        )
        return "\n".join(lines)


# ==================== MARTINGALE MANAGER ====================


class MartingaleManager:
    def __init__(
        self,
        base_stake,
        multiplier=2.0,
        enabled=True,
        max_steps=6,
        max_stake=5000,
        stats=None,
    ):
        self.base_stake = base_stake
        self.multiplier = multiplier
        self.enabled = enabled
        self.max_steps = max_steps
        self.max_stake = max_stake
        self.current_stake = base_stake
        self.step = 0
        self.loss_streak = 0
        self._lock = asyncio.Lock()
        self._pending_stake = None
        self._is_prefetched = False
        self._stopped = False
        self.logger = None
        self.event_manager = None
        self.stats = stats

    def set_logger(self, logger):
        self.logger = logger

    def set_event_manager(self, event_manager):
        self.event_manager = event_manager

    def to_state(self):
        return {
            "base_stake": self.base_stake,
            "multiplier": self.multiplier,
            "enabled": self.enabled,
            "max_steps": self.max_steps,
            "max_stake": self.max_stake,
            "current_stake": self.current_stake,
            "step": self.step,
            "loss_streak": self.loss_streak,
            "pending_stake": self._pending_stake,
            "is_prefetched": self._is_prefetched,
            "stopped": self._stopped,
        }

    def restore_state(self, state):
        if not isinstance(state, dict):
            return
        fields = {
            "base_stake": "base_stake",
            "multiplier": "multiplier",
            "enabled": "enabled",
            "max_steps": "max_steps",
            "max_stake": "max_stake",
            "current_stake": "current_stake",
            "step": "step",
            "loss_streak": "loss_streak",
            "pending_stake": "_pending_stake",
            "is_prefetched": "_is_prefetched",
            "stopped": "_stopped",
        }
        for source, target in fields.items():
            if source in state:
                setattr(self, target, state[source])

    async def get_current_stake(self):
        async with self._lock:
            return self.current_stake

    async def next_stake_async(self):
        async with self._lock:
            if self._stopped:
                if self.logger:
                    self.logger.warning(
                        f"{C.RED}❌ Martingale stopped - max steps reached!{C.RESET}"
                    )
                return None

            if self._pending_stake is not None:
                stake = self._pending_stake
                self._pending_stake = None
                self._is_prefetched = False
                return round(stake, 2)
            return (
                round(self.current_stake, 2)
                if self.current_stake <= self.max_stake
                else self.max_stake
            )

    async def pre_fetch_next_stake(self, currency="USD"):
        async with self._lock:
            if not self.enabled or self._stopped:
                return

            if self.step >= self.max_steps:
                self._stopped = True
                if self.logger:
                    stop_warning = f"{C.RED}🛑 Martingale stopped after {self.max_steps} steps!{C.RESET}"
                    self.logger.warning(stop_warning)

                if self.event_manager:
                    await self.event_manager.martingale_event(
                        "stopped",
                        EventLevel.WARNING,
                        f"Martingale stopped after {self.max_steps} steps",
                        title="Martingale Stopped",
                        description=f"Reached maximum steps ({self.max_steps})",
                        data={"max_steps": self.max_steps, "current_step": self.step},
                    )
                return

            next_stake = round(self.current_stake * self.multiplier, 2)
            if next_stake > self.max_stake:
                if self.logger:
                    cap_warning = f"{C.YELLOW}Martingale stake of {next_stake} exceeds maximum. Capping new stake at {self.max_stake} {currency}{C.RESET}"
                    self.logger.warning(cap_warning)
                next_stake = self.max_stake

            self.current_stake = next_stake
            self._pending_stake = next_stake
            self._is_prefetched = True
            self.step += 1
            self.loss_streak += 1

            if self.logger:
                remaining = self.max_steps - self.step
                self.logger.info(
                    f"{C.ORANGE}📈 Martingale pre-fetched step {self.step}/{self.max_steps}{C.RESET} — "
                    f"next stake ready: {C.ORANGE}{C.BOLD}{next_stake} {currency}{C.RESET} "
                    f"{C.GREY}(loss streak: {self.loss_streak}, {remaining} steps remaining){C.RESET}"
                )

            if self.event_manager:
                await self.event_manager.martingale_event(
                    "prefetched",
                    EventLevel.INFO,
                    f"Martingale step {self.step} prefetched: {next_stake} {currency}",
                    title="Martingale Prefetched",
                    description=f"Step {self.step}/{self.max_steps}",
                    data={
                        "step": self.step,
                        "max_steps": self.max_steps,
                        "stake": next_stake,
                        "currency": currency,
                        "loss_streak": self.loss_streak,
                        "remaining_steps": remaining,
                    },
                )

    async def record_result_async(self, won, currency="USD"):
        if not self.enabled:
            return

        async with self._lock:
            if won:
                if self.step > 0 or self._is_prefetched:
                    if self.logger:
                        self.logger.info(
                            f"{C.GREEN}🔁 Martingale reset{C.RESET} — win recovered the drawdown, "
                            f"back to base stake ({C.BOLD}{self.base_stake} {currency}{C.RESET})."
                        )
                    if self.event_manager:
                        await self.event_manager.martingale_event(
                            "reset",
                            EventLevel.SUCCESS,
                            f"Martingale reset to base stake: {self.base_stake} {currency}",
                            title="Martingale Reset",
                            description="Win recovered drawdown",
                            data={
                                "base_stake": self.base_stake,
                                "currency": currency,
                                "previous_step": self.step,
                                "loss_streak": self.loss_streak,
                            },
                        )
                self.current_stake = self.base_stake
                self.step = 0
                self.loss_streak = 0
                self._pending_stake = None
                self._is_prefetched = False
                self._stopped = False

                if self.stats.net_pl < 0:
                    self.current_stake = round(
                        self.base_stake * 1.75 + abs(self.stats.net_pl), 2
                    )
                    if self.logger:
                        self.logger.info(
                            f"{C.YELLOW}🔁 Martingale reset UNDONE{C.RESET} — Net PL is {self.stats.net_pl} {currency}, "
                            f"To recover, martingale is set to { self.current_stake} from base stake = ({C.BOLD}{self.base_stake} {currency}{C.RESET})."
                        )
                    if self.event_manager:
                        await self.event_manager.martingale_event(
                            "reset",
                            EventLevel.WARNING,
                            "Martingale reset UNDONE!",
                            title="Martingale reset UNDONE",
                            description=f"To recover DD of {round(self.stats.net_pl, 2)}{currency}, current stake is set to { self.current_stake}{currency} [self.base_stake * 1.75 + abs(self.stats.net_pl)] from base stake of {self.base_stake}{currency}.",
                            data={
                                "base_stake": self.base_stake,
                                "currency": currency,
                                "previous_step": self.step,
                                "loss_streak": self.loss_streak,
                            },
                        )

                return

            self._pending_stake = None
            self._is_prefetched = False

            if self.step >= self.max_steps:
                self._stopped = True
                if self.logger:
                    self.logger.warning(
                        f"{C.RED}🛑 Martingale reached max steps ({self.max_steps})!{C.RESET}"
                    )
                if self.event_manager:
                    await self.event_manager.martingale_event(
                        "max_steps_reached",
                        EventLevel.WARNING,
                        f"Martingale reached max steps ({self.max_steps})",
                        title="Max Steps Reached",
                        description="No more trades allowed",
                        data={"max_steps": self.max_steps, "step": self.step},
                    )

    def status_tag(self):
        if not self.enabled:
            return f"{C.GREY}[Flat Stake]{C.RESET}"
        if self._stopped:
            return f"{C.RED}[STOPPED]{C.RESET}"
        if self._is_prefetched or self._pending_stake is not None:
            return f"{C.ORANGE}[Pre-fetched x{self.step}]{C.RESET}"
        if self.step == 0:
            return f"{C.GREEN}[Base]{C.RESET}"
        return (
            f"{C.ORANGE}[Martingale x{self.step}]{C.RESET}",
            f"[Martingale x{self.step}]",
        )


# ==================== PERSISTENT TRADE MANAGER ====================


class PersistentTradeManager:
    def __init__(self, config: dict, logger, stats, martingale, control=None):
        self.config = config
        self.logger = logger
        self.stats = stats
        self.martingale = martingale
        self.control = control
        self.execution_client = None
        self.polling_client = None
        self.lock = asyncio.Lock()
        self._execution_client_lock = asyncio.Lock()
        self._polling_client_lock = asyncio.Lock()
        self.pending_trades = asyncio.Queue()
        self.last_trade_time = 0
        self.heartbeat_task = None
        self.reconnect_attempts = 0
        self._is_closing = False
        self._trade_lock = asyncio.Lock()
        self._accounting_lock = asyncio.Lock()
        self._pending_contracts = {}
        self._resolution_tasks = {}
        self._reconciliation_required = set()
        self._accounted_contracts = set()
        self._accepting_trades = True
        self._ledger_available = True
        self._execution_uncertain = False
        self._risk_revision = 0
        self._restoration_complete = False
        self._lease_owner = config.get("_lease_owner")
        self._api_limiter = AsyncRateLimiter(
            rate=int(config.get("api_requests_per_second", 5)), period=1.0
        )
        self._heartbeat_failures = 0
        self.event_manager = None
        self.purchase_failed = False
        self.stop_loss_hit = False

    def set_event_manager(self, event_manager):
        self.event_manager = event_manager

    @property
    def worker_id(self):
        if self.event_manager:
            return self.event_manager.worker_id
        return self.config.get("worker_id")

    @property
    def has_unsettled_contracts(self):
        return bool(self.stats.pending_trades or self._pending_contracts)

    @property
    def risk_circuit_open(self):
        return (
            not self._accepting_trades
            or not self._ledger_available
            or self._execution_uncertain
            or bool(self._reconciliation_required)
            or self.has_unsettled_contracts
        )

    async def _create_client(self, label="client"):
        client = None
        try:
            # OTP/account discovery uses requests; keep it off the event loop so
            # a slow REST dependency cannot freeze ticks and settlement tasks.
            ws_url = await asyncio.to_thread(
                get_ws_url,
                account_type=self.config.get("account_type", "demo"),
                token=self.config["api_token"],
                app_id=self.config.get("app_id", "1089"),
            )
            client = DerivClient(ws_url)
            await client.connect()

            if self.event_manager:
                await self.event_manager.connection_event(
                    "created",
                    EventLevel.SUCCESS,
                    f"{label} client created",
                    title=f"{label} Client Created",
                    description=f"Successfully created {label} client",
                    data={"label": label},
                )
            return client
        except asyncio.CancelledError:
            if client is not None:
                await client.close()
            raise
        except Exception as e:  # noqa: BLE001
            if client is not None:
                await client.close()
            self.logger.error(f"{C.RED}❌ Failed to create {label}: {e}{C.RESET}")
            if self.event_manager:
                await self.event_manager.error_event(
                    "client_creation",
                    EventLevel.ERROR,
                    f"Failed to create {label} client",
                    title="Client Creation Failed",
                    description=str(e),
                    error=str(e),
                    data={"label": label},
                )
            return None

    async def _api_send(self, client, payload, *, timeout=None):
        await self._api_limiter.acquire()
        return await client.send(payload, timeout=timeout)

    async def _api_subscribe(self, client, payload):
        await self._api_limiter.acquire()
        return await client.subscribe(payload)

    async def _api_ping(self, client, *, timeout=3.0):
        await self._api_limiter.acquire()
        return await client.ping(timeout=timeout)

    async def _retry_financial_write(self, operation, description):
        """Retry an idempotent ledger mutation until durable or lease loss."""
        delay = 0.5
        while not self._is_closing:
            try:
                result = await operation()
                self._ledger_available = True
                return result
            except (LeaseLostError, asyncio.CancelledError):
                self._ledger_available = False
                raise
            except Exception:  # noqa: BLE001
                self._ledger_available = False
                self.logger.exception("%s; retrying", description)
                await asyncio.sleep(delay)
                delay = min(30.0, delay * 2)
        raise asyncio.CancelledError

    @staticmethod
    def _retry_with_jitter(delay):
        return delay * random.uniform(0.85, 1.15)

    async def ensure_execution_client(self):
        if self._is_closing:
            return None
        if self.execution_client and self.execution_client.is_connected:
            return self.execution_client

        async with self._execution_client_lock:
            if self.execution_client and self.execution_client.is_connected:
                return self.execution_client
            old_client = self.execution_client
            self.execution_client = None
            if old_client:
                await old_client.close()
            self.execution_client = await self._create_client("execution")
            if self.execution_client:
                self.logger.info(f"{C.GREEN}✅ Execution client ready.{C.RESET}")
                if self.event_manager:
                    await self.event_manager.connection_event(
                        "execution_ready",
                        EventLevel.SUCCESS,
                        "Execution client ready",
                        title="Execution Client Ready",
                        description="Connected and ready for trading",
                    )
            return self.execution_client

    async def ensure_polling_client(self):
        if self._is_closing:
            return None
        if self.polling_client and self.polling_client.is_connected:
            return self.polling_client

        async with self._polling_client_lock:
            if self.polling_client and self.polling_client.is_connected:
                return self.polling_client
            old_client = self.polling_client
            self.polling_client = None
            if old_client:
                await old_client.close()
            self.polling_client = await self._create_client("polling")
            if self.polling_client:
                self.logger.info(f"{C.GREEN}✅ Polling client ready.{C.RESET}")
                if self.event_manager:
                    await self.event_manager.connection_event(
                        "polling_ready",
                        EventLevel.SUCCESS,
                        "Polling client ready",
                        title="Polling Client Ready",
                        description="Connected and ready for settlement subscriptions",
                    )
            return self.polling_client

    async def _invalidate_polling_client(self, failed_client):
        """Close a failed shared client once without clobbering a replacement."""
        async with self._polling_client_lock:
            if failed_client is not self.polling_client:
                return
            self.polling_client = None
            if failed_client:
                await failed_client.close()

    async def _invalidate_execution_client(self, failed_client):
        async with self._execution_client_lock:
            if failed_client is not self.execution_client:
                return
            self.execution_client = None
            if failed_client:
                await failed_client.close()

    async def heartbeat(self):
        consecutive_failures = 0
        max_consecutive_failures = 3
        heartbeat_count = 0

        while not self._is_closing:
            await asyncio.sleep(self.config.get("heartbeat_interval", 5))
            if self._is_closing:
                break

            heartbeat_count += 1
            try:
                exec_ok = False
                if self.execution_client and self.execution_client.ws:
                    checked_client = self.execution_client
                    exec_ok = await self._api_ping(checked_client)
                    if not exec_ok:
                        self.logger.warning(
                            f"{C.YELLOW}⚠️ Execution client ping failed, reconnecting...{C.RESET}"
                        )
                        await self._invalidate_execution_client(checked_client)
                        exec_ok = await self.ensure_execution_client() is not None
                else:
                    exec_ok = await self.ensure_execution_client() is not None

                poll_ok = False
                if self.polling_client and self.polling_client.is_connected:
                    checked_client = self.polling_client
                    poll_ok = await self._api_ping(checked_client)
                    if not poll_ok:
                        self.logger.warning(
                            f"{C.YELLOW}⚠️ Polling client ping failed, reconnecting...{C.RESET}"
                        )
                        await self._invalidate_polling_client(checked_client)
                        await self.ensure_polling_client()
                else:
                    poll_ok = await self.ensure_polling_client() is not None

                if exec_ok and poll_ok:
                    consecutive_failures = 0
                    self._heartbeat_failures = 0

                    # Store heartbeat success periodically
                    if heartbeat_count % 10 == 0 and self.event_manager:
                        await self.event_manager.system_event(
                            "heartbeat",
                            EventLevel.DEBUG,
                            f"Heartbeat {heartbeat_count} successful",
                            data={"heartbeat_count": heartbeat_count},
                        )

            except asyncio.CancelledError:
                break
            except Exception as e:  # noqa: BLE001
                consecutive_failures += 1
                self._heartbeat_failures += 1
                self.logger.warning(
                    f"{C.YELLOW}⚠️ Heartbeat warning ({consecutive_failures}): {str(e)[:50]}{C.RESET}"
                )

                if consecutive_failures >= max_consecutive_failures:
                    self.logger.warning(
                        f"{C.YELLOW}🔄 Multiple heartbeat failures, forcing reconnect...{C.RESET}"
                    )
                    if self.event_manager:
                        await self.event_manager.error_event(
                            "heartbeat_failure",
                            EventLevel.WARNING,
                            f"Multiple heartbeat failures ({consecutive_failures})",
                            title="Heartbeat Failure",
                            description="Forcing reconnection",
                            data={"failures": consecutive_failures},
                        )
                    await self._invalidate_execution_client(self.execution_client)
                    await self._invalidate_polling_client(self.polling_client)
                    await self.ensure_execution_client()
                    await self.ensure_polling_client()
                    consecutive_failures = 0

    async def execute_trade_instant(
        self,
        signal,
        stake,
        symbol,
        currency,
        raw_signal=None,
        inverted=False,
        autopilot_prediction=None,
    ):
        start_time = time.time()

        client = await self.ensure_execution_client()
        if client is None:
            return None, None

        proposal_payload = {
            "proposal": 1,
            "amount": stake,
            "basis": "stake",
            "contract_type": signal,
            "currency": currency,
            "duration": self.config.get("contract_duration", 5),
            "duration_unit": "t",
            "underlying_symbol": symbol,
        }
        # True means the broker may have accepted a durably journaled buy.
        # It is cleared only by an explicit rejection or by capturing the
        # broker contract ID, never merely because a response frame arrived.
        buy_may_have_executed = False
        proposal_id = None

        try:
            proposal_start = time.time()
            proposal_res = await self._api_send(client, proposal_payload)
            proposal_time = (time.time() - proposal_start) * 1000

            if "error" in proposal_res:
                error_msg = proposal_res["error"].get("message", "Unknown error")
                self.logger.error(f"{C.RED}❌ Proposal failed: {error_msg}{C.RESET}")
                if self.event_manager:
                    await self.event_manager.error_event(
                        "proposal_failed",
                        EventLevel.ERROR,
                        f"Proposal failed: {error_msg}",
                        title="Proposal Failed",
                        description=f"Failed to get proposal for {signal}",
                        error=error_msg,
                        data={"signal": signal, "stake": stake, "symbol": symbol},
                    )
                return None, None

            proposal_data = proposal_res.get("proposal", {})
            proposal_id = proposal_data.get("id")

            entry_price = proposal_data.get("entry_spot")
            if entry_price is None:
                entry_price = proposal_data.get("spot")
            if entry_price is None:
                entry_price = proposal_data.get("quote")
            if entry_price is None:
                entry_price = 0.0

            if not proposal_id:
                return None, None

            intent_id = str(uuid.uuid4())
            order_intent = {
                "intent_id": intent_id,
                "proposal_id": proposal_id,
                "signal": signal,
                "raw_signal": raw_signal or signal,
                "inverted": bool(inverted),
                "autopilot": autopilot_prediction in {"P", "L"},
                "autopilot_prediction": autopilot_prediction,
                "symbol": symbol,
                "currency": currency,
                "stake": stake,
                "entry_price": entry_price,
                "created_at": utc_now_iso(),
                "created_epoch": time.time(),
                "state": "buy_submitting",
                "risk_state": self._risk_state(),
            }
            if not self.worker_id:
                raise LedgerError("Cannot trade without a durable worker ID")
            if not self._lease_owner:
                raise LeaseLostError("Cannot trade without a worker lease")
            await redis_manager.assert_worker_lease(self.worker_id, self._lease_owner)

            async def journal_intent():
                await redis_manager.save_recovery_metadata(
                    self.worker_id,
                    {
                        "config": {
                            key: value
                            for key, value in self.config.items()
                            if not key.startswith("_")
                        }
                    },
                    lease_owner=self._lease_owner,
                )
                await redis_manager.save_worker_risk_state(
                    self.worker_id,
                    self._risk_state(),
                    only_if_missing=True,
                    lease_owner=self._lease_owner,
                )
                await redis_manager.save_order_intent(
                    self.worker_id,
                    intent_id,
                    order_intent,
                    lease_owner=self._lease_owner,
                )

            await self._retry_financial_write(
                journal_intent,
                "Cannot journal order intent; purchase remains blocked",
            )

            buy_start = time.time()
            buy_payload = {
                "buy": proposal_id,
                "price": stake,
                "passthrough": {"intent_id": intent_id},
            }
            buy_may_have_executed = True
            buy_res = await self._api_send(client, buy_payload)
            buy_time = (time.time() - buy_start) * 1000

            if "error" in buy_res:
                error_msg = buy_res["error"].get("message", "Unknown error")
                self.logger.error(f"{C.RED}❌ Purchase failed: {error_msg}{C.RESET}")
                if self.event_manager:
                    await self.event_manager.error_event(
                        "purchase_failed",
                        EventLevel.ERROR,
                        f"Purchase failed: {error_msg}",
                        title="Purchase Failed",
                        description=f"Failed to buy contract for {signal}",
                        error=error_msg,
                        data={
                            "signal": signal,
                            "stake": stake,
                            "proposal_id": proposal_id,
                        },
                    )
                self.purchase_failed = True
                buy_may_have_executed = False

                async def close_rejected_intent():
                    return await redis_manager.delete_order_intent(
                        self.worker_id,
                        intent_id,
                        lease_owner=self._lease_owner,
                    )

                await self._retry_financial_write(
                    close_rejected_intent,
                    f"Could not close rejected order intent {intent_id}",
                )
                return None, None

            buy_data = buy_res.get("buy")
            contract_id = (
                buy_data.get("contract_id") if isinstance(buy_data, dict) else None
            )
            if not contract_id:
                transaction_id = (
                    buy_data.get("transaction_id")
                    if isinstance(buy_data, dict)
                    else None
                )
                if transaction_id is not None:
                    order_intent["broker_transaction_id"] = str(transaction_id)
                    order_intent["state"] = "buy_ack_missing_contract_id"

                    async def checkpoint_broker_transaction():
                        return await redis_manager.save_order_intent(
                            self.worker_id,
                            intent_id,
                            order_intent,
                            lease_owner=self._lease_owner,
                        )

                    await self._retry_financial_write(
                        checkpoint_broker_transaction,
                        f"Could not checkpoint broker transaction {transaction_id}",
                    )
                self._execution_uncertain = True
                self.logger.critical(
                    "Buy response did not contain a contract ID; risk is paused"
                )
                return None, None

            # Journal the broker ID immediately. process_trade enriches this
            # checkpoint with the post-prefetch risk snapshot before spawning
            # its resolver.
            pending_record = {
                "contract_id": str(contract_id),
                "intent_id": intent_id,
                "signal": signal,
                "raw_signal": raw_signal or signal,
                "inverted": bool(inverted),
                "autopilot": autopilot_prediction in {"P", "L"},
                "autopilot_prediction": autopilot_prediction,
                "symbol": symbol,
                "currency": currency,
                "stake": stake,
                "entry_price": entry_price,
                "purchased_at": utc_now_iso(),
                "state": "settlement_pending",
                "risk_prefetched": False,
                "pre_trade_risk_state": order_intent["risk_state"],
                "risk_state": self._risk_state(),
            }
            self._pending_contracts[str(contract_id)] = pending_record
            promotion_delay = 0.5
            while not self._is_closing:
                try:
                    # Idempotent Redis Lua: retrying after either a transient
                    # outage or a lost reply cannot duplicate the exposure.
                    await redis_manager.promote_order_intent(
                        self.worker_id,
                        intent_id,
                        contract_id,
                        pending_record,
                        lease_owner=self._lease_owner,
                    )
                    self._ledger_available = True
                    self._reconciliation_required.discard(str(contract_id))
                    break
                except LeaseLostError:
                    self._ledger_available = False
                    self._reconciliation_required.add(str(contract_id))
                    raise
                except Exception as exc:  # noqa: BLE001
                    self._ledger_available = False
                    self._reconciliation_required.add(str(contract_id))
                    self.logger.exception(
                        "Contract %s bought but durable promotion failed; retrying: %s",
                        contract_id,
                        exc,
                    )
                    await asyncio.sleep(promotion_delay)
                    promotion_delay = min(30.0, promotion_delay * 2)
            else:
                raise asyncio.CancelledError
            # The outcome may still be unsettled, but its broker identity is
            # now known and tracked. This is no longer an ambiguous execution.
            buy_may_have_executed = False
            total_time = (time.time() - start_time) * 1000

            self.logger.info(
                f"{C.GREEN}✅ Trade executed!{C.RESET} Contract: {C.CYAN}{contract_id}{C.RESET} "
                f"{C.GREY}| Entry: {C.WHITE}{entry_price:.3f}{C.RESET} "
                f"{C.GREY}| Latency: Proposal {proposal_time:.0f}ms + Buy {buy_time:.0f}ms = {total_time:.0f}ms{C.RESET}"
            )

            if self.event_manager:
                await self.event_manager.trade_event(
                    "executed",
                    EventLevel.TRADE,
                    f"Trade executed: {contract_id}",
                    title="Trade Executed",
                    description=f"{signal} trade executed at {entry_price:.3f}",
                    trade_id=str(contract_id),
                    symbol=symbol,
                    signal=signal,
                    stake=stake,
                    entry_price=entry_price,
                    data={
                        "proposal_time_ms": proposal_time,
                        "buy_time_ms": buy_time,
                        "total_time_ms": total_time,
                    },
                )

            return contract_id, entry_price

        except asyncio.CancelledError:
            if buy_may_have_executed:
                self._execution_uncertain = True
                self.logger.critical(
                    "Buy was cancelled after submission; durable intent requires reconciliation"
                )
            await self._invalidate_execution_client(client)
            raise
        except LeaseLostError:
            self._ledger_available = False
            self._execution_uncertain = True
            await self._invalidate_execution_client(client)
            raise
        except asyncio.TimeoutError:
            if buy_may_have_executed:
                self._execution_uncertain = True
            self.logger.error(
                f"{C.RED}❌ Trade execution timeout - "
                f"{'buy outcome is unknown; risk paused' if buy_may_have_executed else 'connection may be dead'}.{C.RESET}"
            )
            if self.event_manager:
                await self.event_manager.error_event(
                    (
                        "execution_unknown"
                        if buy_may_have_executed
                        else "execution_timeout"
                    ),
                    EventLevel.CRITICAL if buy_may_have_executed else EventLevel.ERROR,
                    (
                        "Buy outcome unknown"
                        if buy_may_have_executed
                        else "Trade execution timeout"
                    ),
                    title=(
                        "Execution Unknown — Risk Paused"
                        if buy_may_have_executed
                        else "Execution Timeout"
                    ),
                    description=(
                        "Broker acceptance must be reconciled before another purchase"
                        if buy_may_have_executed
                        else "Connection may be dead"
                    ),
                    data={
                        "signal": signal,
                        "stake": stake,
                        "symbol": symbol,
                        "proposal_id": proposal_id if buy_may_have_executed else None,
                    },
                )
            await self._invalidate_execution_client(client)
            return None, None
        except Exception as e:  # noqa: BLE001
            if buy_may_have_executed:
                self._execution_uncertain = True
            self.logger.error(f"{C.RED}❌ Trade execution error: {e}{C.RESET}")
            if self.event_manager:
                await self.event_manager.error_event(
                    "execution_error",
                    EventLevel.ERROR,
                    f"Trade execution error: {e!s}",
                    title="Execution Error",
                    description=str(e),
                    error=str(e),
                    data={"signal": signal, "stake": stake},
                )
            await self._invalidate_execution_client(client)
            return None, None

    async def _release_contract_subscription(
        self, client, subscription_id, request_id, request_timeout
    ):
        if client is None:
            return
        try:
            if subscription_id and client.is_connected:
                try:
                    await self._api_send(
                        client,
                        {"forget": subscription_id},
                        timeout=request_timeout,
                    )
                except Exception:  # noqa: BLE001
                    pass
        finally:
            if request_id is not None and hasattr(client, "release_subscription"):
                client.release_subscription(request_id)

    async def poll_contract_status(self, contract_id):
        """Subscribe to settlement and reconcile until the broker confirms it.

        ``poll_timeout`` is now an alert threshold, not a business deadline.
        A network timeout can open the risk circuit, but it can never invent a
        loss or make broker exposure disappear.
        """
        contract_key = str(contract_id)
        loop = asyncio.get_running_loop()
        started_at = loop.time()
        alert_after = float(self.config.get("poll_timeout", 25))
        request_timeout = float(self.config.get("poll_request_timeout", 5.0))
        snapshot_interval = max(
            2.0, float(self.config.get("reconciliation_interval", 5.0))
        )
        max_backoff = max(2.0, float(self.config.get("reconnect_max_delay", 30.0)))
        retry_delay = 1.0
        alert_emitted = False
        subscribed_client = None
        subscription_id = None
        subscription_request_id = None
        update_count = 0

        while not self._is_closing:
            elapsed = loop.time() - started_at
            if elapsed >= alert_after and not alert_emitted:
                alert_emitted = True
                self._reconciliation_required.add(contract_key)
                self.logger.error(
                    f"{C.YELLOW}⚠️ Contract {contract_id} settlement is delayed; "
                    f"new trades are paused while reconciliation continues.{C.RESET}"
                )
                if self.event_manager:
                    await self.event_manager.error_event(
                        "settlement_delayed",
                        EventLevel.CRITICAL,
                        f"Contract {contract_id} still pending after {alert_after:.0f}s",
                        title="Settlement Delayed — Risk Paused",
                        description="Reconciliation remains active; outcome was not guessed",
                        data={
                            "contract_id": contract_key,
                            "alert_after": alert_after,
                        },
                    )

            client = await self.ensure_polling_client()
            if client is None:
                await asyncio.sleep(self._retry_with_jitter(retry_delay))
                retry_delay = min(max_backoff, retry_delay * 2)
                continue

            try:
                if client is not subscribed_client:
                    subscription_request_id = await self._api_subscribe(
                        client,
                        {
                            "proposal_open_contract": 1,
                            "contract_id": contract_id,
                            "subscribe": 1,
                        },
                    )
                    subscribed_client = client
                    subscription_id = None

                response_from_snapshot = False
                try:
                    if hasattr(client, "recv_subscription"):
                        response = await client.recv_subscription(
                            subscription_request_id,
                            timeout=snapshot_interval,
                        )
                    else:
                        # Compatibility for older injected clients. The real
                        # client uses a per-subscription queue.
                        response = await client.recv_streaming(
                            timeout=snapshot_interval
                        )
                except TimeoutError:
                    # A low-rate snapshot closes gaps after silent stream loss.
                    response_from_snapshot = True
                    response = await self._api_send(
                        client,
                        {"proposal_open_contract": 1, "contract_id": contract_id},
                        timeout=request_timeout,
                    )

                update_count += 1
                subscription = response.get("subscription")
                if isinstance(subscription, dict) and subscription.get("id"):
                    subscription_id = subscription["id"]

                outcome = parse_contract_update(response, contract_id)
                if outcome is None:
                    retry_delay = 1.0
                    continue

                await self._release_contract_subscription(
                    client,
                    subscription_id,
                    subscription_request_id,
                    request_timeout,
                )
                subscribed_client = None
                subscription_id = None
                subscription_request_id = None

                self._reconciliation_required.discard(contract_key)
                emoji = "🏆" if outcome.profit > 0 else "❌"
                self.logger.info(
                    f"{emoji} {C.BOLD}CONTRACT {contract_id} RESULT:{C.RESET} "
                    f"{outcome.status} {C.GREY}|{C.RESET} "
                    f"Exit: {outcome.exit_price:.3f} {C.GREY}|{C.RESET} "
                    f"Profit: {C.pl(outcome.profit)} "
                    f"{self.config.get('currency', 'USD')} "
                    f"{C.GREY}(updates: {update_count}){C.RESET}"
                )
                return outcome

            except asyncio.CancelledError:
                await self._release_contract_subscription(
                    subscribed_client,
                    subscription_id,
                    subscription_request_id,
                    request_timeout,
                )
                raise
            except ContractAPIError as exc:
                self.logger.warning(
                    f"{C.YELLOW}⚠️ Contract {contract_id} API error "
                    f"{exc.code}: {exc.message}; retrying.{C.RESET}"
                )
                # An error response to the subscribe request means no stream
                # was established. A fallback-snapshot error must not discard
                # an otherwise live subscription and create a server-side leak.
                if not response_from_snapshot:
                    if subscription_request_id is not None and hasattr(
                        client, "release_subscription"
                    ):
                        client.release_subscription(subscription_request_id)
                    subscribed_client = None
                    subscription_id = None
                    subscription_request_id = None
                if exc.code.lower() == "ratelimit":
                    await asyncio.sleep(self._retry_with_jitter(retry_delay))
                    retry_delay = min(max_backoff, retry_delay * 2)
                else:
                    await asyncio.sleep(min(retry_delay, 5.0))
            except ContractResponseError as exc:
                self.logger.warning(
                    f"{C.YELLOW}⚠️ Ignoring unsafe contract update: {exc}{C.RESET}"
                )
                await asyncio.sleep(min(retry_delay, 5.0))
            except (DerivClientError, TimeoutError, ConnectionError) as exc:
                self.logger.warning(
                    f"{C.YELLOW}🔄 Settlement stream interrupted for "
                    f"{contract_id}: {exc}; reconnecting.{C.RESET}"
                )
                await self._invalidate_polling_client(client)
                if subscription_request_id is not None and hasattr(
                    client, "release_subscription"
                ):
                    client.release_subscription(subscription_request_id)
                subscribed_client = None
                subscription_id = None
                subscription_request_id = None
                await asyncio.sleep(self._retry_with_jitter(retry_delay))
                retry_delay = min(max_backoff, retry_delay * 2)
            except Exception as exc:  # noqa: BLE001
                self.logger.exception(
                    "Unexpected settlement error for contract %s", contract_id
                )
                await self._invalidate_polling_client(client)
                if subscription_request_id is not None and hasattr(
                    client, "release_subscription"
                ):
                    client.release_subscription(subscription_request_id)
                subscribed_client = None
                subscription_id = None
                subscription_request_id = None
                await asyncio.sleep(self._retry_with_jitter(retry_delay))
                retry_delay = min(max_backoff, retry_delay * 2)

        await self._release_contract_subscription(
            subscribed_client,
            subscription_id,
            subscription_request_id,
            request_timeout,
        )
        raise asyncio.CancelledError

    def _risk_state(self):
        return {
            "revision": self._risk_revision,
            "stats": self.stats.to_state(),
            "martingale": self.martingale.to_state(),
            "risk_policy": {
                "take_profit_amount": self.config.get("take_profit_amount"),
                "stop_loss_percent": self.config.get("stop_loss_percent"),
            },
            "checkpointed_at": utc_now_iso(),
        }

    async def _save_pending_contract(self, contract_id, record):
        self._pending_contracts[str(contract_id)] = record
        try:
            await redis_manager.save_pending_contract(
                self.worker_id,
                contract_id,
                record,
                lease_owner=self._lease_owner,
            )
            intent_id = record.get("intent_id")
            if intent_id:
                await redis_manager.delete_order_intent(
                    self.worker_id,
                    intent_id,
                    lease_owner=self._lease_owner,
                )
            self._ledger_available = True
            self._reconciliation_required.discard(str(contract_id))
        except Exception as exc:  # noqa: BLE001
            self._ledger_available = False
            self._reconciliation_required.add(str(contract_id))
            self.logger.exception(
                "Could not persist exposure for contract %s; risk is paused",
                contract_id,
            )
            if self.event_manager:
                await self.event_manager.error_event(
                    "contract_ledger_unavailable",
                    EventLevel.CRITICAL,
                    f"Could not persist contract {contract_id}",
                    title="Contract Ledger Unavailable — Risk Paused",
                    description="No further purchases are allowed until persistence recovers",
                    error=str(exc),
                    data={"contract_id": str(contract_id)},
                )

    async def _checkpoint_prefetched_contract(self, contract_id, record):
        """Persist speculative martingale state with exposure atomically."""
        contract_key = str(contract_id)
        self._pending_contracts[contract_key] = record
        candidate_state = self._risk_state()
        retry_delay = 1.0
        while not self._is_closing:
            try:
                result = await redis_manager.checkpoint_pending_contract(
                    self.worker_id,
                    contract_key,
                    record,
                    candidate_state,
                    self._lease_owner,
                )
                if result == "already_applied":
                    committed = await redis_manager.get_worker_risk_state(
                        self.worker_id
                    )
                    self._restore_risk_state(committed)
                self._ledger_available = True
                self._reconciliation_required.discard(contract_key)
                return
            except LeaseLostError:
                self._ledger_available = False
                self._reconciliation_required.add(contract_key)
                raise
            except RiskRevisionConflict:
                # Compatibility with checkpoints written just before an old
                # client lost the Redis reply: prove that the exact stable
                # transition is already durable before treating it as success.
                committed = await redis_manager.get_worker_risk_state(self.worker_id)
                persisted = await redis_manager.get_pending_contracts(self.worker_id)
                matching = next(
                    (
                        item
                        for item in persisted
                        if str(item.get("contract_id")) == contract_key
                    ),
                    None,
                )
                if (
                    isinstance(committed, dict)
                    and isinstance(matching, dict)
                    and committed.get("revision") == candidate_state.get("revision")
                    and matching.get("risk_checkpoint_id")
                    == record.get("risk_checkpoint_id")
                ):
                    self._restore_risk_state(committed)
                    self._ledger_available = True
                    self._reconciliation_required.discard(contract_key)
                    return
                self._ledger_available = False
                self._reconciliation_required.add(contract_key)
                raise
            except Exception:  # noqa: BLE001
                self._ledger_available = False
                self._reconciliation_required.add(contract_key)
                self.logger.exception(
                    "Could not checkpoint prefetched risk for contract %s; retrying",
                    contract_key,
                )
                await asyncio.sleep(retry_delay)
                retry_delay = min(30.0, retry_delay * 2)
        raise asyncio.CancelledError

    async def _prefetch_and_checkpoint(self, contract_id, record, currency):
        before = self.martingale.to_state()
        await self.martingale.pre_fetch_next_stake(currency)
        record["risk_prefetched"] = True
        changed = self.martingale.to_state() != before
        if changed:
            self._risk_revision += 1
            record.setdefault(
                "risk_checkpoint_id",
                f"prefetch:{self.worker_id}:{contract_id}:{uuid.uuid4()}",
            )
        record["risk_state"] = self._risk_state()
        if changed:
            await self._checkpoint_prefetched_contract(contract_id, record)
        else:
            await self._save_pending_contract(contract_id, record)

    def _schedule_resolution(self, contract_id, signal, stake, entry_price, currency):
        contract_key = str(contract_id)
        existing = self._resolution_tasks.get(contract_key)
        if existing and not existing.done():
            return existing
        task = asyncio.create_task(
            self._resolve_trade(contract_id, signal, stake, entry_price, currency),
            name=f"contract-resolution-{contract_key}",
        )
        self._resolution_tasks[contract_key] = task
        task.add_done_callback(
            lambda completed, key=contract_key: self._resolution_finished(
                key, completed
            )
        )
        return task

    def _resolution_finished(self, contract_key, task):
        if self._resolution_tasks.get(contract_key) is not task:
            return
        self._resolution_tasks.pop(contract_key, None)
        if task.cancelled():
            return
        error = task.exception()
        if error is not None:
            self._reconciliation_required.add(contract_key)
            self.logger.error(
                "Contract reconciliation task %s failed: %s",
                contract_key,
                error,
            )
            if not self._is_closing and contract_key in self._pending_contracts:
                restart = asyncio.create_task(
                    self._restart_resolution(contract_key),
                    name=f"contract-resolution-restart-{contract_key}",
                )
                self._resolution_tasks[contract_key] = restart

    async def _restart_resolution(self, contract_key):
        """Supervise unexpected resolver exits with durable-record replay."""
        current_task = asyncio.current_task()
        try:
            await asyncio.sleep(1.0)
            if self._is_closing:
                return
            record = self._pending_contracts.get(contract_key)
            if not record:
                return
            if self._resolution_tasks.get(contract_key) is current_task:
                self._resolution_tasks.pop(contract_key, None)
            self._schedule_resolution(
                contract_key,
                record.get("signal", "UNKNOWN"),
                float(record.get("stake", 0.0)),
                float(record.get("entry_price", 0.0)),
                record.get("currency", self.config.get("currency", "USD")),
            )
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            self.logger.exception(
                "Could not restart reconciliation for contract %s", contract_key
            )
            if self._resolution_tasks.get(contract_key) is current_task:
                self._resolution_tasks.pop(contract_key, None)
            if not self._is_closing and contract_key in self._pending_contracts:
                replacement = asyncio.create_task(
                    self._restart_resolution(contract_key),
                    name=f"contract-resolution-restart-{contract_key}",
                )
                self._resolution_tasks[contract_key] = replacement

    def _restore_risk_state(self, state):
        if not isinstance(state, dict):
            return
        self._risk_revision = int(state.get("revision", 0))
        self.stats.restore_state(state.get("stats"))
        self.martingale.restore_state(state.get("martingale"))
        policy = state.get("risk_policy")
        if isinstance(policy, dict):
            for key in (
                "take_profit_amount",
                "stop_loss_percent",
            ):
                if policy.get(key) is not None:
                    self.config[key] = policy[key]

    async def _restore_pending_record(self, record):
        contract_id = str(record["contract_id"])
        signal = record.get("signal", "UNKNOWN")
        stake = float(record.get("stake", 0.0))
        entry_price = float(record.get("entry_price", 0.0))
        currency = record.get("currency", self.config.get("currency", "USD"))
        self._pending_contracts[contract_id] = record
        self.stats.pending_trades[contract_id] = {
            "signal": signal,
            "stake": stake,
            "entry": entry_price,
        }
        if not record.get("risk_prefetched"):
            await self._prefetch_and_checkpoint(contract_id, record, currency)

        # A terminal observation can survive a crash before accounting. The
        # resolver will skip broker polling and feed it into ordered accounting.
        self._schedule_resolution(contract_id, signal, stake, entry_price, currency)

    @staticmethod
    def _intent_matches_contract(intent, contract, config):
        passthrough = contract.get("passthrough")
        echo_req = contract.get("echo_req")
        if not isinstance(passthrough, dict) and isinstance(echo_req, dict):
            passthrough = echo_req.get("passthrough")
        correlated_intent = (
            passthrough.get("intent_id") if isinstance(passthrough, dict) else None
        )
        candidate_proposal = contract.get("proposal_id")
        candidate_transaction = contract.get("transaction_id")
        expected_transaction = intent.get("broker_transaction_id")
        authoritative_match = (
            (
                correlated_intent is not None
                and str(correlated_intent) == str(intent.get("intent_id"))
            )
            or (
                candidate_proposal is not None
                and str(candidate_proposal) == str(intent.get("proposal_id"))
            )
            or (
                candidate_transaction is not None
                and expected_transaction is not None
                and str(candidate_transaction) == str(expected_transaction)
            )
        )
        if not authoritative_match:
            # Time/stake uniqueness is not an idempotency key. Another worker
            # or manual trade can be identical, so loose matches remain paused
            # for explicit operator reconciliation.
            return False

        contract_id = contract.get("contract_id") or contract.get("id")
        if contract_id is None:
            return False
        try:
            created = float(intent["created_epoch"])
            purchased = float(
                contract.get("purchase_time")
                or contract.get("date_start")
                or contract.get("start_time")
            )
        except (KeyError, TypeError, ValueError):
            return False
        if not created - 10 <= purchased <= created + 300:
            return False

        expected_stake = float(intent.get("stake", 0.0))
        actual_stake = contract.get("buy_price", contract.get("purchase_price"))
        if actual_stake is None:
            return False
        try:
            if abs(float(actual_stake) - expected_stake) > 0.01:
                return False
        except (TypeError, ValueError):
            return False

        expected_signal = str(intent.get("signal", "")).upper()
        actual_signal = contract.get("contract_type")
        if not actual_signal or str(actual_signal).upper() != expected_signal:
            return False
        expected_symbol = intent.get("symbol")
        actual_symbol = contract.get("underlying_symbol", contract.get("symbol"))
        if not actual_symbol or not expected_symbol or actual_symbol != expected_symbol:
            return False
        expected_currency = intent.get("currency")
        actual_currency = contract.get("currency")
        if expected_currency and actual_currency != expected_currency:
            return False
        return True

    async def _find_contract_for_intent(self, intent):
        """Correlate a lost buy response against open and closed positions.

        A match is promoted only when it is unique. Zero or multiple matches
        remain fail-closed for manual review; they are never guessed away.
        """
        client = await self.ensure_polling_client()
        if client is None:
            return None
        candidates = {}
        portfolio = await self._api_send(
            client,
            {"portfolio": 1},
            timeout=float(self.config.get("poll_request_timeout", 5.0)),
        )
        if "error" in portfolio:
            raise DerivClientError(
                portfolio["error"].get("message", "Portfolio request failed")
            )
        contracts = portfolio.get("portfolio", {}).get("contracts", [])
        for contract in contracts if isinstance(contracts, list) else []:
            if isinstance(contract, dict) and self._intent_matches_contract(
                intent, contract, self.config
            ):
                contract_id = str(contract.get("contract_id") or contract.get("id"))
                candidates[contract_id] = contract

        created = int(float(intent.get("created_epoch", time.time())))
        offset = 0
        while offset < 5000:
            history = await self._api_send(
                client,
                {
                    "profit_table": 1,
                    "date_from": str(max(0, created - 300)),
                    "date_to": str(created + 86400),
                    "limit": 500,
                    "offset": offset,
                    "sort": "ASC",
                },
                timeout=float(self.config.get("poll_request_timeout", 5.0)),
            )
            if "error" in history:
                raise DerivClientError(
                    history["error"].get("message", "Profit table request failed")
                )
            table = history.get("profit_table", {})
            transactions = table.get("transactions", [])
            if not isinstance(transactions, list):
                raise ContractResponseError("Invalid profit-table transactions")
            for contract in transactions:
                if isinstance(contract, dict) and self._intent_matches_contract(
                    intent, contract, self.config
                ):
                    contract_id = str(contract.get("contract_id") or contract.get("id"))
                    candidates[contract_id] = contract
            offset += len(transactions)
            count = int(table.get("count", offset) or offset)
            if not transactions or offset >= count:
                break

        if len(candidates) == 1:
            return next(iter(candidates.keys()))
        if len(candidates) > 1:
            self.logger.critical(
                "Intent %s matches multiple broker contracts; refusing to guess",
                intent.get("intent_id"),
            )
        return None

    async def _reconcile_order_intent(self, intent):
        contract_id = await self._find_contract_for_intent(intent)
        if contract_id is None:
            return None
        record = {
            "contract_id": contract_id,
            "intent_id": intent["intent_id"],
            "signal": intent.get("signal", "UNKNOWN"),
            "raw_signal": intent.get("raw_signal", intent.get("signal", "UNKNOWN")),
            "inverted": bool(intent.get("inverted", False)),
            "autopilot": bool(intent.get("autopilot", False)),
            "autopilot_prediction": intent.get("autopilot_prediction"),
            "symbol": intent.get("symbol", self.config.get("symbol")),
            "currency": intent.get("currency", self.config.get("currency", "USD")),
            "stake": intent.get("stake", 0.0),
            "entry_price": intent.get("entry_price", 0.0),
            "purchased_at": intent.get("created_at"),
            "state": "settlement_pending",
            "risk_prefetched": False,
            "pre_trade_risk_state": intent.get("risk_state"),
            "risk_state": intent.get("risk_state", self._risk_state()),
            "recovered_from_intent": True,
        }
        await redis_manager.promote_order_intent(
            self.worker_id,
            intent["intent_id"],
            contract_id,
            record,
            lease_owner=self._lease_owner,
        )
        self.logger.warning(
            "Recovered broker contract %s from ambiguous buy intent %s",
            contract_id,
            intent["intent_id"],
        )
        return record

    async def restore_pending_contracts(self):
        """Restore canonical risk state and resume every durable exposure."""
        initial_restore = not self._restoration_complete
        records = await redis_manager.get_pending_contracts(self.worker_id)
        intents = await redis_manager.get_order_intents(self.worker_id)
        risk_state = await redis_manager.get_worker_risk_state(self.worker_id)

        snapshots = [
            item.get("risk_state")
            for item in [*records, *intents]
            if isinstance(item.get("risk_state"), dict)
        ]
        # Migration for ledgers created before pending+risk checkpointing was
        # atomic. Select one newest snapshot, never replay every embedded state
        # (which would double-advance a martingale chain).
        candidates = [state for state in [risk_state, *snapshots] if state]
        if candidates:
            selected = max(
                candidates,
                key=lambda state: (
                    int(state.get("revision", 0)),
                    str(state.get("checkpointed_at", "")),
                ),
            )
            selected.setdefault("revision", 0)
            if risk_state != selected:
                await redis_manager.save_worker_risk_state(
                    self.worker_id,
                    selected,
                    only_if_missing=risk_state is None,
                    lease_owner=self._lease_owner,
                )
            risk_state = selected
        if initial_restore:
            self._restore_risk_state(risk_state)

        if records:
            self.logger.warning(
                "%s unsettled contract(s) recovered; new trades remain paused",
                len(records),
            )
        pending_intent_ids = {
            record.get("intent_id") for record in records if record.get("intent_id")
        }
        for intent in intents:
            intent_id = intent.get("intent_id")
            if intent_id in pending_intent_ids:
                await redis_manager.delete_order_intent(
                    self.worker_id,
                    intent_id,
                    lease_owner=self._lease_owner,
                )
                continue
            try:
                recovered = await self._reconcile_order_intent(intent)
            except (DerivClientError, ContractResponseError, TimeoutError) as exc:
                self.logger.warning(
                    "Could not yet reconcile buy intent %s: %s", intent_id, exc
                )
                recovered = None
            if recovered:
                records.append(recovered)

        remaining_intents = await redis_manager.get_order_intents(self.worker_id)
        self._execution_uncertain = bool(remaining_intents)
        if remaining_intents:
            self.logger.critical(
                "%s buy request(s) still have ambiguous broker acceptance; risk is paused",
                len(remaining_intents),
            )
            if self.event_manager:
                await self.event_manager.error_event(
                    "execution_reconciliation_required",
                    EventLevel.CRITICAL,
                    "A previous buy response was lost",
                    title="Execution Reconciliation Required",
                    description="Portfolio/history correlation remains active; no new trades are allowed",
                    data={"intents": remaining_intents},
                )

        seen = set()
        for record in sorted(
            records,
            key=lambda item: (item.get("purchased_at", ""), str(item["contract_id"])),
        ):
            contract_key = str(record["contract_id"])
            if contract_key in seen:
                continue
            seen.add(contract_key)
            await self._restore_pending_record(record)
        self._restoration_complete = True

    async def process_trade(
        self,
        signal,
        symbol,
        currency,
        raw_signal=None,
        inverted=False,
        autopilot_prediction=None,
    ):
        if self._is_closing:
            return

        if self.martingale._stopped:
            self.logger.warning(
                f"{C.RED}❌ Martingale stopped - no more trades allowed.{C.RESET}"
            )
            return

        # This martingale is one sequential risk chain. An unknown or merely
        # unsettled prior outcome must never be overlapped by another purchase.
        if self.risk_circuit_open:
            self.logger.warning(
                f"{C.YELLOW}⚠️ Trade skipped: waiting for broker-confirmed "
                f"settlement of existing exposure.{C.RESET}"
            )
            return

        current_time = time.time()
        if current_time - self.last_trade_time < self.config.get("cooldown_seconds", 6):
            remaining = self.config.get("cooldown_seconds", 6) - (
                current_time - self.last_trade_time
            )
            self.logger.info(
                f"{C.GREY}⏳ Cooldown active ({remaining:.1f}s remaining){C.RESET}"
            )
            return

        drawdown = self.stats.get_drawdown_percent()
        if drawdown > self.config.get("stop_loss_percent", 100):
            self.logger.warning(
                f"{C.RED}🛑 Stop loss triggered! Drawdown: {drawdown:.1f}% > {self.config.get('stop_loss_percent', 100)}%{C.RESET}"
            )
            if self.event_manager:
                await self.event_manager.system_event(
                    "stop_loss_triggered",
                    EventLevel.WARNING,
                    f"Stop loss triggered: {drawdown:.1f}% drawdown",
                    title="Stop Loss Triggered",
                    description="Trading halted due to drawdown",
                    data={
                        "drawdown_percent": drawdown,
                        "stop_loss_percent": self.config.get("stop_loss_percent", 100),
                    },
                )
            self.stop_loss_hit = True
            return

        stake = await self.martingale.next_stake_async()

        if stake is None:
            self.logger.warning(
                f"{C.RED}❌ No stake available - martingale stopped.{C.RESET}"
            )
            return

        async with self._trade_lock:
            self.last_trade_time = time.time()

            sig_color = C.GREEN if signal == "CALL" else C.RED
            self.logger.info(
                f"{C.PURPLE}⚡ EXECUTING{C.RESET} {sig_color}{signal}{C.RESET} at "
                f"{C.BOLD}{stake} {currency}{C.RESET} {self.martingale.status_tag()[0]}"
            )

            # martingale: MartingaleManager = self.martingale

            # if martingale.step == martingale.max_steps - 1:
            #     reverse_signal = {
            #         "CALL": "PUT",
            #         "PUT": "CALL",
            #     }

            #     try:
            #         signal = reverse_signal[signal.upper()]
            #     except KeyError:
            #         raise ValueError(f"Invalid trading signal: {signal!r}")

            #     if self.event_manager:
            #         await self.event_manager.system_event(
            #             "signal_flipped_last_resort",
            #             EventLevel.WARNING,
            #             "Signal reversed final resort before martingale stops",
            #             title="Last resort, too many failures",
            #             description="Signal reversed: Final resort before martingale stops.",
            #             data={
            #                 "current_step": martingale.step,
            #                 "drawdown_percent": drawdown,
            #                 "stop_loss_percent": self.config.get("stop_loss_percent", 100),
            #             },
            #         )

            contract_id, entry_price = await self.execute_trade_instant(
                signal,
                stake,
                symbol,
                currency,
                raw_signal,
                inverted,
                autopilot_prediction,
            )

            if not contract_id:
                self.logger.error(
                    f"{C.RED}❌ Failed to execute {signal} trade.{C.RESET}"
                )
                return

            self.stats.pending_trades[contract_id] = {
                "signal": signal,
                "stake": stake,
                "entry": entry_price,
            }

            pending_record = self._pending_contracts.get(str(contract_id)) or {
                "contract_id": str(contract_id),
                "signal": signal,
                "raw_signal": raw_signal or signal,
                "inverted": bool(inverted),
                "autopilot": autopilot_prediction in {"P", "L"},
                "autopilot_prediction": autopilot_prediction,
                "symbol": symbol,
                "currency": currency,
                "stake": stake,
                "entry_price": entry_price,
                "purchased_at": utc_now_iso(),
                "state": "settlement_pending",
                "risk_prefetched": False,
                "pre_trade_risk_state": self._risk_state(),
            }
            pending_record["risk_state"] = self._risk_state()
            await self._save_pending_contract(contract_id, pending_record)

            try:
                await self._prefetch_and_checkpoint(
                    contract_id, pending_record, currency
                )
            finally:
                # Settlement supervision starts even if a non-financial event
                # sink fails during speculative stake preparation.
                self._schedule_resolution(
                    contract_id, signal, stake, entry_price, currency
                )

    async def _persist_terminal_outcome(self, contract_key, outcome):
        record = self._pending_contracts.get(contract_key)
        if record is None:
            raise LedgerError(
                f"Terminal outcome arrived for unjournaled contract {contract_key}"
            )
        record = dict(record)
        record["state"] = "settlement_observed"
        record["terminal_outcome"] = {
            "status": outcome.status,
            "profit": outcome.profit,
            "exit_price": outcome.exit_price,
            "observed_at": utc_now_iso(),
        }
        await self._save_pending_contract(contract_key, record)

    @staticmethod
    def _outcome_from_record(record):
        terminal = record.get("terminal_outcome")
        if not isinstance(terminal, dict):
            return None
        return ContractOutcome(
            contract_id=str(record["contract_id"]),
            status=str(terminal["status"]),
            profit=float(terminal["profit"]),
            exit_price=float(terminal["exit_price"]),
        )

    async def _emit_accounted_outcome(self, record, outcome):
        contract_key = str(record["contract_id"])
        self.logger.info(self.stats.summary_line()[0])
        if not self.event_manager:
            return
        await self.event_manager.trade_event(
            "resolved",
            EventLevel.TRADE if outcome.profit > 0 else EventLevel.WARNING,
            f"Contract {contract_key} resolved: {outcome.status}",
            title=f"Trade {outcome.status}",
            description=(
                f"Contract {contract_key} {outcome.status} with profit "
                f"{outcome.profit:.2f}"
            ),
            trade_id=contract_key,
            exit_price=outcome.exit_price,
            profit=outcome.profit,
            result=outcome.status,
        )
        await self.event_manager.stats_event(
            "updated",
            EventLevel.INFO,
            f"Stats updated: {self.stats.trades} trades",
            title="Statistics Updated",
            description=f"Trade {contract_key} completed",
            data={
                "total_trades": self.stats.trades,
                "wins": self.stats.wins,
                "losses": self.stats.losses,
                "win_rate": (
                    (self.stats.wins / self.stats.trades * 100)
                    if self.stats.trades
                    else 0
                ),
                "net_pl": self.stats.net_pl,
                "current_balance": self.stats.get_current_balance(),
                "inversion_metrics": {
                    "trades": self.stats.inverted_trades,
                    "wins": self.stats.inverted_wins,
                    "losses": self.stats.inverted_losses,
                    "voids": self.stats.inverted_voids,
                    "net_pl": self.stats.inverted_net_pl,
                    "success_rate": (
                        self.stats.inverted_wins / self.stats.inverted_trades * 100
                        if self.stats.inverted_trades
                        else 0
                    ),
                    "failure_rate": (
                        self.stats.inverted_losses / self.stats.inverted_trades * 100
                        if self.stats.inverted_trades
                        else 0
                    ),
                },
            },
        )

    async def _account_observed_contract(self, record, outcome):
        contract_key = str(record["contract_id"])
        signal = record.get("signal", "UNKNOWN")
        stake = float(record.get("stake", 0.0))
        entry_price = float(record.get("entry_price", 0.0))
        currency = record.get("currency", self.config.get("currency", "USD"))

        while not self._is_closing:
            # Build the next revision once. Transient retries reuse this exact
            # candidate so a lost Redis response cannot double-apply P/L.
            self.stats.record(
                outcome.profit,
                contract_key,
                signal,
                stake,
                entry_price,
                outcome.exit_price,
                status=outcome.status,
                raw_signal=record.get("raw_signal", signal),
                inverted=bool(record.get("inverted", False)),
                autopilot=bool(record.get("autopilot", False)),
            )
            if outcome.profit == 0:
                before_trade = record.get("pre_trade_risk_state")
                if isinstance(before_trade, dict):
                    self.martingale.restore_state(before_trade.get("martingale"))
            else:
                await self.martingale.record_result_async(
                    won=outcome.profit > 0, currency=currency
                )
            self._risk_revision += 1
            candidate_state = self._risk_state()
            outcome_record = {
                "status": outcome.status,
                "profit": outcome.profit,
                "exit_price": outcome.exit_price,
            }
            retry_delay = 1.0

            while not self._is_closing:
                try:
                    result = await redis_manager.complete_pending_contract(
                        self.worker_id,
                        contract_key,
                        outcome_record,
                        candidate_state,
                        lease_owner=self._lease_owner,
                    )
                    if result == "already_accounted":
                        committed = await redis_manager.get_worker_risk_state(
                            self.worker_id
                        )
                        self._restore_risk_state(committed)
                    if (
                        self.config.get("worker_type") == "daemon"
                        and outcome.profit != 0
                    ):
                        appended = await redis_manager.append_daemon_outcome(
                            self.worker_id,
                            contract_key,
                            "P" if outcome.profit > 0 else "L",
                        )
                        if appended and self.event_manager:
                            trail_length = len(
                                await redis_manager.get_daemon_trade_trail()
                            )
                            await self.event_manager.system_event(
                                "daemon_trail_updated",
                                (
                                    EventLevel.SUCCESS
                                    if outcome.profit > 0
                                    else EventLevel.WARNING
                                ),
                                f"Daemon trail appended {'P' if outcome.profit > 0 else 'L'}",
                                title="Daemon Trail Updated",
                                data={
                                    "bit": "P" if outcome.profit > 0 else "L",
                                    "contract_id": contract_key,
                                    "trail_length": trail_length,
                                },
                            )
                    self._accounted_contracts.add(contract_key)
                    self._ledger_available = True
                    self._reconciliation_required.discard(contract_key)
                    self._pending_contracts.pop(contract_key, None)
                    for pending_id in list(self.stats.pending_trades):
                        if str(pending_id) == contract_key:
                            self.stats.pending_trades.pop(pending_id, None)
                    if result == "applied":
                        await self._emit_accounted_outcome(record, outcome)
                        if record.get("autopilot") and outcome.profit != 0:
                            state = (
                                await redis_manager.get_worker_snapshot(self.worker_id)
                                or {}
                            )
                            misses = (
                                int(state.get("autopilot_consecutive_misses", 0)) + 1
                                if outcome.profit < 0
                                else 0
                            )
                            should_block = (
                                misses >= AUTOPILOT_MISS_HORIZON
                                and self.control is not None
                                and self.control.autopilot_auto_signal_block
                            )
                            if should_block and self.control is not None:
                                await self.control.set_signal_block(True)
                            rotation_fields = {}
                            rotated = False
                            previous_window = None
                            toggle_hold_mode = None
                            if self.control is not None:
                                previous_window = self.control.predictor_trail_window
                                window, window_losses, rotated = (
                                    await self.control.record_predictor_result(
                                        outcome.profit
                                    )
                                )
                                rotation_fields = {
                                    "rotate_predictor_trail_window": self.control.rotate_predictor_trail_window,
                                    "predictor_trail_window": window,
                                    "predictor_trail_loss_streak": window_losses,
                                }
                                toggle_hold_mode = alternating_autopilot_loss_mode(
                                    self.stats.trade_history
                                )
                                if toggle_hold_mode is not None:
                                    hold_remaining, hold_inverted = (
                                        await self.control.activate_toggle_hold(
                                            toggle_hold_mode
                                        )
                                    )
                                    rotation_fields.update(
                                        {
                                            "autopilot_toggle_hold_remaining": hold_remaining,
                                            "autopilot_toggle_hold_inverted": hold_inverted,
                                        }
                                    )
                            await redis_manager.save_worker_state(
                                self.worker_id,
                                {
                                    "autopilot_consecutive_misses": misses,
                                    **rotation_fields,
                                    **({"signal_block": True} if should_block else {}),
                                },
                            )
                            if self.event_manager:
                                if rotated:
                                    await self.event_manager.system_event(
                                        "predictor_trail_window_rotated",
                                        EventLevel.WARNING,
                                        f"Predictor trail window rotated from {previous_window} to {window}",
                                        title="Predictor Window Rotated",
                                        data={
                                            **rotation_fields,
                                            "previous_window": previous_window,
                                        },
                                    )
                                if toggle_hold_mode is not None:
                                    await self.event_manager.system_event(
                                        "autopilot_toggle_hold_activated",
                                        EventLevel.WARNING,
                                        "Autopilot detected alternating signal-mode losses; holding its latest mode for the next 3 trades",
                                        title="Autopilot Toggle Hold",
                                        data={
                                            "hold_inverted": toggle_hold_mode,
                                            "hold_trades": hold_remaining,
                                            "contract_id": contract_key,
                                        },
                                    )
                                await self.event_manager.system_event(
                                    "autopilot_miss_streak",
                                    (
                                        EventLevel.WARNING
                                        if misses
                                        else EventLevel.SUCCESS
                                    ),
                                    f"Autopilot miss streak: {misses}/{AUTOPILOT_MISS_HORIZON}",
                                    title="Autopilot Result",
                                    data={
                                        "consecutive_misses": misses,
                                        "horizon": AUTOPILOT_MISS_HORIZON,
                                        "contract_id": contract_key,
                                        "signal_block": should_block,
                                    },
                                )
                                if should_block:
                                    await self.event_manager.system_event(
                                        "autopilot_miss_blocked",
                                        EventLevel.WARNING,
                                        f"Autopilot blocked signals after {misses} consecutive misses",
                                        title="Autopilot Paused",
                                        description="Worker remains running; resume signals manually when ready",
                                        data={
                                            "signal_block": True,
                                            "consecutive_misses": misses,
                                            "horizon": AUTOPILOT_MISS_HORIZON,
                                            "contract_id": contract_key,
                                        },
                                    )
                    return
                except RiskRevisionConflict:
                    # Another valid revision won. Reload canonical state and
                    # rebuild this outcome exactly once on top of it.
                    committed = await redis_manager.get_worker_risk_state(
                        self.worker_id
                    )
                    self._restore_risk_state(committed)
                    break
                except LeaseLostError:
                    self._ledger_available = False
                    self._reconciliation_required.add(contract_key)
                    raise
                except Exception:  # noqa: BLE001
                    self._ledger_available = False
                    self._reconciliation_required.add(contract_key)
                    self.logger.exception(
                        "Settlement confirmed but risk checkpoint failed for %s; retrying",
                        contract_key,
                    )
                    await asyncio.sleep(retry_delay)
                    retry_delay = min(30.0, retry_delay * 2)

        raise asyncio.CancelledError

    async def _drain_observed_outcomes(self):
        """Account terminal observations strictly in purchase order."""
        async with self._accounting_lock:
            while self._pending_contracts and not self._is_closing:
                ordered = sorted(
                    self._pending_contracts.values(),
                    key=lambda item: (
                        item.get("purchased_at", ""),
                        str(item["contract_id"]),
                    ),
                )
                record = ordered[0]
                outcome = self._outcome_from_record(record)
                if outcome is None:
                    return
                await self._account_observed_contract(record, outcome)

    async def _resolve_trade(self, contract_id, signal, stake, entry_price, currency):
        contract_key = str(contract_id)
        try:
            record = self._pending_contracts.get(contract_key, {})
            outcome = self._outcome_from_record(record)
            if outcome is None:
                outcome = await self.poll_contract_status(contract_id)
                await self._persist_terminal_outcome(contract_key, outcome)
            await self._drain_observed_outcomes()
        except asyncio.CancelledError:
            # Preserve both in-memory and durable exposure. Cancellation is
            # operational uncertainty, never a loss.
            self._reconciliation_required.add(contract_key)
            raise

    async def trade_worker(self):
        self.heartbeat_task = asyncio.create_task(self.heartbeat())
        self.logger.info(
            f"{C.GREEN}💓 Heartbeat started (interval: {self.config.get('heartbeat_interval', 5)}s){C.RESET}"
        )

        while not self._is_closing:
            acquired_item = False
            try:
                signal, symbol, currency, raw_signal, inverted, autopilot_prediction = (
                    await self.pending_trades.get()
                )
                acquired_item = True
                await self.process_trade(
                    signal,
                    symbol,
                    currency,
                    raw_signal,
                    inverted,
                    autopilot_prediction,
                )
            except asyncio.CancelledError:
                break
            except Exception as e:  # noqa: BLE001
                self.logger.error(f"{C.RED}❌ Trade worker error: {e}{C.RESET}")
                if self.event_manager:
                    await self.event_manager.error_event(
                        "trade_worker_error",
                        EventLevel.ERROR,
                        f"Trade worker error: {e!s}",
                        title="Trade Worker Error",
                        description=str(e),
                        error=str(e),
                    )
                traceback.print_exc()
            finally:
                if acquired_item:
                    self.pending_trades.task_done()

    def queue_trade(
        self,
        signal,
        symbol,
        currency,
        raw_signal=None,
        inverted=False,
        autopilot_prediction=None,
    ):
        if self._is_closing or not self._accepting_trades:
            return
        if self.martingale._stopped:
            self.logger.warning(
                f"{C.RED}❌ Cannot queue trade - martingale stopped.{C.RESET}"
            )
            return
        self.pending_trades.put_nowait(
            (
                signal,
                symbol,
                currency,
                raw_signal or signal,
                bool(inverted),
                autopilot_prediction,
            )
        )

    async def close(self):
        # Stop new exposure first, but give known contracts a chance to reach a
        # broker-confirmed terminal state before connections are torn down.
        self._accepting_trades = False
        resolution_tasks = [
            task for task in self._resolution_tasks.values() if not task.done()
        ]
        if resolution_tasks:
            shutdown_timeout = float(
                self.config.get("shutdown_reconciliation_timeout", 30.0)
            )
            _, pending = await asyncio.wait(
                resolution_tasks, timeout=max(0.0, shutdown_timeout)
            )
            if pending:
                self.logger.warning(
                    "%s contract reconciliation task(s) handed off to durable recovery",
                    len(pending),
                )

        self._is_closing = True
        for task in list(self._resolution_tasks.values()):
            if not task.done():
                task.cancel()
        if self._resolution_tasks:
            await asyncio.gather(
                *list(self._resolution_tasks.values()), return_exceptions=True
            )

        if self.heartbeat_task:
            self.heartbeat_task.cancel()
            await asyncio.gather(self.heartbeat_task, return_exceptions=True)

        if self.execution_client:
            try:
                await self.execution_client.close()
                self.logger.info(f"{C.GREY}🔌 Execution connection closed.{C.RESET}")
            except Exception:  # noqa: BLE001, S110
                pass

        if self.polling_client:
            try:
                await self.polling_client.close()
                self.logger.info(f"{C.GREY}🔌 Polling connection closed.{C.RESET}")
            except Exception:  # noqa: BLE001, S110
                pass


# ==================== TICK STREAK TRACKER ====================


class TickStreakTracker:
    def __init__(
        self,
        target_streak=4,
        max_allowed_latency_ms=350,
        signal_cooldown=1.0,
        worker_id=None,
    ):
        self.prices = []
        self.timestamps = []
        self.streak = 0
        self.target_streak = target_streak
        self.max_latency = max_allowed_latency_ms
        self.clock_drift_warning_triggered = False
        self.last_signal_time = 0
        self.signal_cooldown = signal_cooldown
        self.logger = None
        self.worker_id = worker_id
        self.event_manager = None

    def set_logger(self, logger):
        self.logger = logger

    def set_event_manager(self, event_manager):
        self.event_manager = event_manager

    async def process_new_tick(
        self, price, server_epoch, martingale, stats, currency="USD", control=None
    ):
        server_epoch_ms = int(server_epoch * 1000)
        local_time_ms = int(time.time() * 1000)
        latency = local_time_ms - server_epoch_ms

        if abs(latency) > 10000 and not self.clock_drift_warning_triggered:
            if self.logger:
                self.logger.warning(
                    f"🚨 {C.YELLOW}SYSTEM CLOCK OUT OF SYNC{C.RESET}: Your local time differs from the "
                    f"server by {C.BOLD}{latency/1000:.1f}s{C.RESET}."
                )
            if self.event_manager:
                await self.event_manager.system_event(
                    "clock_out_of_sync",
                    EventLevel.WARNING,
                    f"System clock out of sync: {latency/1000:.1f}s difference",
                    title="Clock Out of Sync",
                    description="Local time differs significantly from server time",
                    data={"latency_ms": latency, "latency_seconds": latency / 1000},
                )
            self.clock_drift_warning_triggered = True

        if latency > self.max_latency:
            if self.logger:
                self.logger.warning(
                    f"{C.YELLOW}⚠️ Skipping tick ({C.ORANGE}High Latency: {latency}ms{C.RESET})"
                )
            if self.event_manager and latency > self.max_latency * 2:
                await self.event_manager.market_event(
                    "high_latency",
                    EventLevel.WARNING,
                    f"High latency tick skipped: {latency}ms",
                    title="High Latency",
                    description=f"Tick skipped due to latency {latency}ms",
                    price=price,
                    latency_ms=latency,
                    data={"max_latency_ms": self.max_latency},
                )
            return "SKIP_LATENCY"

        if len(self.prices) > 0:
            last_price = self.prices[-1]
            if price > last_price:
                self.streak = self.streak + 1 if self.streak > 0 else 1
            elif price < last_price:
                self.streak = self.streak - 1 if self.streak < 0 else -1
            else:
                self.streak = 0

        self.prices.append(price)
        self.timestamps.append(time.time())
        if len(self.prices) > 20:
            self.prices.pop(0)
            self.timestamps.pop(0)

        if self.streak > 0:
            direction_emoji, dir_color = "📈", C.GREEN
        elif self.streak < 0:
            direction_emoji, dir_color = "📉", C.RED
        else:
            direction_emoji, dir_color = "➡️", C.GREY

        streak_meter = self._streak_meter(dir_color)
        latency_color = C.GREEN if latency < self.max_latency * 0.5 else C.YELLOW

        tick_freq = "N/A"
        tick_interval_ms = None
        if len(self.timestamps) > 1:
            avg_interval = (self.timestamps[-1] - self.timestamps[0]) / (
                len(self.timestamps) - 1
            )
            tick_interval_ms = avg_interval * 1000
            tick_freq = f"{avg_interval*1000:.0f}ms"

        stake = martingale.current_stake
        if martingale._pending_stake is not None:
            stake = martingale._pending_stake

        # Live tick analysis output
        if self.logger:
            self.logger.info(
                f"{dir_color}●{C.RESET} Price: {C.WHITE}{C.BOLD}{price:.3f}{C.RESET}  "
                f"Streak: {dir_color}{self.streak:+d}{C.RESET} {direction_emoji} {streak_meter}  "
                f"{C.GREY}│{C.RESET} Latency: {latency_color}{latency}ms{C.RESET} "
                f"{C.GREY}({tick_freq}){C.RESET}  "
                f"{C.GREY}│{C.RESET} Next Stake: {C.WHITE}{stake:.2f} {currency}{C.RESET} {martingale.status_tag()[0]}  "
                f"{C.GREY}│{C.RESET} {stats.summary_line()[0]}"
            )

        # Store market data periodically
        if self.event_manager:
            predictor_metrics = {
                "rotate_predictor_trail_window": bool(
                    control and control.rotate_predictor_trail_window
                ),
                "predictor_trail_window": (
                    control.predictor_trail_window if control else 3
                ),
                "predictor_trail_loss_streak": (
                    control.predictor_trail_loss_streak if control else 0
                ),
            }
            await self.event_manager.market_event(
                "tick_analysis",
                EventLevel.DEBUG,
                f"Tick analysis: streak={self.streak:+d}, price={price:.3f}",
                symbol="R_100",
                price=price,
                streak=self.streak,
                latency_ms=latency,
                tick_interval_ms=tick_interval_ms,
                data={
                    "stake": stake,
                    "martingale_status": martingale.status_tag()[1],
                    "summary": stats.summary_line()[1],
                    **predictor_metrics,
                },
            )

        current_time = time.time()
        if current_time - self.last_signal_time < self.signal_cooldown:
            return "HOLD"

        if self.streak >= self.target_streak:
            self.last_signal_time = current_time
            return "PUT"
        elif self.streak <= -self.target_streak:
            self.last_signal_time = current_time
            return "CALL"

        return "HOLD"

    def _streak_meter(self, dir_color):
        filled = min(abs(self.streak), self.target_streak)
        empty = self.target_streak - filled
        return f"[{dir_color}{'█' * filled}{C.RESET}{C.GREY}{'░' * empty}{C.RESET}]"


# ==================== BANNER ====================


async def print_banner(config, martingale, event_manager=None, logger=None):
    mg_line = (
        f"{C.GREY}Martingale:{C.RESET} {C.GREEN}ON{C.RESET} (x{config['martingale_multiplier']}, max {config['max_martingale_steps']} steps)"
        if config.get("martingale_enabled", True)
        else f"{C.GREY}Martingale:{C.RESET} {C.RED}OFF{C.RESET} (flat stake)"
    )
    banner = f"""
{C.CYAN}{C.BOLD}══════════════════════════════════════════════════════════
           TICK-STREAK BOT                   
══════════════════════════════════════════════════════════{C.RESET}
{C.GREY}  Symbol:{C.RESET} {C.WHITE}{config['symbol']}{C.RESET}   {C.GREY}Base Stake:{C.RESET} {C.WHITE}{config['base_stake']} {config['currency']}{C.RESET}   {C.GREY}Target Streak:{C.RESET} {C.WHITE}{config['target_streak']}{C.RESET}   {C.GREY}Duration:{C.RESET} {C.WHITE}{config['contract_duration']} ticks{C.RESET}
  {mg_line}
  {C.GREY}Stop Loss:{C.RESET} {C.WHITE}{config.get('stop_loss_percent', 100)}% drawdown{C.RESET}
  {C.GREEN}⚡ FIXED: Martingale Pre-Fetch | Dual Connections | WebSocket Recovery{C.RESET}
  {C.GREY}💓 Heartbeat: {config.get('heartbeat_interval', 5)}s | Max Reconnect: {config.get('max_reconnect_attempts', 5)}{C.RESET}
"""
    print(banner)

    if event_manager:
        await event_manager.config_event(
            "banner_displayed",
            EventLevel.INFO,
            "Bot configuration banner displayed",
            title="Bot Configuration",
            description="Bot started with configuration",
            data={
                "symbol": config["symbol"],
                "base_stake": config["base_stake"],
                "currency": config["currency"],
                "target_streak": config["target_streak"],
                "martingale_enabled": config.get("martingale_enabled", True),
                "martingale_multiplier": config.get("martingale_multiplier", 2.0),
                "max_martingale_steps": config.get("max_martingale_steps", 7),
                "stop_loss_percent": config.get("stop_loss_percent", 100),
                "heartbeat_interval": config.get("heartbeat_interval", 5),
                "max_reconnect_attempts": config.get("max_reconnect_attempts", 5),
            },
        )
        print("🏆 Event stored with consistent schema! 🏆")
    else:
        print("⚠️ Event manager not available - events not persisted")


# ==================== HELPER FUNCTIONS ====================


async def get_account_balance(client):
    res = await client.send({"balance": 1})
    if "error" in res:
        return 0.0
    return float(res.get("balance", {}).get("balance", 0.0))


# ==================== MAIN WORKER FUNCTION ====================


async def run_worker(config, logger=None, worker_id=None, control=None):
    """
    Main worker function that accepts all parameters via config dict.

    control: optional WorkerControl instance. If provided, the caller
    (e.g. PersistentWorker, via an API endpoint) can flip
    control.inverted at any time while this worker is running and the
    tick loop below will start applying it on the very next tick. If
    not provided, a private WorkerControl is created so the worker still
    runs normally (just with no external way to flip it).
    """
    if control is None:
        control = WorkerControl()
    # Preserve the PersistentWorker logger (including its Redis handler). The
    # standalone entry point still receives a normal coloured console logger.
    if logger is None:
        logger_name = f"DerivWorker_{config.get('symbol', 'R_100')}"
        logger = logging.getLogger(logger_name)
        logger.setLevel(logging.INFO)
        for handler in logger.handlers[:]:
            logger.removeHandler(handler)
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(ColorFormatter())
        logger.addHandler(handler)
        logger.propagate = False

    # Extract config with defaults
    api_token = config.get("api_token")
    if not api_token:
        logger.error("Execution stopped: Missing API token in config.")
        return

    symbol = config.get("symbol", "R_100")
    currency = config.get("currency", "USD")
    app_id = config.get("app_id", "1089")
    account_type = config.get("account_type", "demo")
    min_stake = config.get("min_stake", 0.35)
    base_stake = float(config.get("base_stake", 0.35))
    target_streak = config.get("target_streak", 4)
    contract_duration = config.get("contract_duration", 5)
    cooldown_seconds = config.get("cooldown_seconds", 6)
    max_latency_ms = config.get("max_latency_ms", 350)
    martingale_enabled = config.get("martingale_enabled", True)
    martingale_multiplier = config.get("martingale_multiplier", 2.0)
    max_martingale_steps = config.get("max_martingale_steps", 7)
    max_stake = config.get("max_stake", 5000)
    heartbeat_interval = config.get("heartbeat_interval", 5)
    max_reconnect_attempts = config.get("max_reconnect_attempts", 5)
    stop_loss_percent = config.get("stop_loss_percent", 100)
    poll_timeout = config.get("poll_timeout", 25)
    poll_interval = config.get("poll_interval", 0.3)
    poll_request_timeout = config.get("poll_request_timeout", 5.0)
    reconciliation_interval = config.get("reconciliation_interval", 5.0)
    reconnect_max_delay = config.get("reconnect_max_delay", 30.0)
    shutdown_reconciliation_timeout = config.get(
        "shutdown_reconciliation_timeout", 30.0
    )
    signal_cooldown = config.get("signal_cooldown", 1.0)
    take_profit_amount = float(config.get("take_profit_amount", 1.0))
    worker_type = config.get("worker_type", "normal")
    autopilot_trail_window = max(1, int(config.get("autopilot_trail_window", 3)))
    autopilot_performance_trail_window = max(
        1, int(config.get("autopilot_performance_trail_window", 10))
    )
    autopilot_min_daemon_win_rate = min(
        100.0, max(0.0, float(config.get("autopilot_min_daemon_win_rate", 47.0)))
    )

    # Get worker_id from config or generate one
    if not worker_id:
        worker_id = config.get(
            "worker_id",
            f"worker_{eat_now().strftime('%Y%m%d_%H%M%S')}",
        )

    # Initialize event storage manager
    event_manager = EventStorageManager(worker_id, logger)
    await event_manager.start()

    try:
        # Store worker start event
        await event_manager.system_event(
            "worker_start",
            EventLevel.INFO,
            f"Worker {worker_id} starting",
            title="Worker Starting",
            description=f"Worker {worker_id} starting",
            data={
                "symbol": symbol,
                "currency": currency,
                "base_stake": config.get("base_stake"),
                "config": {k: v for k, v in config.items() if k != "api_token"},
            },
        )

        logger.info(
            f"{C.GREY}🚀 Starting worker {worker_id} at {eat_now().strftime('%Y-%m-%d %H:%M:%S')} EAT{C.RESET}"
        )

        # Store worker booting event
        await event_manager.system_event(
            "worker_booting",
            EventLevel.INFO,
            f"Worker thread {worker_id} started",
            title="Worker Booting",
            description=f"Worker thread {worker_id} started at {eat_now().strftime('%Y-%m-%d %H:%M:%S')} EAT",
        )

        # Fetch balance
        logger.info(f"{C.CYAN}💰 Fetching live account balance...{C.RESET}")
        await event_manager.system_event(
            "fetching_balance",
            EventLevel.INFO,
            "Fetching live account balance...",
            title="Fetching Balance",
        )

        balance_client = None
        try:
            balance_client = DerivClient(
                ws_url=await asyncio.to_thread(
                    get_ws_url,
                    account_type=account_type,
                    token=api_token,
                    app_id=app_id,
                )
            )
            await balance_client.connect()
            initial_balance = await get_account_balance(balance_client)
        except Exception as e:  # noqa: BLE001
            error_msg = f"Failed to fetch balance: {e}"
            logger.error(f"{C.RED}❌ {error_msg}{C.RESET}")
            await event_manager.error_event(
                "fetch_balance_failed",
                EventLevel.ERROR,
                error_msg,
                title="Balance Fetch Failed",
                description=error_msg,
                error=str(e),
            )
            raise ConnectionError(error_msg) from e
        finally:
            if balance_client is not None:
                await balance_client.close()

        if initial_balance <= 0:
            error_msg = "Invalid or zero balance returned — aborting."
            logger.error(f"{C.RED}❌ {error_msg}{C.RESET}")
            await event_manager.error_event(
                "invalid_balance",
                EventLevel.ERROR,
                error_msg,
                title="Invalid Balance",
                description=error_msg,
                data={"balance": initial_balance},
            )
            raise RuntimeError(error_msg)

        if base_stake < min_stake:
            warning_msg = f"Configured base stake of {base_stake} {currency} is below the minimum {min_stake} {currency}. Resetting to the minimum."
            logger.warning(warning_msg)
            base_stake = min_stake
            await event_manager.system_event(
                "low_balance_warning",
                EventLevel.WARNING,
                warning_msg,
                title="Low Funds",
                description=warning_msg,
                data={
                    "configured_stake": base_stake,
                    "min_stake": min_stake,
                    "currency": currency,
                },
            )

        full_config = {
            "api_token": api_token,
            "symbol": symbol,
            "currency": currency,
            "app_id": app_id,
            "account_type": account_type,
            "base_stake": base_stake,
            "min_stake": min_stake,
            "target_streak": target_streak,
            "contract_duration": contract_duration,
            "cooldown_seconds": cooldown_seconds,
            "max_latency_ms": max_latency_ms,
            "martingale_enabled": martingale_enabled,
            "martingale_multiplier": martingale_multiplier,
            "max_martingale_steps": max_martingale_steps,
            "max_stake": max_stake,
            "heartbeat_interval": heartbeat_interval,
            "max_reconnect_attempts": max_reconnect_attempts,
            "stop_loss_percent": stop_loss_percent,
            "poll_timeout": poll_timeout,
            "poll_interval": poll_interval,
            "poll_request_timeout": poll_request_timeout,
            "reconciliation_interval": reconciliation_interval,
            "reconnect_max_delay": reconnect_max_delay,
            "shutdown_reconciliation_timeout": shutdown_reconciliation_timeout,
            "signal_cooldown": signal_cooldown,
            "take_profit_amount": take_profit_amount,
            "worker_id": worker_id,
            "_lease_owner": config.get("_lease_owner"),
            "api_requests_per_second": config.get("api_requests_per_second", 5),
            "worker_type": worker_type,
            "autopilot_enabled": bool(config.get("autopilot_enabled", False)),
            "autopilot_trail_window": autopilot_trail_window,
            "rotate_predictor_trail_window": bool(
                config.get("rotate_predictor_trail_window", False)
            ),
        }

        logger.info(
            f"{C.CYAN}📐 Base stake set to {C.BOLD}{base_stake} {currency}{C.RESET}"
        )
        await event_manager.config_event(
            "base_stake_set",
            EventLevel.INFO,
            f"Base stake set to {base_stake} {currency}",
            title="Base Stake Set",
            description="Base stake configured",
            data={
                "base_stake": base_stake,
                "currency": currency,
            },
        )

        # Initialize components
        stats = SessionStats(initial_balance=initial_balance, currency=currency)
        stats.set_event_manager(event_manager)

        logger.info(
            f"{C.GREY}💰 Starting Balance: {stats.initial_balance:.2f} {currency}{C.RESET}"
        )
        await event_manager.stats_event(
            "starting_balance",
            EventLevel.INFO,
            f"Starting Balance: {stats.initial_balance:.2f} {currency}",
            title="Starting Balance",
            description="Initial account balance",
            data={"balance": stats.initial_balance, "currency": currency},
        )

        martingale = MartingaleManager(
            base_stake=base_stake,
            multiplier=martingale_multiplier,
            enabled=martingale_enabled,
            max_steps=max_martingale_steps,
            max_stake=max_stake,
            stats=stats,
        )
        martingale.set_logger(logger)
        martingale.set_event_manager(event_manager)

        await print_banner(
            full_config, martingale, event_manager=event_manager, logger=logger
        )

        await event_manager.system_event(
            "trade_kickoff",
            EventLevel.INFO,
            "Trade has kicked off",
            title=f"Trade Kickoff, targeting {round(take_profit_amount, 2)} {currency}",
            description="Trading session started",
            data={
                "symbol": full_config.get("symbol"),
                "base_stake": full_config.get("base_stake"),
                "target_streak": full_config.get("target_streak"),
                "stop_loss": round(stop_loss_percent / 100 * initial_balance, 2),
                "initial_balance": initial_balance,
            },
        )

        trade_manager = PersistentTradeManager(
            full_config, logger, stats, martingale, control
        )
        trade_manager.set_event_manager(event_manager)

        # A process restart is not a new financial session. Preserve prior
        # drawdown/P&L/martingale state even when no contract is currently open.
        await redis_manager.save_worker_risk_state(
            worker_id,
            trade_manager._risk_state(),
            only_if_missing=True,
            lease_owner=config.get("_lease_owner"),
        )

        logger.info("🔌 Pre-connecting trading connections...")
        execution_client = await trade_manager.ensure_execution_client()
        polling_client = await trade_manager.ensure_polling_client()
        if execution_client is None or polling_client is None:
            await event_manager.error_event(
                "connections_unavailable",
                EventLevel.CRITICAL,
                "Trading connections are unavailable; worker failed closed",
                title="Trading Connections Unavailable",
                description="No purchases will be attempted without settlement monitoring",
            )
            await trade_manager.close()
            raise ConnectionError("Trading connections unavailable")

        await trade_manager.restore_pending_contracts()
        take_profit_amount = float(
            trade_manager.config.get("take_profit_amount", take_profit_amount)
        )
        logger.info(f"{C.GREEN}✅ Trading connections ready.{C.RESET}")

        await event_manager.connection_event(
            "connections_ready",
            EventLevel.SUCCESS,
            "Trading connections ready",
            title="Connections Ready",
            description="Both execution and polling clients are ready",
        )

        worker_task = asyncio.create_task(trade_manager.trade_worker())
        logger.info("🚀 Trade worker started.")

        await event_manager.system_event(
            "trade_worker_started",
            EventLevel.INFO,
            "Trade worker started",
            title="Trade Worker Started",
            description="Trade worker task is running",
        )

        # Connect to tick stream
        ws_url_ticks = await asyncio.to_thread(
            get_ws_url,
            account_type=account_type,
            token=api_token,
            app_id=app_id,
        )
        tick_client = DerivClient(ws_url_ticks)

        try:
            await tick_client.connect()
            logger.info(
                f"{C.GREEN}✅ Streaming connection successfully established.{C.RESET}"
            )

            await event_manager.connection_event(
                "streaming_connected",
                EventLevel.SUCCESS,
                "Streaming connection successfully established",
                title="Streaming Connected",
                description="Tick stream connection established",
            )

            logger.info(f"Subscribing to tick stream for {C.CYAN}{symbol}{C.RESET}...")
            # IMPORTANT: use subscribe() + recv_streaming(), not
            # `tick_client.ws.send(...)` / `async for ... in tick_client.ws`.
            # DerivClient now owns a background reader task that iterates
            # the socket internally; a second consumer iterating
            # `tick_client.ws` directly would race against that reader
            # for every incoming frame.
            tick_subscription_request_id = await trade_manager._api_subscribe(
                tick_client, {"ticks": symbol, "subscribe": 1}
            )

            await event_manager.connection_event(
                "tick_stream_subscribed",
                EventLevel.INFO,
                f"Subscribed to tick stream for {symbol}",
                title="Tick Stream Subscribed",
                description=f"Subscribed to tick stream for {symbol}",
                data={"symbol": symbol},
            )

            tracker = TickStreakTracker(
                target_streak=target_streak,
                max_allowed_latency_ms=max_latency_ms,
                signal_cooldown=signal_cooldown,
                worker_id=worker_id,
            )
            tracker.set_logger(logger)
            tracker.set_event_manager(event_manager)

            last_signal_time = 0

            logger.info(
                f"{C.CYAN}👁️ Now analyzing market... Awaiting {C.BOLD}{target_streak}{C.RESET} tick streak on {C.CYAN}{symbol}{C.RESET}."
            )

            await event_manager.market_event(
                "analyzing_market",
                EventLevel.INFO,
                f"Now analyzing market... Awaiting {target_streak} tick streak on {symbol}.",
                title="Analyzing Market",
                description=f"Monitoring {symbol} for {target_streak} tick streak",
                symbol=symbol,
                data={"target_streak": target_streak},
            )

            consecutive_tick_timeouts = 0
            while True:
                if worker_task.done():
                    worker_task.result()
                    raise RuntimeError("Trade worker exited unexpectedly")
                if not tick_client.is_connected:
                    logger.warning(
                        f"{C.YELLOW}⚠️ Tick stream connection lost. Stopping worker.{C.RESET}"
                    )
                    await event_manager.error_event(
                        "tick_stream_disconnected",
                        EventLevel.WARNING,
                        "Tick stream connection lost",
                        title="Tick Stream Disconnected",
                        description="Worker stopping due to lost tick stream connection",
                    )
                    raise DerivConnectionError("Tick stream connection lost")

                if (
                    worker_type != "daemon"
                    and trade_manager.stats.net_pl >= take_profit_amount
                ):
                    await event_manager.system_event(
                        "worker_shutdown_due_to_target_profit_reached",
                        EventLevel.SUCCESS,
                        "Worker shutting down: Profit reached",
                        title=f"Profit: +{trade_manager.stats.net_pl} {currency}, Target: {round(take_profit_amount, 2)} {currency} - Worker Shutdown",
                        description=f"Worker {worker_id} shutting down to take profit.",
                        data={
                            "net_pl": stats.net_pl,
                        },
                    )
                    break

                if worker_type != "daemon" and trade_manager.purchase_failed:
                    # Store final event
                    await event_manager.system_event(
                        "worker_shutdown_due_to_purchase_failure",
                        EventLevel.CRITICAL,
                        "Worker shutting down because purchase failed",
                        title="Purchase failed - Worker Shutdown",
                        description=f"Worker {worker_id} shutting down due to purchase failure",
                        data={
                            "max_steps": max_martingale_steps,
                            "current_step": martingale.step,
                            "loss_streak": martingale.loss_streak,
                            "total_trades": stats.trades,
                            "net_pl": stats.net_pl,
                        },
                    )
                    break

                if worker_type != "daemon" and trade_manager.stop_loss_hit:
                    await event_manager.system_event(
                        "worker_shutdown_stop_loss_hit",
                        EventLevel.CRITICAL,
                        "Worker shutting down stop loss hit",
                        title="Stop loss triggered - Worker Shutdown",
                        description=f"Worker {worker_id} shutting down stop loss triggered",
                        data={
                            "max_steps": max_martingale_steps,
                            "current_step": martingale.step,
                            "loss_streak": martingale.loss_streak,
                            "total_trades": stats.trades,
                            "net_pl": stats.net_pl,
                        },
                    )
                    break

                try:
                    # recv_streaming() pulls from DerivClient's internal
                    # queue (fed by its background reader loop) -- it does
                    # not touch the socket directly, so it can't race with
                    # anything else using this client.
                    message = await tick_client.recv_subscription(
                        tick_subscription_request_id, timeout=30
                    )
                except asyncio.TimeoutError:
                    consecutive_tick_timeouts += 1
                    logger.warning(
                        f"{C.YELLOW}⚠️ No tick received in 30s - checking connection...{C.RESET}"
                    )
                    if (
                        consecutive_tick_timeouts < 2
                        and tick_client.is_connected
                        and await trade_manager._api_ping(tick_client)
                    ):
                        continue
                    raise DerivConnectionError(
                        "Tick subscription stalled after two receive timeouts"
                    )
                except Exception as e:  # noqa: BLE001
                    logger.error(f"{C.RED}❌ Tick stream receive error: {e}{C.RESET}")
                    await event_manager.error_event(
                        "tick_stream_error",
                        EventLevel.ERROR,
                        f"Tick stream receive error: {e}",
                        title="Tick Stream Error",
                        description=str(e),
                        error=str(e),
                    )
                    raise

                if message.get("msg_type") == "tick":
                    consecutive_tick_timeouts = 0
                    tick_data = message.get("tick", {})
                    price = float(tick_data.get("quote"))
                    epoch = float(tick_data.get("epoch"))

                    # Process tick and get live analysis output
                    signal = await tracker.process_new_tick(
                        price, epoch, martingale, stats, currency, control
                    )

                    current_time = time.time()
                    if current_time - last_signal_time < cooldown_seconds:
                        continue

                    if signal in ["CALL", "PUT"]:
                        raw_signal = signal
                        if control.signal_block:
                            logger.info(
                                f"{C.YELLOW}🚦 Signal blocked: ignoring {raw_signal} at price {price:.3f}{C.RESET}"
                            )
                            await event_manager.trade_event(
                                "signal_blocked",
                                EventLevel.INFO,
                                f"Blocked {raw_signal} signal; no trade executed",
                                title="Signal Blocked",
                                description=f"Ignored {raw_signal} signal at price {price:.3f}",
                                symbol=symbol,
                                signal=raw_signal,
                                entry_price=price,
                                data={"signal_block": True},
                            )
                            last_signal_time = current_time
                            tracker.streak = 0
                            continue
                        prediction = None
                        if control.autopilot_enabled and worker_type == "normal":
                            daemon_id = await redis_manager.get_daemon_worker_id()
                            daemon_trail = await redis_manager.get_daemon_trade_trail()
                            if daemon_id and daemon_trail:
                                current_trail_window = control.predictor_trail_window
                                predictor_trail = latest_trail_window(
                                    daemon_trail, current_trail_window
                                )
                                prediction = await asyncio.to_thread(
                                    predict_head, predictor_trail
                                )
                                performance_trail = latest_trail_window(
                                    daemon_trail, autopilot_performance_trail_window
                                )
                                daemon_win_rate = win_rate(performance_trail)
                                inversion_guarded = should_keep_fired_signal(
                                    prediction,
                                    performance_trail,
                                    autopilot_min_daemon_win_rate,
                                )
                                held_inversion, hold_remaining = await control.consume_toggle_hold()
                                if held_inversion is None:
                                    signal = (
                                        raw_signal
                                        if prediction == "P" or inversion_guarded
                                        else "PUT" if raw_signal == "CALL" else "CALL"
                                    )
                                else:
                                    signal = (
                                        "PUT" if raw_signal == "CALL" else "CALL"
                                    ) if held_inversion else raw_signal
                                await control.set_effective_inverted(
                                    signal != raw_signal
                                )
                                await redis_manager.save_worker_state(
                                    worker_id,
                                    {
                                        "effective_inverted": control.effective_inverted,
                                        "autopilot_toggle_hold_remaining": hold_remaining,
                                        "autopilot_toggle_hold_inverted": control.autopilot_toggle_hold_inverted,
                                    },
                                )
                                await event_manager.system_event(
                                    "autopilot_signal_decision",
                                    EventLevel.INFO,
                                    f"Autopilot chose {'original' if signal == raw_signal else 'inverted'} signal",
                                    title="Autopilot Decision",
                                    description=(
                                        f"Prediction {prediction} from the latest "
                                        f"{len(predictor_trail)} daemon outcomes; daemon win rate "
                                        f"is {daemon_win_rate:.1f}% over the latest "
                                        f"{len(performance_trail)} outcomes"
                                    ),
                                    data={
                                        "prediction": prediction,
                                        "daemon_worker_id": daemon_id,
                                        "trail_length": len(predictor_trail),
                                        "trail_window": current_trail_window,
                                        "trail_window_loss_streak": control.predictor_trail_loss_streak,
                                        "trail_window_rotation_enabled": control.rotate_predictor_trail_window,
                                        "total_daemon_trail_length": len(daemon_trail),
                                        "predictor_trail": predictor_trail,
                                        "performance_trail_length": len(
                                            performance_trail
                                        ),
                                        "performance_trail_window": autopilot_performance_trail_window,
                                        "daemon_trail": performance_trail,
                                        "daemon_win_rate": daemon_win_rate,
                                        "min_daemon_win_rate": autopilot_min_daemon_win_rate,
                                        "inversion_guarded": inversion_guarded,
                                        "toggle_hold_active": held_inversion is not None,
                                        "toggle_hold_remaining": hold_remaining,
                                        "raw_signal": raw_signal,
                                        "signal": signal,
                                        "inverted": signal != raw_signal,
                                    },
                                )
                            else:
                                signal = raw_signal
                                await control.set_effective_inverted(False)
                                await redis_manager.save_worker_state(
                                    worker_id,
                                    {"effective_inverted": control.effective_inverted},
                                )
                                await event_manager.system_event(
                                    "autopilot_signal_decision",
                                    EventLevel.WARNING,
                                    "Autopilot used the original signal because the daemon trail is empty",
                                    title="Autopilot Awaiting Trail",
                                    data={
                                        "prediction": None,
                                        "raw_signal": raw_signal,
                                        "signal": signal,
                                    },
                                )
                        else:
                            signal = (
                                control.apply(signal)
                                if worker_type == "normal"
                                else signal
                            )
                            await control.set_effective_inverted(signal != raw_signal)
                        was_inverted = signal != raw_signal

                        sig_color = C.GREEN if signal == "CALL" else C.RED
                        invert_tag = (
                            f" {C.MAGENTA}[INVERTED from {raw_signal}]{C.RESET}"
                            if was_inverted
                            else ""
                        )
                        logger.info(
                            f"{C.YELLOW}🔥 Strike Streak Confirmed!{C.RESET} Triggering {sig_color}{C.BOLD}{signal}{C.RESET} order at price {C.WHITE}{price:.3f}{C.RESET}{invert_tag}"
                        )

                        await event_manager.trade_event(
                            "streak_confirmed",
                            EventLevel.TRADE,
                            f"Streak confirmed! Triggering {signal} order"
                            + (
                                f" (inverted from {raw_signal})" if was_inverted else ""
                            ),
                            title="Streak Confirmed!",
                            description=f"Triggering {signal} order at price {price:.3f}",
                            symbol=symbol,
                            signal=signal,
                            entry_price=price,
                            data={
                                "streak": tracker.streak,
                                "target_streak": target_streak,
                                "raw_signal": raw_signal,
                                "inverted": was_inverted,
                            },
                        )

                        trade_manager.queue_trade(
                            signal,
                            symbol,
                            currency,
                            raw_signal,
                            was_inverted,
                            prediction,
                        )
                        last_signal_time = current_time
                        tracker.streak = 0

                        # Check if martingale stopped
                        if martingale._stopped:
                            logger.critical(
                                f"{C.RED}🛑 Martingale stopped - shutting down worker!{C.RESET}"
                            )

                            # Store final event
                            await event_manager.system_event(
                                "worker_shutdown_due_to_martingale_stop",
                                EventLevel.CRITICAL,
                                "Worker shutting down because martingale stopped",
                                title="Martingale Stopped - Worker Shutdown",
                                description=f"Worker {worker_id} shutting down due to martingale stop",
                                data={
                                    "max_steps": max_martingale_steps,
                                    "current_step": martingale.step,
                                    "loss_streak": martingale.loss_streak,
                                    "total_trades": stats.trades,
                                    "net_pl": stats.net_pl,
                                },
                            )

                            # Break out of the loop
                            break

                elif "error" in message:
                    error_msg = message["error"].get("message", "Unknown error")
                    logger.error(
                        f"{C.RED}❌ WebSocket incoming error: {error_msg}{C.RESET}"
                    )
                    await event_manager.error_event(
                        "websocket_error",
                        EventLevel.ERROR,
                        f"WebSocket incoming error: {error_msg}",
                        title="WebSocket Error",
                        description=error_msg,
                        error=error_msg,
                    )
                    raise DerivClientError(f"Tick subscription rejected: {error_msg}")

        except asyncio.CancelledError:
            logger.info("Bot execution cancelled. Shutting down gracefully...")
            await event_manager.system_event(
                "bot_cancelled",
                EventLevel.WARNING,
                "Bot execution cancelled. Shutting down gracefully...",
                title="Bot Cancelled",
                description="Bot execution was cancelled",
            )
            raise
        except Exception as e:
            error_msg = f"Critical failure: {e}"
            logger.error(f"{C.RED}❌ {error_msg}{C.RESET}", exc_info=True)  # noqa: G201
            await event_manager.error_event(
                "critical_failure",
                EventLevel.CRITICAL,
                error_msg,
                title="Critical Failure",
                description=error_msg,
                error=str(e),
                traceback="".join(traceback.format_stack()),
            )
            raise
        finally:
            logger.info("Tearing down active connections...")
            logger.info(stats.detailed_summary())

            # Store final summary
            await event_manager.stats_event(
                "final_summary",
                EventLevel.INFO,
                f"Final summary: {stats.trades} trades, {stats.net_pl:.2f} {currency} P/L",
                title="Final Summary",
                description="Session statistics",
                data={
                    "total_trades": stats.trades,
                    "wins": stats.wins,
                    "losses": stats.losses,
                    "win_rate": (
                        (stats.wins / stats.trades * 100) if stats.trades else 0
                    ),
                    "net_pl": stats.net_pl,
                    "final_balance": stats.get_current_balance(),
                    "max_drawdown": stats.max_drawdown,
                    "max_consecutive_losses": stats.max_consecutive_losses,
                    "currency": currency,
                },
            )

            worker_task.cancel()
            await asyncio.gather(worker_task, return_exceptions=True)

            if tick_client and tick_client.ws is not None:
                await tick_client.close()

            await trade_manager.close()
            logger.info(
                f"{C.GREY}🛑 Bot stopped at {eat_now().strftime('%Y-%m-%d %H:%M:%S')} EAT{C.RESET}"
            )

            await event_manager.system_event(
                "bot_stopped",
                EventLevel.INFO,
                f"Bot stopped at {eat_now().strftime('%Y-%m-%d %H:%M:%S')} EAT",
                title="Bot Stopped",
                description="Bot gracefully stopped",
            )

            # Stop event manager
            await event_manager.stop()

        return stats

    except Exception as e:
        logger.error(f"Fatal error: {e}", exc_info=True)  # noqa: G201
        if event_manager:
            await event_manager.error_event(
                "fatal_error",
                EventLevel.CRITICAL,
                f"Fatal error: {e}",
                title="Fatal Error",
                description=str(e),
                error=str(e),
                traceback="".join(traceback.format_stack()),
            )
            await event_manager.stop()
        raise
    finally:
        await event_manager.stop()


# ==================== MAIN ENTRY POINT ====================

if __name__ == "__main__":
    # Load environment variables
    load_dotenv()

    # Example configuration - all values can be passed from environment or external source
    config = {
        "api_token": os.getenv("TOKEN"),
        "symbol": os.getenv("SYMBOL", "R_100"),
        "currency": os.getenv("CURRENCY", "USD"),
        "app_id": os.getenv("APP_ID", "1089"),
        "account_type": os.getenv("ACCOUNT_TYPE", "demo"),
        "min_stake": float(os.getenv("MIN_STAKE", "0.35")),
        "base_stake": float(os.getenv("BASE_STAKE", "0.35")),
        "target_streak": int(os.getenv("TARGET_STREAK", "4")),
        "contract_duration": int(os.getenv("CONTRACT_DURATION", "5")),
        "cooldown_seconds": int(os.getenv("COOLDOWN_SECONDS", "6")),
        "max_latency_ms": int(os.getenv("MAX_LATENCY_MS", "350")),
        "martingale_enabled": os.getenv("MARTINGALE_ENABLED", "true").lower() == "true",
        "martingale_multiplier": float(os.getenv("MARTINGALE_MULTIPLIER", "2.0")),
        "max_martingale_steps": int(os.getenv("MAX_MARTINGALE_STEPS", "7")),
        "max_stake": float(os.getenv("MAX_STAKE", "5000")),
        "heartbeat_interval": int(os.getenv("HEARTBEAT_INTERVAL", "5")),
        "max_reconnect_attempts": int(os.getenv("MAX_RECONNECT_ATTEMPTS", "5")),
        "stop_loss_percent": float(os.getenv("STOP_LOSS_PERCENT", "100")),
        "poll_timeout": int(os.getenv("POLL_TIMEOUT", "25")),
        "poll_interval": float(os.getenv("POLL_INTERVAL", "0.3")),
        "signal_cooldown": float(os.getenv("SIGNAL_COOLDOWN", "1.0")),
        "take_profit_amount": float(os.getenv("TAKE_PROFIT_AMOUNT", "1.0")),
    }

    try:
        asyncio.run(run_worker(config, logger=None))
    except KeyboardInterrupt:
        print("\nBot manually terminated. Goodbye!")
