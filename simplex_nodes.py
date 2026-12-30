"""
SIMPLEX nodes: one process, two nodes on the same tick.

    CALL node  always buys CALL
    PUT node   always buys PUT

Both are built on polaris_master.Bot, so the stake, result handling, unresolved
watchdog, records, reports and feed are the master's own code. No inversion, no
long-loss guard. Each node has its own Deriv connection. Whichever connection
delivers a new tick first fires BOTH buys, and only when both nodes are free, so
the two records always cover the same ticks.

Keep this file next to polaris_master.py and auth.py. Start it first, then
simplex_child.py. The CALL node also hosts the ladder the child reads.
"""
import asyncio
import contextvars
import sys
import time
import uuid

import polaris_master as pm

SYMBOL = pm.SYMBOLS[0]
PORTS = {"CALL": 8765, "PUT": 8766}  # 8765 is also where the child reads the ladder
BUY_ACK_TIMEOUT_S = 15  # a buy that gets no answer at all frees its node

TAG = contextvars.ContextVar("node", default="")


class Tagged:
    """Prefixes each output line with the node that wrote it."""

    def __init__(self, stream):
        self.stream, self.fresh = stream, True

    def write(self, text):
        tag = TAG.get()
        for part in text.splitlines(True):
            if self.fresh and tag and part != "\n":
                part = f"[{tag}] {part}"
            self.stream.write(part)
            self.fresh = part.endswith("\n")
        return len(text)

    def flush(self):
        self.stream.flush()


class Node(pm.Bot):
    def __init__(self, name, pair):
        super().__init__()
        self.name, self.pair, self.online = name, pair, False

    # ---- ladder / feed --------------------------------------------------
    def live_metrics(self):
        m = super().live_metrics()
        m.update(name=self.name, copying=None)
        return m

    def registry_nodes(self):
        fixed = [
            {"name": n, "host": pm.PUBLISH_HOST, "port": p, "source": None,
             "step": 0, "path": [n], "connected": True}
            for n, p in PORTS.items()
        ]
        children = [x for x in super().registry_nodes()
                    if x["name"] != "parent" and x["name"] not in PORTS]
        return fixed + children

    # ---- ticks ------------------------------------------------------------
    async def on_tick(self, tick):
        st = self.symbols.get(tick["symbol"])
        if st is None:
            return
        st.tick_idx += 1
        st.recent.append((tick["epoch"], st.tick_idx))
        await self.check_unresolved_timeout(st, tick["symbol"])
        order = self.order
        if (order is not None and order.contract_id is None
                and time.monotonic() - order.t_sent > BUY_ACK_TIMEOUT_S):
            print("[!] Buy was never answered: releasing")
            self.release()
        await self.pair.on_tick(tick["epoch"])

    def prepare(self):
        """Lock the node and build its buy. Nothing is awaited here."""
        stake = self.stake
        self.busy = True
        order = self.order = pm.Order(
            SYMBOL, self.name, self.symbols[SYMBOL].tick_idx, time.monotonic()
        )
        order.original_signal = self.name
        order.signal_id = uuid.uuid4().hex[:12]
        order.sent_at = time.time()
        return pm.dumps({
            "buy": "1",
            "price": stake,
            "parameters": {
                "amount": round(stake, 2),
                "basis": "stake",
                "contract_type": self.name,
                "currency": pm.CURRENCY,
                "duration": 1,
                "duration_unit": "t",
                "underlying_symbol": SYMBOL,
            },
            "req_id": pm.REQ_BUY,
        })

    async def on_buy(self, data):
        order = self.order
        await super().on_buy(data)
        if order is not None:  # no inversion bookkeeping in simplex
            self.trade_meta.pop(order.contract_id, None)

    def inversion_report(self, *args):
        pass

    # ---- Deriv connection ----------------------------------------------
    async def run(self):
        TAG.set(self.name)
        await pm.ws_serve(self.client_handler, pm.PUBLISH_HOST, PORTS[self.name])
        print(f"feed on ws://{pm.PUBLISH_HOST}:{PORTS[self.name]} | always {self.name}")
        delay = 2
        while True:
            try:
                url = await asyncio.to_thread(pm.get_ws_url, account_type=pm.ACCOUNT_TYPE)
                async with pm.ws_connect(
                    url, open_timeout=15, ping_interval=30, ping_timeout=10
                ) as ws:
                    self.ws = ws
                    await self.on_connect()
                    self.online, delay = True, 2
                    print("Connected to Deriv")
                    pinger = asyncio.create_task(self.heartbeat())
                    try:
                        await self.read_loop()
                    finally:
                        self.online = False
                        pinger.cancel()
                print("Connection closed.")
            except asyncio.CancelledError:
                raise
            except Exception as error:
                print(f"Connection error: {error}")
            self.reconnects += 1
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)


class Pair:
    def __init__(self):
        self.nodes = [Node("CALL", self), Node("PUT", self)]
        self.seen = self.fired = 0  # newest tick epoch seen / traded

    async def on_tick(self, epoch):
        if epoch < self.seen:  # a lagging connection never triggers a trade
            return
        self.seen = epoch
        if epoch <= self.fired or any(n.busy or not n.online for n in self.nodes):
            return
        self.fired = epoch
        await self.fire()

    async def fire(self):
        jobs = [(n, n.prepare(), n.order) for n in self.nodes]
        failed = set()
        for node, payload, _ in jobs:  # back to back: both orders leave first
            try:
                await node.ws.send(payload)
            except Exception as error:
                failed.add(node.name)
                node.release()
                print(f"[!] {node.name} buy not sent: {error}")
        for node, _, order in jobs:
            if node.name not in failed:
                node.publish({
                    "type": "signal",
                    "signal_id": order.signal_id,
                    "symbol": SYMBOL,
                    "contract": node.name,
                    "from": node.name,
                    "step": 0,
                    "via": [node.name],
                    "metrics": node.live_metrics(),
                })
        await asyncio.sleep(0)  # let the feed pumps write now


async def main():
    pm.tune_runtime()
    await asyncio.gather(*(n.run() for n in Pair().nodes))


if __name__ == "__main__":
    console = sys.stdout
    background = pm.BackgroundStdout(console)
    sys.stdout = Tagged(background)
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Stopped")
    finally:
        sys.stdout = console
        background.close()
