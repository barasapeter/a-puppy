"""
Run the parent and all its children in ONE program.

Signals pass between nodes in memory instead of over local WebSockets, so every
child sends its buy as soon as the node it copies has sent its own. Each node
keeps its own code, settings, state and Deriv connection: the trading logic of
polaris_master.py and polaris_child_beta_b.py is used unchanged.

    python polaris_hub.py              reads nodes.json
    python polaris_hub.py other.json

Put this file next to polaris_master.py, polaris_child_beta_b.py and auth.py.
List a node AFTER the node it copies.

nodes.json: a list of nodes, each with
    name            required
    source          "parent" or an earlier node (copy / adaptive: required;
                    best / lock: optional, the selected node)
    mode            "copy" (default), "adaptive", "best" or "lock"
    tp              take profit in USD (default: none)
    window          best / lock: N or "all" (default 10)
    min_win_rate    best / lock: percent (default 50)
    lock_trades     lock: trades per lock (default 5)
    env             any CHILD_* / DERIV_CHILD_WS_URL settings for this node only
"""
import asyncio
import contextvars
import importlib.util
import json
import os
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
NODE = contextvars.ContextVar("node", default="hub")
START_TIMEOUT_S = 30


class Hub:
    def __init__(self):
        self.subscribers = {}  # node name -> set of inbox queues
        self.metrics = {}  # node name -> function returning its live metrics

    def deliver(self, source, event):
        for inbox in self.subscribers.get(source, ()):
            inbox.put_nowait(dict(event))

    async def follow(self, source, handle, connected=lambda: None):
        """Feed one node's messages to `handle` until cancelled."""
        inbox = asyncio.Queue()
        self.subscribers.setdefault(source, set()).add(inbox)
        try:
            connected()
            await handle({"type": "hello", "ts": time.time(), "metrics": self.metrics[source]()})
            while True:
                message = await inbox.get()
                try:
                    await handle(message)
                except Exception as error:
                    print(f"[Hub] error handling a message from {source}: {error!r}")
        finally:
            self.subscribers[source].discard(inbox)


class TaggedStdout:
    """Starts every line with the name of the node that printed it."""

    def __init__(self, stream):
        self.stream = stream
        self.partial = {}

    def write(self, text):
        name = NODE.get()
        *lines, rest = (self.partial.pop(name, "") + text).split("\n")
        if rest:
            self.partial[name] = rest
        if lines:
            self.stream.write("".join(f"{name:<8}| {line}\n" for line in lines))
        return len(text)

    def flush(self):
        pass


def load(filename, module_name, env=None):
    """Import a bot file as its own module, so each node has its own settings."""
    saved = dict(os.environ)
    os.environ.update({k: str(v) for k, v in (env or {}).items()})
    try:
        spec = importlib.util.spec_from_file_location(module_name, HERE / filename)
        module = importlib.util.module_from_spec(spec)
        sys.modules[module_name] = module
        spec.loader.exec_module(module)
        return module
    finally:
        os.environ.clear()
        os.environ.update(saved)


def wire_child(hub, module):
    """Replace this child's local WebSocket transport with the in-memory one."""
    feed_publish = module.FeedServer.publish
    socket_source_loop = module.Child.source_loop
    socket_peer_loop = module.BestFollower.peer_loop

    def publish(feed, event):
        event["ts"] = time.time()
        hub.deliver(feed.child.name, event)
        feed_publish(feed, event)  # children started separately still get it

    async def source_loop(child):
        if child.source not in hub.metrics:  # a node running outside the hub
            return await socket_source_loop(child)

        def connected():
            child.source_connected = True
            if not child.busy:
                child.show_idle()

        await hub.follow(child.source, child.on_source_message, connected)

    async def peer_loop(best, name):
        if name not in hub.metrics:
            return await socket_peer_loop(best, name)

        async def handle(message):
            await best.on_message(name, message)

        await hub.follow(name, handle, lambda: best.board.set_connected(name, True))

    run = module.Child._run

    async def register_and_run(child):
        hub.metrics[child.name] = child.live_metrics
        await run(child)

    module.FeedServer.publish = publish
    module.Child.source_loop = source_loop
    module.BestFollower.peer_loop = peer_loop
    module.Child.run = register_and_run  # the hub owns the console


async def run_node(name, start):
    NODE.set(name)  # inherited by every task this node creates
    try:
        await start()
    except SystemExit as stop:  # one node stopping must not end the others
        print(f"stopped: {stop}")
    except asyncio.CancelledError:
        raise
    except Exception as error:
        print(f"crashed: {error!r}")


def node_args(node):
    mode = node.get("mode", "copy")
    args = [node["name"], str(node.get("tp", "none")), "--mode", mode]
    if node.get("source"):
        args += ["--source", node["source"]]
    if mode in ("best", "lock"):
        args += ["--window", str(node.get("window", 10))]
        args += ["--min-win-rate", str(node.get("min_win_rate", 50))]
    if mode == "lock":
        args += ["--lock-trades", str(node.get("lock_trades", 5))]
    return args


async def main(config):
    nodes = json.loads(Path(config).read_text(encoding="utf-8"))
    seen = {"parent"}
    for node in nodes:
        mode, source = node.get("mode", "copy"), node.get("source")
        if mode in ("copy", "adaptive") and not source:
            sys.exit(f"{node['name']}: mode '{mode}' needs a source.")
        if source and source not in seen:
            sys.exit(f"{node['name']}: list '{source}' before the nodes that copy it.")
        if node["name"] in seen:
            sys.exit(f"Two nodes are named '{node['name']}'.")
        seen.add(node["name"])

    hub = Hub()
    parent = load("polaris_master.py", "polaris_parent")
    bot = parent.Bot()
    socket_publish = bot.publish

    def publish(event):
        event["ts"] = time.time()
        hub.deliver("parent", event)
        socket_publish(event)

    bot.publish = publish
    hub.metrics["parent"] = bot.live_metrics

    async def ladder_has(module, name, task):
        deadline = time.monotonic() + START_TIMEOUT_S
        while time.monotonic() < deadline and not task.done():
            try:
                if any(n["name"] == name for n in await module.fetch_nodes()):
                    return True
            except Exception:
                pass
            await asyncio.sleep(0.2)
        return False

    tasks = [asyncio.create_task(run_node("parent", bot.run))]
    try:
        for i, node in enumerate(nodes):
            name = node["name"]
            module = load("polaris_child_beta_b.py", f"polaris_node_{i}", node.get("env"))
            wire_child(hub, module)
            if i == 0 and not await ladder_has(module, "parent", tasks[0]):
                sys.exit("The parent's feed did not start (is port 8765 already in use?).")
            args = module.parse_args(node_args(node))
            task = asyncio.create_task(run_node(name, lambda m=module, a=args: m.amain(a)))
            tasks.append(task)
            if not await ladder_has(module, name, task):
                print(f"[Hub] '{name}' did not start; see its messages above.")
        await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


if __name__ == "__main__":
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass
    master = load("polaris_master.py", "polaris_console")  # for BackgroundStdout
    console = sys.stdout
    background = master.BackgroundStdout(console)
    sys.stdout = TaggedStdout(background)
    try:
        asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else HERE / "nodes.json"))
    except KeyboardInterrupt:
        print("Stopped")
    finally:
        background.close()
        sys.stdout = console
