"""One node of the cluster: a chat ordered by logical clocks, a replicated store and a snapshot.

Everything a node sends to another node goes through one Link per peer. A link sends one message
at a time and repeats it until the peer confirms it, so messages arrive in the order they were
sent (FIFO) and nothing is lost while the network is cut. One lock protects all data of the node.
"""
import http.client
import json
import os
import queue
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]

lock = threading.RLock()


# ------------------------------------------------------------------ sending between nodes

class Link(threading.Thread):
    """Delivers messages to one peer, in order, and retries for as long as it takes."""

    def __init__(self, address):
        super().__init__(daemon=True)
        self.url = f"http://{address}/internal"
        self.queue = queue.Queue()
        self.seq = 0                            # number of the last message put into the queue

    def send(self, kind, data):                 # call with the lock held: queue order = event order
        self.seq += 1
        message = {"from": NODE_ID, "seq": self.seq, "kind": kind, "data": data}
        self.queue.put(json.dumps(message).encode())

    def run(self):
        while True:
            message = self.queue.get()
            while not self.deliver(message):
                time.sleep(0.2)

    def deliver(self, message):
        request = urllib.request.Request(self.url, message, {"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=1) as answer:
                return answer.status == 200
        except (OSError, http.client.HTTPException):    # refused, timeout, broken answer: try again
            return False


links = {address.split(":")[0]: Link(address) for address in PEERS}
last_seq = {}                                   # peer -> number of the last message handled


def broadcast(kind, data):
    for link in links.values():
        link.send(kind, data)


def receive(message):
    """A message from another node. If the confirmation was lost, the peer sends it again."""
    with lock:
        if message["seq"] <= last_seq.get(message["from"], 0):
            return                              # duplicate: ignore it, this is not an event
        last_seq[message["from"]] = message["seq"]
        HANDLERS[message["kind"]](message["from"], message["data"])


# ------------------------------------------------------------------ Parts 1-3: chat

log = []                                        # messages in the order this node shows them
waiting = []                                    # messages that arrived before something they depend on
lamport = 0
vc = {}                                         # node -> number of events


def count_by_sender():
    counts = {}
    for m in log:
        counts[m["from"]] = counts.get(m["from"], 0) + 1
    return counts


def say(text):
    global lamport
    with lock:
        lamport += 1
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
        message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vc),
                   "seen": count_by_sender()}   # what this node had in its log before this message
        log.append(message)
        broadcast("chat", message)


def on_chat(sender, message):
    waiting.append(message)
    progress = True
    while progress:                             # one shown message can unblock others
        progress = False
        for m in list(waiting):
            if can_show(m):
                waiting.remove(m)
                show(m)
                progress = True


def can_show(message):
    have = count_by_sender()
    return all(have.get(node, 0) >= n for node, n in message["seen"].items())


def show(message):
    """This is the moment when a message counts as received, for both clocks."""
    global lamport
    lamport = max(lamport, message["lamport"]) + 1
    for node, n in message["vc"].items():
        vc[node] = max(vc.get(node, 0), n)
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
    log.append(message)


# ------------------------------------------------------------------ Part 4: replicated store

store = {}                                      # key -> list of versions {"value", "vc"}
own_counter = {}                                # key -> last counter this node used for the key


def covers(x, y):
    """True if clock x is equal to clock y or after it."""
    return all(x.get(node, 0) >= n for node, n in y.items())


def add_version(key, version):
    """Keep a version unless another one is after it. Concurrent versions stay side by side."""
    versions = store.get(key, [])
    if any(covers(old["vc"], version["vc"]) for old in versions):
        return                                  # old news or a copy of what is already here
    store[key] = [old for old in versions if not covers(version["vc"], old["vc"])] + [version]


def put(key, value, context):
    with lock:
        # The context may be older than this node's last write, so remember the counter separately.
        n = max(own_counter.get(key, 0), context.get(NODE_ID, 0)) + 1
        own_counter[key] = n
        version = {"value": value, "vc": {**context, NODE_ID: n}}
        add_version(key, version)
        broadcast("kv", {"key": key, "version": version})


def on_kv(sender, data):
    add_version(data["key"], data["version"])


# ------------------------------------------------------------------ Part 6: Chandy-Lamport snapshot

balance = 1000
snapshots = {}                                  # id -> {"balance", "in_flight", "open"}


def transfer(to, amount):
    global balance
    with lock:
        balance -= amount
        links[to].send("money", amount)


def on_money(sender, amount):
    global balance
    balance += amount
    for s in snapshots.values():
        if sender in s["open"]:                 # sent before the marker: it was in flight
            s["in_flight"][sender].append(amount)


def record(sid):
    """Save the own state, then send a marker on every link before anything else is sent there."""
    snapshots[sid] = {"balance": balance, "in_flight": {node: [] for node in links},
                      "open": set(links)}       # links on which the marker has not arrived yet
    broadcast("marker", sid)


def start_snapshot():
    sid = uuid.uuid4().hex
    with lock:
        record(sid)
    return sid


def on_marker(sender, sid):
    if sid not in snapshots:
        record(sid)
    snapshots[sid]["open"].discard(sender)      # everything sent before the marker has arrived


HANDLERS = {"chat": on_chat, "kv": on_kv, "money": on_money, "marker": on_marker}


# ------------------------------------------------------------------ HTTP API

class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def key(self):
        return unquote(self.path.removeprefix("/kv/"))

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                messages = list(log)
            return self.reply(200, {"messages": messages})
        if self.path == "/balance":
            return self.reply(200, {"balance": balance})
        if self.path.startswith("/snapshot/"):
            with lock:
                s = snapshots.get(self.path.removeprefix("/snapshot/"))
                answer = s and {"done": not s["open"], "balance": s["balance"],
                                "in_flight": {node: list(x) for node, x in s["in_flight"].items()}}
            return self.reply(200, answer) if answer else self.reply(404, {"error": "unknown snapshot"})
        if self.path.startswith("/kv/"):
            with lock:
                versions = list(store.get(self.key(), []))
            return self.reply(200, {"versions": versions})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        body = self.body()
        if self.path == "/internal":
            receive(body)
            return self.reply(200, {})
        if self.path == "/say":
            say(body["text"])
            return self.reply(200, {})
        if self.path == "/transfer":
            if body["to"] not in links or body["amount"] <= 0:
                return self.reply(400, {"error": "unknown node or wrong amount"})
            transfer(body["to"], body["amount"])
            return self.reply(200, {})
        if self.path == "/snapshot":
            return self.reply(200, {"id": start_snapshot()})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        body = self.body()
        if self.path.startswith("/kv/"):
            put(self.key(), body["value"], body.get("context") or {})
            return self.reply(200, {})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    for link in links.values():
        link.start()
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
