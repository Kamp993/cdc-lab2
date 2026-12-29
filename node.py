"""One node: chat with Lamport and vector clocks, causal delivery, replicated store, snapshot."""
import json
import os
import threading
import time
import urllib.request
import uuid
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]
NAMES = [p.split(":")[0] for p in PEERS]

lock = threading.Condition()                    # one lock protects all state below

lamport = 0
vc = {}                                         # vector clock of this node (chat events)
log = []                                        # delivered messages, in delivery order
count = {}                                      # sender -> number of its messages in the log
waiting = []                                    # messages held back for causal order

store = {}                                      # key -> list of concurrent versions
used = {}                                       # key -> highest own counter used

balance = 1000
snapshots = {}                                  # id -> recorded state

outbox = {name: deque() for name in NAMES}      # peer -> (number, item) not yet acknowledged
sent = {name: 0 for name in NAMES}              # peer -> last number given out
received = {name: 0 for name in NAMES}          # peer -> last number processed


# ---- links between nodes: FIFO, exactly once ----

def send(peer, item):
    """Queue an item for one peer. The caller holds the lock."""
    sent[peer] += 1
    outbox[peer].append((sent[peer], item))
    lock.notify_all()


def broadcast(item):
    for peer in NAMES:
        send(peer, item)


def sender(peer, address):
    """Send the queue of one peer in order. Remove items only after the peer confirmed them."""
    while True:
        with lock:
            while not outbox[peer]:
                lock.wait()
            batch = list(outbox[peer])[:100]
        data = json.dumps({"from": NODE_ID, "items": batch}).encode()
        request = urllib.request.Request(f"http://{address}/internal", data, {"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=1):
                pass
        except Exception:
            time.sleep(0.2)                     # peer unreachable: try the same items again
            continue
        with lock:
            for _ in batch:
                outbox[peer].popleft()


def receive(source, items):
    """The caller holds the lock. A retried item has an old number and is ignored."""
    for number, item in items:
        if number <= received[source]:
            continue
        received[source] = number
        kind = item["type"]
        if kind == "chat":
            waiting.append(item)
            deliver_waiting()
        elif kind == "kv":
            add_version(item["key"], item["version"])
        elif kind == "transfer":
            on_transfer(source, item["amount"])
        elif kind == "marker":
            on_marker(source, item["id"])


# ---- chat ----

def say(text):
    global lamport
    lamport += 1
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
    message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vc)}
    seen = dict(count)                          # taken before the message itself is counted
    show(message)
    broadcast({"type": "chat", "message": message, "seen": seen})


def show(message):
    log.append(message)
    count[message["from"]] = count.get(message["from"], 0) + 1


def deliver_waiting():
    """Show every held message whose earlier messages are all here. Repeat while something changes."""
    global lamport
    progress = True
    while progress:
        progress = False
        for item in waiting:
            if all(count.get(node, 0) >= n for node, n in item["seen"].items()):
                waiting.remove(item)
                message = item["message"]
                lamport = max(lamport, message["lamport"]) + 1      # clocks move on delivery
                for node, n in message["vc"].items():
                    vc[node] = max(vc.get(node, 0), n)
                vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
                show(message)
                progress = True
                break


# ---- replicated store ----

def covers(x, y):
    """True if clock x is equal to or after clock y."""
    return all(x.get(node, 0) >= n for node, n in y.items())


def add_version(key, new):
    versions = store.get(key, [])
    if any(covers(v["vc"], new["vc"]) for v in versions):
        return                                  # we already have this version or a newer one
    store[key] = [v for v in versions if not covers(new["vc"], v["vc"])] + [new]


def put(key, value, context):
    used[key] = max(used.get(key, 0), context.get(NODE_ID, 0)) + 1
    version = {"value": value, "vc": {**context, NODE_ID: used[key]}}
    add_version(key, version)
    broadcast({"type": "kv", "key": key, "version": version})


# ---- bank and Chandy-Lamport snapshot ----

def transfer(to, amount):
    global balance
    balance -= amount
    send(to, {"type": "transfer", "amount": amount})


def on_transfer(source, amount):
    global balance
    balance += amount
    for snapshot in snapshots.values():
        if source in snapshot["recording"]:     # sent before the marker: it was in flight
            snapshot["in_flight"][source].append(amount)


def record(snapshot_id):
    """Record own state, start recording all incoming links, send markers. All under one lock."""
    snapshots[snapshot_id] = {"balance": balance, "in_flight": {p: [] for p in NAMES}, "recording": set(NAMES)}
    broadcast({"type": "marker", "id": snapshot_id})


def on_marker(source, snapshot_id):
    if snapshot_id not in snapshots:
        record(snapshot_id)
    snapshots[snapshot_id]["recording"].discard(source)


# ---- HTTP ----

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

    def do_GET(self):
        with lock:                              # build the answer under the lock, write it outside
            status, answer = 200, None
            if self.path == "/health":
                answer = {"node": NODE_ID}
            elif self.path == "/log":
                answer = {"messages": list(log)}
            elif self.path.startswith("/kv/"):
                answer = {"versions": list(store.get(self.path[4:], []))}
            elif self.path == "/balance":
                answer = {"balance": balance}
            elif self.path.startswith("/snapshot/") and self.path[10:] in snapshots:
                s = snapshots[self.path[10:]]
                answer = {"done": not s["recording"], "balance": s["balance"],
                          "in_flight": {p: list(a) for p, a in s["in_flight"].items()}}
            else:
                status, answer = 404, {"error": "not found"}
        self.reply(status, answer)

    def do_POST(self):
        body = self.body()
        status, answer = 200, {}
        with lock:
            if self.path == "/say":
                say(body["text"])
            elif self.path == "/internal":
                receive(body["from"], body["items"])
            elif self.path == "/transfer" and body.get("to") in NAMES:
                transfer(body["to"], body["amount"])
            elif self.path == "/snapshot":
                answer = {"id": uuid.uuid4().hex}
                record(answer["id"])
            else:
                status, answer = 404, {"error": "not found"}
        self.reply(status, answer)

    def do_PUT(self):
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not found"})
        body = self.body()
        with lock:
            put(self.path[4:], body["value"], body.get("context") or {})
        self.reply(200, {})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128


for name, address in zip(NAMES, PEERS):
    threading.Thread(target=sender, args=(name, address), daemon=True).start()
Server(("0.0.0.0", 8000), Handler).serve_forever()
