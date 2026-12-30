"""Logical clocks, causal broadcast, replicated KV store and distributed snapshot."""
import json
import os
import queue
import threading
import time
import uuid
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit

NODE_ID = os.environ["NODE_ID"]
PEERS = {p.split(":", 1)[0]: p for p in os.environ["PEERS"].split(",") if p}
NODES = sorted([NODE_ID, *PEERS])
PORT = int(os.environ.get("PORT", "8000"))

lock = threading.Lock()
lamport = 0
vc = dict.fromkeys(NODES, 0)
seen = dict.fromkeys(NODES, 0)
messages = []
received = set()
pending = []

kv = {}
kv_counters = {}

# A single FIFO outgoing queue per peer. Enqueue under the state lock, so
# snapshot markers cannot overtake transfers (even after retries).
outgoing = {peer: queue.Queue() for peer in PEERS}


def sender(peer):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    while True:
        path, packet = outgoing[peer].get()
        payload = json.dumps(packet).encode()
        while True:
            try:
                request = urllib.request.Request(
                    f"http://{PEERS[peer]}{path}", data=payload,
                    headers={"Content-Type": "application/json"}, method="POST"
                )
                with opener.open(request, timeout=1) as response:
                    response.read()
                break
            except (OSError, TimeoutError):
                time.sleep(0.2)
        outgoing[peer].task_done()


def broadcast(path, packet):
    for peer in PEERS:
        outgoing[peer].put((path, packet))


# Parts 1–3: clocks and causal delivery.
def deliver_pending():
    global lamport
    changed = True
    while changed:
        changed = False
        for message in pending[:]:
            if not all(seen.get(n, 0) >= c for n, c in message["seen"].items()):
                continue
            lamport = max(lamport, message["lamport"]) + 1
            for n, c in message["vc"].items():
                vc[n] = max(vc.get(n, 0), c)
            vc[NODE_ID] += 1
            messages.append(message)
            seen[message["from"]] += 1
            pending.remove(message)
            changed = True


# Part 4: independently versioned values.
def clock_leq(a, b):
    return all(a.get(n, 0) <= b.get(n, 0) for n in set(a) | set(b))


def happens_before(a, b):
    return clock_leq(a, b) and not clock_leq(b, a)


def merge_version(key, version):
    kv_counters[key] = max(kv_counters.get(key, 0),
                           version["vc"].get(NODE_ID, 0))
    old = kv.get(key, [])
    # A dominating or equal clock means there is nothing to add.
    if any(clock_leq(version["vc"], v["vc"]) for v in old):
        return
    kv[key] = [v for v in old
               if not happens_before(v["vc"], version["vc"])] + [version]


# Part 6: Chandy–Lamport snapshot with FIFO transfer/marker channels.
balance = 1000
transfer_received = set()
snapshots = {}


def start_snapshot(snapshot_id, first_marker=None):
    """Called with lock held; record balance and send markers atomically."""
    if snapshot_id in snapshots:
        return
    open_channels = set(PEERS)
    if first_marker is not None:
        open_channels.discard(first_marker)
    snapshots[snapshot_id] = {
        "balance": balance,
        "in_flight": {peer: [] for peer in PEERS},
        "open_channels": open_channels,
    }
    broadcast("/marker", {"id": snapshot_id, "from": NODE_ID})


def record_transfer(packet):
    """Called with lock held; ignore retries of an already-applied transfer."""
    global balance
    if packet["id"] in transfer_received:
        return
    transfer_received.add(packet["id"])
    balance += packet["amount"]
    for snapshot in snapshots.values():
        if packet["from"] in snapshot["open_channels"]:
            snapshot["in_flight"][packet["from"]].append(packet["amount"])


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(
            int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if path == "/log":
            with lock:
                result = list(messages)
            return self.reply(200, {"messages": result})

        if path.startswith("/kv/"):
            key = unquote(path[4:])
            with lock:
                result = list(kv.get(key, []))
            return self.reply(200, {"versions": result})

        if path == "/balance":
            with lock:
                result = balance
            return self.reply(200, {"balance": result})

        if path.startswith("/snapshot/"):
            snapshot_id = unquote(path[len("/snapshot/"):])
            with lock:
                snapshot = snapshots.get(snapshot_id)
                if snapshot is not None:
                    result = {
                        "done": not snapshot["open_channels"],
                        "balance": snapshot["balance"],
                        "in_flight": {peer: list(amounts) for peer, amounts
                                      in snapshot["in_flight"].items()},
                    }
            if snapshot is None:
                return self.reply(404, {"error": "unknown snapshot"})
            return self.reply(200, result)

        return self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        global lamport
        path = urlsplit(self.path).path

        if path == "/say":
            data = self.body()
            with lock:
                lamport += 1
                vc[NODE_ID] += 1
                message = {
                    "id": str(uuid.uuid4()),
                    "text": data["text"],
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": dict(vc),
                    "seen": dict(seen),
                }
                messages.append(message)
                received.add(message["id"])
                seen[NODE_ID] += 1
                broadcast("/receive", message)
                deliver_pending()
            return self.reply(200, {"status": "ok"})

        if path == "/receive":
            message = self.body()
            with lock:
                if message["id"] not in received:
                    received.add(message["id"])
                    pending.append(message)
                    deliver_pending()
            return self.reply(200, {"status": "ok"})

        if path == "/receive_kv":
            data = self.body()
            with lock:
                merge_version(data["key"], data["version"])
            return self.reply(200, {"status": "ok"})

        if path == "/transfer":
            global balance
            data = self.body()
            peer = data["to"]
            amount = data["amount"]
            if peer not in PEERS or not isinstance(amount, (int, float)) or amount <= 0:
                return self.reply(400, {"error": "invalid transfer"})
            with lock:
                balance -= amount
                packet = {"id": str(uuid.uuid4()), "from": NODE_ID, "amount": amount}
                outgoing[peer].put(("/receive_transfer", packet))
            return self.reply(200, {"status": "ok"})

        if path == "/receive_transfer":
            packet = self.body()
            with lock:
                record_transfer(packet)
            return self.reply(200, {"status": "ok"})

        if path == "/snapshot":
            snapshot_id = str(uuid.uuid4())
            with lock:
                start_snapshot(snapshot_id)
            return self.reply(200, {"id": snapshot_id})

        if path == "/marker":
            marker = self.body()
            snapshot_id = marker["id"]
            source = marker["from"]
            with lock:
                start_snapshot(snapshot_id, source)
                snapshots[snapshot_id]["open_channels"].discard(source)
            return self.reply(200, {"status": "ok"})

        return self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        path = urlsplit(self.path).path
        if path.startswith("/kv/"):
            key = unquote(path[4:])
            data = self.body()
            with lock:
                context = dict(data.get("context", {}))
                counter = max(kv_counters.get(key, 0),
                              context.get(NODE_ID, 0)) + 1
                context[NODE_ID] = counter
                version = {"value": data["value"], "vc": context}
                merge_version(key, version)
                result = list(kv[key])
                broadcast("/receive_kv", {"key": key, "version": version})
            return self.reply(200, {"versions": result})
        return self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    for peer in PEERS:
        threading.Thread(target=sender, args=(peer,), daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
