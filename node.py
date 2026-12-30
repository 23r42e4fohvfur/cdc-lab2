import json
import os
import time
import uuid
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lamport = 0
vc = {
    "node-a": 0,
    "node-b": 0,
    "node-c": 0
}
messages = []
received = set()
lock = threading.Lock()
seen = {
    "node-a": 0,
    "node-b": 0,
    "node-c": 0
}

pending = []

def deliver_pending():
    global lamport

    changed = True

    while changed:
        changed = False

        for message in pending[:]:
            if all(seen[node] >= count
                   for node, count in message["seen"].items()):

                lamport = max(lamport, message["lamport"]) + 1

                for node in vc:
                    vc[node] = max(vc[node], message["vc"].get(node, 0))

                vc[NODE_ID] += 1

                messages.append(message)
                seen[message["from"]] += 1

                pending.remove(message)
                changed = True

def send_to_peer(peer, message):
    while True:
        try:
            request = urllib.request.Request(
                f"http://{peer}/receive",
                data=json.dumps(message).encode(),
                headers={"Content-Type": "application/json"},
                method="POST"
            )

            with urllib.request.urlopen(request, timeout=2):
                return

        except Exception:
            time.sleep(0.5)


class Handler(BaseHTTPRequestHandler):

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(
            self.rfile.read(
                int(self.headers.get("Content-Length", 0))
            ) or "{}"
        )

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with lock:
                result = list(messages)
            return self.reply(200, {"messages": result})

        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        global lamport

        if self.path == "/say":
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
                    "seen": dict(seen)
                }

                messages.append(message)
                received.add(message["id"])
                seen[NODE_ID] += 1
                deliver_pending()

            for peer in PEERS:
                threading.Thread(
                    target=send_to_peer,
                    args=(peer, message),
                    daemon=True
                ).start()

            return self.reply(200, {"status": "ok"})

        if self.path == "/receive":
            message = self.body()

            with lock:
                if message["id"] not in received:
                    received.add(message["id"])
                    pending.append(message)
                    deliver_pending()

            return self.reply(200, {"status": "ok"})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()