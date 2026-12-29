
import json
import os
import time
import uuid
import threading
import urllib.request
from queue import Queue
from urllib.parse import unquote
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = [p.strip() for p in os.environ["PEERS"].split(",") if p.strip()]

messages = []
seen_ids = set()
pending_messages = []
pending_ids = set()

lamport_clock = 0
vector_clock = {NODE_ID: 0}

store = {}
lock = threading.RLock()

peer_queues = {peer: Queue() for peer in PEERS}


def get_seen_counts():
    counts = {}

    for message in messages:
        sender = message["from"]
        counts[sender] = counts.get(sender, 0) + 1

    return counts


def can_deliver(seen):
    counts = get_seen_counts()

    for node, required in seen.items():
        if counts.get(node, 0) < required:
            return False

    return True


def deliver_pending():
    global lamport_clock

    while True:
        ready_index = None

        for i, pending in enumerate(pending_messages):
            if can_deliver(pending.get("seen", {})):
                ready_index = i
                break

        if ready_index is None:
            break

        pending = pending_messages.pop(ready_index)
        pending_ids.discard(pending["id"])

        if pending["id"] in seen_ids:
            continue

        sender_vc = pending["vc"]

        lamport_clock = max(
            lamport_clock,
            pending["lamport"]
        ) + 1

        for node, counter in sender_vc.items():
            vector_clock[node] = max(
                vector_clock.get(node, 0),
                counter
            )

        vector_clock[NODE_ID] += 1
        seen_ids.add(pending["id"])

        messages.append({
            "text": pending["text"],
            "from": pending["from"],
            "lamport": pending["lamport"],
            "vc": dict(sender_vc),
            "seen": dict(pending["seen"])
        })


def is_after(clock_a, clock_b):
    greater = False

    for node in set(clock_a) | set(clock_b):
        a = clock_a.get(node, 0)
        b = clock_b.get(node, 0)

        if a < b:
            return False

        if a > b:
            greater = True

    return greater


def merge_version(key, version):
    versions = store.setdefault(key, [])
    incoming_vc = version["vc"]

    for existing in versions:
        existing_vc = existing["vc"]

        if existing_vc == incoming_vc:
            existing["value"] = version["value"]
            return False

        if is_after(existing_vc, incoming_vc):
            return False

    store[key] = [
        existing
        for existing in versions
        if not is_after(incoming_vc, existing["vc"])
    ]

    store[key].append({
        "value": version["value"],
        "vc": dict(incoming_vc)
    })

    return True


def send_to_peer(peer, path, payload):
    url = f"http://{peer}{path}"
    data = json.dumps(payload).encode()

    request = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST"
    )

    with urllib.request.urlopen(request, timeout=2) as response:
        return response.status == 200


def peer_worker(peer):
    queue = peer_queues[peer]

    while True:
        path, payload = queue.get()

        while True:
            try:
                if send_to_peer(peer, path, payload):
                    break
            except Exception:
                time.sleep(1)

        queue.task_done()


def replicate(path, payload, excluded_peer=None):
    for peer in PEERS:
        if peer != excluded_peer:
            peer_queues[peer].put((path, payload))


for peer in PEERS:
    threading.Thread(
        target=peer_worker,
        args=(peer,),
        daemon=True
    ).start()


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

        if self.path.startswith("/kv/"):
            key = unquote(self.path[len("/kv/"):])

            with lock:
                versions = [
                    {
                        "value": version["value"],
                        "vc": dict(version["vc"])
                    }
                    for version in store.get(key, [])
                ]

            return self.reply(200, {"versions": versions})

        return self.reply(404, {"error": "not found"})

    def do_POST(self):
        global lamport_clock

        if self.path == "/say":
            data = self.body()
            text = data.get("text")

            if not isinstance(text, str):
                return self.reply(400, {"error": "text must be a string"})

            with lock:
                seen = get_seen_counts()

                lamport_clock += 1
                vector_clock[NODE_ID] += 1

                message = {
                    "id": str(uuid.uuid4()),
                    "text": text,
                    "from": NODE_ID,
                    "lamport": lamport_clock,
                    "vc": dict(vector_clock),
                    "seen": dict(seen)
                }

                messages.append({
                    "text": text,
                    "from": NODE_ID,
                    "lamport": lamport_clock,
                    "vc": dict(vector_clock),
                    "seen": dict(seen)
                })

                seen_ids.add(message["id"])

            replicate("/message", message)

            return self.reply(200, {"status": "sent"})

        if self.path == "/message":
            data = self.body()

            message_id = data.get("id")
            text = data.get("text")
            sender = data.get("from")
            received_clock = data.get("lamport")
            received_vc = data.get("vc")
            seen = data.get("seen")

            if (
                not isinstance(message_id, str)
                or not isinstance(text, str)
                or not isinstance(sender, str)
                or not isinstance(received_clock, int)
                or not isinstance(received_vc, dict)
                or not isinstance(seen, dict)
            ):
                return self.reply(400, {"error": "invalid message"})

            with lock:
                if message_id not in seen_ids and message_id not in pending_ids:
                    pending_messages.append(data)
                    pending_ids.add(message_id)

                deliver_pending()

            return self.reply(200, {"status": "received"})

        if self.path == "/kv-replicate":
            data = self.body()

            key = data.get("key")
            version = data.get("version")

            if (
                not isinstance(key, str)
                or not isinstance(version, dict)
                or "value" not in version
                or not isinstance(version.get("vc"), dict)
            ):
                return self.reply(400, {"error": "invalid version"})

            with lock:
                changed = merge_version(key, version)

            if changed:
                replicate(
                    "/kv-replicate",
                    {"key": key, "version": version},
                    excluded_peer=data.get("sender")
                )

            return self.reply(200, {"status": "received"})

        return self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not found"})

        key = unquote(self.path[len("/kv/"):])

        if not key:
            return self.reply(400, {"error": "missing key"})

        data = self.body()
        context = data.get("context", {})

        if not isinstance(context, dict) or "value" not in data:
            return self.reply(400, {"error": "invalid request"})

        with lock:
            new_vc = dict(context)
            new_vc[NODE_ID] = new_vc.get(NODE_ID, 0) + 1

            version = {
                "value": data["value"],
                "vc": new_vc
            }

            merge_version(key, version)

        replicate(
            "/kv-replicate",
            {
                "key": key,
                "version": version,
                "sender": NODE_ID
            }
        )

        return self.reply(200, {"status": "stored"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
