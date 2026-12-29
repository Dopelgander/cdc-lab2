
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
PEER_IDS = {peer.split(":")[0]: peer for peer in PEERS}

messages = []
seen_ids = set()
pending_messages = []
pending_ids = set()

lamport_clock = 0
vector_clock = {NODE_ID: 0}

store = {}

balance = 1000
received_transfers = set()

snapshots = {}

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


def start_snapshot(snapshot_id, marker_sender=None):
    with lock:
        if snapshot_id in snapshots:
            return False

        in_flight = {peer_id: [] for peer_id in PEER_IDS}

        open_channels = set(PEER_IDS)

        if marker_sender is not None:
            open_channels.discard(marker_sender)

        snapshots[snapshot_id] = {
            "balance": balance,
            "in_flight": in_flight,
            "open_channels": open_channels
        }

        for peer in PEERS:
            peer_queues[peer].put((
                "/snapshot-marker",
                {"id": snapshot_id, "from": NODE_ID}
            ))

        return True


def receive_marker(snapshot_id, sender):
    with lock:
        if snapshot_id not in snapshots:
            start_snapshot(snapshot_id, sender)
        else:
            snapshot = snapshots[snapshot_id]
            snapshot["open_channels"].discard(sender)


def record_transfer(sender, amount):
    with lock:
        for snapshot in snapshots.values():
            if sender in snapshot["open_channels"]:
                snapshot["in_flight"].setdefault(sender, []).append(amount)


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

        if self.path == "/balance":
            with lock:
                current_balance = balance

            return self.reply(200, {"balance": current_balance})

        if self.path.startswith("/snapshot/"):
            snapshot_id = unquote(self.path[len("/snapshot/"):])

            with lock:
                snapshot = snapshots.get(snapshot_id)

                if snapshot is None:
                    return self.reply(404, {"error": "snapshot not found"})

                result = {
                    "done": len(snapshot["open_channels"]) == 0,
                    "balance": snapshot["balance"],
                    "in_flight": {
                        node: list(amounts)
                        for node, amounts in snapshot["in_flight"].items()
                    }
                }

            return self.reply(200, result)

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
        global lamport_clock, balance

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

        if self.path == "/transfer":
            data = self.body()

            target = data.get("to")
            amount = data.get("amount")

            if (
                not isinstance(target, str)
                or not isinstance(amount, (int, float))
                or isinstance(amount, bool)
                or amount <= 0
            ):
                return self.reply(400, {"error": "invalid transfer"})

            peer = PEER_IDS.get(target)

            if peer is None:
                return self.reply(400, {"error": "unknown destination"})

            with lock:
                if balance < amount:
                    return self.reply(400, {"error": "insufficient balance"})

                balance -= amount

                transfer = {
                    "id": str(uuid.uuid4()),
                    "from": NODE_ID,
                    "amount": amount
                }

                peer_queues[peer].put((
                    "/transfer-arrive",
                    transfer
                ))

            return self.reply(200, {"status": "sent"})

        if self.path == "/transfer-arrive":
            data = self.body()

            transfer_id = data.get("id")
            sender = data.get("from")
            amount = data.get("amount")

            if (
                not isinstance(transfer_id, str)
                or not isinstance(sender, str)
                or not isinstance(amount, (int, float))
                or isinstance(amount, bool)
                or amount <= 0
            ):
                return self.reply(400, {"error": "invalid transfer"})

            with lock:
                if transfer_id not in received_transfers:
                    record_transfer(sender, amount)
                    balance += amount
                    received_transfers.add(transfer_id)

            return self.reply(200, {"status": "received"})

        if self.path == "/snapshot":
            snapshot_id = str(uuid.uuid4())

            start_snapshot(snapshot_id)

            return self.reply(200, {"id": snapshot_id})

        if self.path == "/snapshot-marker":
            data = self.body()

            snapshot_id = data.get("id")
            sender = data.get("from")

            if not isinstance(snapshot_id, str) or not isinstance(sender, str):
                return self.reply(400, {"error": "invalid marker"})

            receive_marker(snapshot_id, sender)

            return self.reply(200, {"status": "recorded"})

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
