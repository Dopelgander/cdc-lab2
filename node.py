
"""One node. Part 1: Chat with Lamport clocks."""

import json
import os
import time
import uuid
import threading
import urllib.request
import urllib.error
from queue import Queue
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = [peer.strip() for peer in os.environ["PEERS"].split(",") if peer.strip()]

messages = []
seen_ids = set()
lamport_clock = 0
vector_clock = {NODE_ID: 0}
lock = threading.Lock()

peer_queues = {peer: Queue() for peer in PEERS}


def send_to_peer(peer, message):
    url = f"http://{peer}/message"
    data = json.dumps(message).encode()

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
        message = queue.get()

        while True:
            try:
                if send_to_peer(peer, message):
                    break
            except Exception:
                time.sleep(1)

        queue.task_done()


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
            self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}"
        )

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with lock:
                result = list(messages)

            return self.reply(200, {"messages": result})

        return self.reply(404, {"error": "not found"})

    def do_POST(self):
        global lamport_clock

        if self.path == "/say":
            data = self.body()
            text = data.get("text")

            if not isinstance(text, str):
                return self.reply(400, {"error": "text must be a string"})

            with lock:
                lamport_clock += 1
                vector_clock[NODE_ID] += 1

                message = {
                    "id": str(uuid.uuid4()),
                    "text": text,
                    "from": NODE_ID,
                    "lamport": lamport_clock,
                    "vc": dict(vector_clock)
                }

                messages.append({
                    "text": text,
                    "from": NODE_ID,
                    "lamport": lamport_clock,
                    "vc": dict(vector_clock)
                })

                seen_ids.add(message["id"])

            for peer in PEERS:
                peer_queues[peer].put(message)

            return self.reply(200, {"status": "sent"})

        if self.path == "/message":
            data = self.body()

            message_id = data.get("id")
            text = data.get("text")
            sender = data.get("from")
            received_clock = data.get("lamport")

            if (
                not isinstance(message_id, str)
                or not isinstance(text, str)
                or not isinstance(sender, str)
                or not isinstance(received_clock, int)
            ):
                return self.reply(400, {"error": "invalid message"})

            with lock:
                if message_id not in seen_ids:
                    lamport_clock = max(lamport_clock, received_clock) + 1
                    received_vc = data.get("vc", {})
                    for node, counter in received_vc.items():
                        vector_clock[node] = max(vector_clock.get(node, 0), counter)
                    vector_clock[NODE_ID] += 1
                    
                    seen_ids.add(message_id)

                    messages.append({
                        "text": text,
                        "from": sender,
                        "lamport": received_clock,
                        "vc": dict(received_vc)
                    })

            return self.reply(200, {"status": "received"})

        return self.reply(404, {"error": "not found"})

    def do_PUT(self):
        return self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
