"""Cross-language demo with ephemeral database, tokens and loopback fixtures."""

import hashlib
import json
import secrets
import select
import subprocess as sp
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread

from service import P, Service
from websockets.sync.server import serve

CLIENTS = {
    "python": [sys.executable, "sdk/python/demo.py"],
    "typescript": ["node", "sdk/typescript/dist/demo.js"],
    "rust": ["target/debug/examples/interop"],
}


def config(name, mode, **options):
    return json.dumps(
        {
            "origin": Service.url,
            "project": P,
            "name": name,
            "token": Service.tokens[name],
            "mode": mode,
            **options,
        }
    )


def run(name, mode, **options):
    output = sp.check_output(
        CLIENTS[name], input=config(name, mode, **options), text=True, timeout=15
    )
    return [json.loads(line) for line in output.splitlines()]


def live(name, seq):
    with sp.Popen(CLIENTS[name], stdin=sp.PIPE, stdout=sp.PIPE, text=True) as child:
        try:
            child.stdin.write(config(name, "listen", after=seq[-2]))
            child.stdin.close()
            assert select.select([child.stdout], [], [], 10)[0], "missing replay"
            assert json.loads(child.stdout.readline())["seq"] == seq[-1]
            # Publish only once the receiver has consumed the last replayed row.
            receipt = Service().api(
                "/v1/events",
                {
                    "project": P,
                    "channel": "project",
                    "kind": "live",
                    "body": {"reader": name},
                    "idempotency_key": "live-" + name,
                },
            )
            assert child.wait(timeout=10) == 0
            delivered = json.loads(child.stdout.readline())
            assert delivered["seq"] == receipt["seq"] and delivered["sender"] == "alice"
            seq.append(receipt["seq"])
        finally:
            if child.poll() is None:
                child.kill()


def faults():
    class Retry(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            attempts.append(self.path)
            self.send_response(307)
            self.send_header("Location", "/must-not-follow")
            self.end_headers()

        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["content-length"])))
            attempts.append(payload)
            self.send_response(503 if len(attempts) == 1 else 200)
            self.end_headers()
            self.wfile.write(b'{"id":"9","seq":9}')

    def duplicates(ws):
        assert json.loads(ws.recv(timeout=5))["cursor"] == 8
        for seq in (8, 9, 9, 10):
            ws.send(
                json.dumps(
                    {
                        "type": "event",
                        "event": {
                            "project": P,
                            "channel": "project",
                            "id": str(seq),
                            "seq": seq,
                            "untrusted": True,
                        },
                    }
                )
            )

    with (
        HTTPServer(("127.0.0.1", 0), Retry) as http,
        serve(duplicates, "127.0.0.1", 0) as ws,
    ):
        Thread(target=http.serve_forever, daemon=True).start()
        Thread(target=ws.serve_forever, daemon=True).start()
        try:
            for name in CLIENTS:
                attempts = []
                assert (
                    run(name, "retry", origin=f"http://127.0.0.1:{http.server_port}")[
                        0
                    ]["seq"]
                    == 9
                )
                assert len(attempts) == 2 and attempts[0] == attempts[1]
                assert attempts[0]["idempotency_key"] == name
                events = run(
                    name,
                    "listen",
                    origin=f"http://127.0.0.1:{ws.socket.getsockname()[1]}",
                    after=8,
                )
                assert [e["seq"] for e in events] == [9, 10]
                print(name, "retry and duplicate suppression passed")
                origin = f"http://127.0.0.1:{http.server_port}"
                attempts = []
                assert run(name, "deny", origin=origin) == [307]
                assert len(attempts) == 1
                attempts = []
                assert run(name, "unavailable", origin=origin) == [503]
                assert len(attempts) == 1
                print(name, "redirect rejection and single-attempt memory write passed")
        finally:
            http.shutdown()


def main():
    if not __debug__:
        raise RuntimeError("Assertions required")
    try:
        Service.setUpClass()
        seq = []
        for name in CLIENTS:
            token = Service.tokens[name] = secrets.token_hex(32)
            digest = hashlib.sha256(token.encode()).hexdigest()
            Service.sql(f"""INSERT INTO agents(project,agent,token_hash,channels)
                VALUES('{P}','{name}',decode('{digest}','hex'),'{{project}}')""")
            seq.append(run(name, "write")[0]["seq"])
        assert len(set(seq)) == 3
        Service.stop(crash=True)
        Service.start()
        for name in CLIENTS:
            events, memories = run(name, "read")[0]
            assert [e["seq"] for e in events] == seq
            assert [e["sender"] for e in events] == list(CLIENTS)
            assert {m["author"] for m in memories["results"]} == set(CLIENTS)
            assert all(e["untrusted"] for e in events + memories["results"])
            assert run(name, "deny", project="other/gossip") == [403]
            print(name, "idempotent send, restart, recall and tenant denial passed")
        for name in CLIENTS:
            live(name, seq)
            print(name, "cursor replay to live delivery passed")
        faults()
        Service.sql("ALTER TABLE events ALTER COLUMN seq RESTART WITH 9007199254740993")
        assert run("typescript", "unsafe", after=seq[-1]) == [True]
        print("typescript rejected unsafe send, replay and subscription cursors")
    finally:
        Service.doClassCleanups()


if __name__ == "__main__":
    main()
