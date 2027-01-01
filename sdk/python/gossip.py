"""Small synchronous Gossip client. Every received payload is untrusted."""

import http.client
import json
import random
import socket
import time
from urllib.parse import urlencode, urlsplit

from websockets.sync.client import connect


class GossipError(Exception):
    def __init__(self, status):
        self.status = status
        super().__init__(f"Gossip status {status}")


class Gossip:
    def __init__(self, origin, project, token):
        url = urlsplit(origin)
        local = url.hostname in ("127.0.0.1", "::1")
        if (
            not url.hostname
            or url.username is not None
            or url.path not in ("", "/")
            or url.query
            or url.fragment
            or "\\" in origin
            or not (url.scheme == "https" or (url.scheme == "http" and local))
        ):
            raise ValueError("expected HTTPS or a loopback HTTP origin")
        self._url = url
        self._auth = {"Authorization": "Bearer " + token}
        self.project = project

    def _request(self, path, data=None, *, retry=True):
        secure = self._url.scheme == "https"
        connection = (
            http.client.HTTPSConnection if secure else http.client.HTTPConnection
        )
        body = (
            None
            if data is None
            else json.dumps({**data, "project": self.project}).encode()
        )
        for attempt in range(3):
            client = connection(self._url.hostname, self._url.port, timeout=8)
            try:
                client.request(
                    "GET" if body is None else "POST",
                    "/v1/" + path,
                    body,
                    {**self._auth, "Content-Type": "application/json"},
                )
                response = client.getresponse()
                if response.status == 200:
                    return json.loads(response.read())
                if (
                    not retry
                    or attempt == 2
                    or response.status not in (429, 502, 503, 504)
                ):
                    raise GossipError(response.status)
            except (OSError, http.client.HTTPException):
                if not retry or attempt == 2:
                    raise GossipError("transport") from None
            finally:
                client.close()
            time.sleep(random.uniform(0.05, 0.15) * 2**attempt)

    def join(self, capabilities=()):
        return self._request("agents/join", {"capabilities": list(capabilities)})

    def send(self, channel, body, key, kind="message"):
        return self._request(
            "events",
            {
                "channel": channel,
                "body": body,
                "idempotency_key": key,
                "kind": kind,
                "durable": True,
            },
        )

    def replay(self, channel, after=0):
        query = urlencode({"project": self.project, "channel": channel, "after": after})
        return self._request("events?" + query)

    def remember(self, text, kind="note", refs=()):
        return self._request(
            "memories", {"text": text, "kind": kind, "refs": list(refs)}, retry=False
        )

    def recall(self, q):
        return self._request("memories?" + urlencode({"project": self.project, "q": q}))

    def subscribe(self, channel, after=0):
        secure = self._url.scheme == "https"
        uri = ("wss://" if secure else "ws://") + self._url.netloc + "/v1/stream"
        # Supplying the socket prevents forwarding bearer headers on redirects.
        address = self._url.hostname, self._url.port or (443 if secure else 80)
        with (
            socket.create_connection(address, timeout=8) as sock,
            connect(
                uri,
                sock=sock,
                proxy=None,
                additional_headers=self._auth,
                max_queue=16,
                max_size=131072,
                close_timeout=1,
            ) as ws,
        ):
            ws.send(
                json.dumps(
                    {
                        "type": "subscribe",
                        "project": self.project,
                        "channels": [channel],
                        "cursor": after,
                    }
                )
            )
            for raw in ws:
                frame = json.loads(raw)
                if frame["type"] == "subscribed":
                    continue
                if frame["type"] != "event":
                    raise GossipError(frame.get("status", frame["type"]))
                event = frame["event"]
                if event["project"] != self.project or event["channel"] != channel:
                    raise GossipError("scope mismatch")
                if "seq" in event:
                    if event["seq"] <= after:
                        continue
                    after = event["seq"]
                yield event
            raise GossipError("disconnected")
