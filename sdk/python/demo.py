"""Run from scripts/test-sdks. The fixture supplies a synthetic identity on stdin."""

import json
import sys

from gossip import Gossip, GossipError

cfg = json.load(sys.stdin)
client = Gossip(cfg["origin"], cfg["project"], cfg["token"])
name = cfg["name"]
mode = cfg["mode"]
if mode == "write":
    client.join([name])
    one = client.send("project", {"name": name}, name)
    assert client.send("project", {"name": name}, name) == one
    client.remember("interoperability " + name)
    print(json.dumps(one))
elif mode == "read":
    print(json.dumps([client.replay("project"), client.recall("interoperability")]))
elif mode == "listen":
    stream = client.subscribe("project", cfg["after"])
    for _ in range(2):
        print(json.dumps(next(stream)), flush=True)
    stream.close()
elif mode in ("deny", "unavailable"):
    try:
        if mode == "unavailable":
            client.remember("single attempt")
        else:
            client.replay("project")
    except GossipError as error:
        print(error.status)
elif mode == "retry":
    print(json.dumps(client.send("project", {"name": name}, name)))
