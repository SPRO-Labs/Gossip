"""Administrator browser/API fixture on disposable PostgreSQL and loopback."""
import json
import os
import secrets
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import service


class Admin(service.Service):
    @classmethod
    def setUpClass(cls):
        directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        cls.proof = secrets.token_hex(32)
        path = Path(directory.name) / "proof"
        with open(path, "x", opener=private_file) as file:
            file.write(cls.proof)
        cls.fixture_dir = Path(directory.name)
        cls.options = {"GOSSIP_ADMIN": "yes", "GOSSIP_ADMIN_BIND": "127.0.0.1:0", "GOSSIP_ADMIN_BOOTSTRAP_PROOF_FILE": str(path)}
        super().setUpClass()

    @classmethod
    def start(cls, **options):
        super().start(**(cls.options | options))

    def call(self, path, data=None, *, status=200, headers=None):
        headers = {"Origin": self.admin_url, "Content-Type": "application/json"} | (headers or {})
        req = Request(self.admin_url + path, None if data is None else json.dumps(data).encode(), headers)
        try:
            with urlopen(req, timeout=8) as response:
                self.assertEqual(response.status, status)
                return response.read(), response.headers
        except HTTPError as error:
            self.assertEqual(error.code, status)
            return error.read(), error.headers

    def test_operator_password_workflow(self):
        self.api("/admin", status=404)
        page, headers = self.call("/admin")
        self.assertIn(b"Change password", page)
        self.assertEqual(headers["Cache-Control"], "no-store")
        login = "/admin/api/login"
        change = "/admin/api/password"
        session = "/admin/api/session"
        default = {"username": "admin", "password": "admin"}
        full = default | {"proof": self.proof}
        self.call(login, full, status=403, headers={"X-Forwarded-For": "127.0.0.1"})
        self.call(login, full, status=403, headers={"Forwarded": "for=127.0.0.1"})
        self.call(login, full, status=403, headers={"Origin": "https://elsewhere.invalid"})
        self.call(login, full, status=403, headers={"Host": "elsewhere.invalid"})
        self.call(login, default | {"username": "admin' OR '1'='1"}, status=401)
        self.call(login, default, status=401)
        self.call(session, status=401, headers={"Authorization": "Bearer " + self.tokens["alice"]})
        content, headers = self.call(login, full)
        result = json.loads(content)
        self.assertTrue(result["must_change"])
        cookie = headers["Set-Cookie"]
        for flag in ("Secure", "HttpOnly", "SameSite=Strict", "Max-Age=1800", "Path=/"):
            self.assertIn(flag, cookie)
        auth = {"Cookie": cookie.split(";")[0], "X-CSRF-Token": result["csrf"]}
        self.assertTrue(json.loads(self.call(session, headers=auth)[0])["must_change"])
        self.call("/admin/api/projects", status=403, headers=auth)
        self.call("/admin/api/projects", {"project":"test/block","action":"create"}, status=403, headers=auth)
        self.call("/admin/api/settings", {"write_limit":1}, status=403, headers=auth)
        new = {"password": secrets.token_hex(24)}
        self.call(change, new, status=403, headers={"Cookie": auth["Cookie"]})
        self.call(change, {"password": "admin"}, status=400, headers=auth)
        self.call(change, new, status=204, headers=auth)
        self.call(session, status=401, headers=auth)
        self.assertEqual(self.sql("SELECT count(*) FROM admin_sessions"), "0")
        self.assertEqual(self.sql("SELECT bootstrap_proof IS NULL AND NOT must_change AND password_hash LIKE '$argon2id$%' FROM admin_account"), "t")
        self.stop()
        self.start(GOSSIP_ADMIN_BOOTSTRAP_PROOF_FILE="")
        self.call(login, full, status=401)
        content, headers = self.call(login, {"username": "admin"} | new)
        result = json.loads(content)
        self.assertFalse(result["must_change"])
        auth = {"Cookie": headers["Set-Cookie"].split(";")[0], "X-CSRF-Token": result["csrf"]}
        self.exercise_operator(auth)
        self.stop()
        self.start()
        content, headers = self.call(login, {"username": "admin"} | new)
        active_auth = {"Cookie": headers["Set-Cookie"].split(";")[0],
                       "X-CSRF-Token": json.loads(content)["csrf"]}
        active = json.loads(self.call("/admin/api/settings", headers=active_auth)[0])
        self.assertFalse(active["restart_required"])
        self.assertEqual(active["active"]["write_limit"], 10)
        self.assertEqual(active["connections"]["pool_size"], 4)
        auth = active_auth
        self.sql("UPDATE admin_sessions SET expires_at=now()")
        self.call(session, status=401, headers=auth)
        for _ in range(7):
            self.call(login, default, status=401)
        self.call(login, default, status=429)
        audit = self.sql("SELECT string_agg(action, ',' ORDER BY id) FROM admin_audit")
        self.assertTrue(audit.startswith("initialized,login,password_changed,login,"))
        self.assertIn("agent_rotated", audit)
        self.assertIn("settings_saved", audit)
        self.assertNotIn(new["password"], audit)

        recovery = secrets.token_hex(24)
        path = self.fixture_dir / "recovery"
        with open(path, "x", opener=private_file) as file:
            file.write(recovery)
        self.stop()
        try:
            subprocess.run(
                [os.getenv("GOSSIP_BIN", "target/debug/gossipd"), "admin-recover"],
                env={"DATABASE_URL": self.db, "GOSSIP_ADMIN_RECOVERY_PASSWORD_FILE": str(path)},
                check=True, capture_output=True,
            )
        finally:
            self.start()
        self.assertEqual(self.sql("SELECT count(*) FROM admin_sessions"), "0")
        self.call(login, {"username": "admin"} | new, status=401)
        data, _ = self.call(login, {"username": "admin", "password": recovery})
        self.assertTrue(json.loads(data)["must_change"])
        self.assertEqual(self.sql("SELECT config->>'pool_size' FROM admin_settings"), "4")
        self.assertEqual(self.sql("SELECT count(*) FROM projects WHERE project='qa/demo'"), "1")
        self.assertEqual(self.sql("SELECT action FROM admin_audit ORDER BY id DESC LIMIT 1 OFFSET 1"),
                         "operator_recovery")

    def exercise_operator(self, auth):
        from urllib.parse import urlencode
        from websockets.sync.client import connect

        def request(resource, body=None, *, status=200, **params):
            path = "/admin/api/" + resource
            if params:
                path += "?" + urlencode(params)
            return json.loads(self.call(path, body, status=status, headers=auth)[0])

        project = "qa/demo"
        quote = "Demo'; SELECT 'literal"
        self.call("/admin/api/projects", {"project":project,"action":"create"}, status=403,
                  headers={"Cookie":auth["Cookie"]})
        request("projects", {"project": "qa/'", "action":"create"}, status=400)
        request("projects", {"project":project,"action":"create","display_name":quote})
        request("projects", {"project":project,"action":"edit","display_name":quote})
        self.assertIn(quote, [p["display_name"] for p in request("projects")["items"]])
        request("projects", after="' OR '1'='1", status=400)
        request("agents", project=project, sort="agent DESC", status=400)
        request("agents", {"project":project,"agent":"user';","action":"create","channels":["project"]}, status=400)
        request("agents", {"project":project,"agent":"first","action":"create","channels":["project'"]}, status=400)

        def agent(name, action, **kwargs):
            return request("agents", {"project":project,"agent":name,"action":action} | kwargs)

        for name in ("first", "second"):
            self.tokens[name] = agent(name, "create", channels=["project"])["token"]
        self.assertNotIn(self.tokens["first"], json.dumps(request("agents", project=project)))
        self.assertEqual(request("agents", project="other/gossip")["items"][0]["agent"], "eve")
        event = {"project":project,"channel":"project","kind":"test","body":{"text":quote},"idempotency_key":"test"}
        receipt = self.api("/v1/events", event, "first")
        self.assertTrue(receipt["durable"])
        route = "/v1/events?" + urlencode({"project":project})
        self.assertEqual(self.api(route, who="second")[0]["sender"], "first")
        self.api(route, who="eve", status=403)
        self.api("/v1/memories", {"project":project,"kind":"handoff","text":quote}, "first")
        self.api("/v1/memories", {"project":"other/gossip","kind":"note","text":"foreign-only"}, "eve")
        self.assertEqual(len(request("inspect", project=project, view="messages")["items"]), 1)
        self.assertEqual(len(request("inspect", project=project, view="handoffs", q="literal")["items"]), 1)
        self.assertEqual(request("inspect", project=project, view="memory", q="foreign-only")["items"], [])
        request("inspect", project=project, view="memory", q="' OR '1'='1")
        request("inspect", project=project, view="messages", cursor="0;x", status=400)

        with connect(self.url.replace("http:", "ws:") + "/v1/stream",
                     additional_headers={"Authorization":"Bearer "+self.tokens["second"]},
                     proxy=None, close_timeout=1) as ws:
            ws.send(json.dumps({"type":"subscribe","project":project,"channels":["project"],"cursor":0}))
            self.assertEqual(json.loads(ws.recv(timeout=5))["type"], "subscribed")
            self.assertEqual(json.loads(ws.recv(timeout=5))["event"]["sender"], "first")
            rotated = agent("second", "rotate")["token"]
            ws.send(json.dumps({"type":"heartbeat"}))
            self.assertEqual(json.loads(ws.recv(timeout=5))["status"], 401)
            self.api(route, who="second", status=401)
            self.tokens["second"] = rotated
        agent("first", "edit", channels=["private"])
        self.api(route + "&channel=project", who="first", status=403)
        agent("first", "remove")
        self.api(route, who="first", status=401)
        self.assertEqual(self.api(route, who="second")[0]["sender"], "first")
        restored = agent("first", "restore")["token"]
        self.api(route, who="first", status=401)
        self.tokens["first"] = restored
        request("projects", {"project":project,"action":"archive"})
        self.api(route, who="second", status=401)
        request("projects", {"project":project,"action":"restore"})
        self.api(route, who="second", status=401)
        request("settings", {"model":"x'); SELECT 1","write_limit":1}, status=400)
        request("settings", {"database_url":"secret"}, status=422)
        request("settings", {"pool_size":4,"write_limit":10,"embeddings":False})
        result = request("settings")
        self.assertTrue(result["restart_required"])
        self.assertNotIn(self.db, json.dumps(result))
        self.assertEqual(self.sql("SELECT count(*) FROM events WHERE project='qa/demo'"), "1")
        self.assertEqual(self.sql("SELECT to_regclass('agents') IS NOT NULL"), "t")


def private_file(path, flags):
    return os.open(path, flags, 0o600)


if __name__ == "__main__":
    if sys.argv[1:] == ["--browser-fixture"]:
        try:
            Admin.setUpClass()
            print(json.dumps({"url": Admin.admin_url + "/admin", "synthetic_proof": Admin.proof}), flush=True)
            sys.stdin.readline()
        finally:
            Admin.doClassCleanups()
    else:
        suite = unittest.TestSuite([Admin("test_operator_password_workflow")])
        result = unittest.TextTestRunner(verbosity=2).run(suite)
        raise SystemExit(not result.wasSuccessful())
