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
        self.sql("UPDATE admin_sessions SET expires_at=now()")
        self.call(session, status=401, headers=auth)
        for _ in range(6):
            self.call(login, default, status=401)
        self.call(login, default, status=429)
        audit = self.sql("SELECT string_agg(action, ',' ORDER BY id) FROM admin_audit")
        self.assertEqual(audit, "initialized,login,password_changed,login")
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
        self.assertEqual(self.sql("SELECT action FROM admin_audit ORDER BY id DESC LIMIT 1 OFFSET 1"),
                         "operator_recovery")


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
