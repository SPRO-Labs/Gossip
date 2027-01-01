"""Disposable integration fixture. Never consult a caller's DATABASE_URL."""
import hashlib
import json
import os
import secrets
import subprocess as sp
import time
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

P = "synthetic/gossip"


class Service(unittest.TestCase):
    @classmethod
    def sql(cls, sql, db="postgres"):
        return sp.check_output(["docker", "exec", "-i", cls.container, "psql",
                                "-U", "postgres", "-d", db, "-XqAt", "-v", "ON_ERROR_STOP=1"],
                               input=sql, text=True).strip()

    @classmethod
    def setUpClass(cls):
        password = secrets.token_hex(24)
        cls.container = sp.check_output([
            "docker", "run", "--rm", "-d", "--memory=384m", "--cpus=1",
            "-e", "POSTGRES_PASSWORD", "-p", "127.0.0.1::5432",
            "pgvector/pgvector:pg17", "-c", "shared_buffers=32MB"],
            env=dict(os.environ, POSTGRES_PASSWORD=password), text=True).strip()
        cls.addClassCleanup(sp.check_call, ["docker", "stop", "-t", "3", cls.container])
        port = sp.check_output(["docker", "port", cls.container, "5432/tcp"],
                               text=True).strip().split(":")[-1]
        cls.db = f"postgres://postgres:{password}@127.0.0.1:{port}/postgres"
        for _ in range(100):
            if sp.call(["docker","exec",cls.container,"pg_isready","-h","127.0.0.1","-U","postgres"],
                       stdout=sp.DEVNULL) == 0:
                break
            time.sleep(.1)
        cls.start()
        cls.addClassCleanup(cls.stop)
        cls.tokens = {}
        for agent, project, grants in [("alice",P,"project,direct"),("bob",P,"project,direct"),
                                       ("eve","other/gossip","project"),("limited",P,"private"),
                                       ("carl","synthetic/other","project")]:
            token = cls.tokens[agent] = secrets.token_hex(32)
            digest = hashlib.sha256(token.encode()).hexdigest()
            cls.sql(f"""INSERT INTO projects(project) VALUES('{project}') ON CONFLICT DO NOTHING;
                INSERT INTO agents(project,agent,token_hash,channels)
                VALUES('{project}','{agent}',decode('{digest}','hex'),'{{{grants}}}');""")

    @classmethod
    def start(cls, **options):
        env = dict(DATABASE_URL=cls.db,GOSSIP_BIND="127.0.0.1:0",**options)
        cls.proc = sp.Popen([os.getenv("GOSSIP_BIN","target/debug/gossipd")],
                            env=env, stdout=sp.PIPE, text=True)
        for line in cls.proc.stdout:
            fields = json.loads(line)["fields"]
            if "address" in fields:
                cls.url = "http://" + fields["address"]
                return
        raise RuntimeError("startup failed")

    @classmethod
    def stop(cls, crash=False):
        if crash:
            cls.proc.kill()
        else:
            cls.proc.terminate()
        status = cls.proc.wait(timeout=8)
        cls.proc.stdout.close()
        if not crash and status:
            raise RuntimeError("unclean shutdown")

    def api(self, path, data=None, who="alice", status=200, method=None, **headers):
        if who:
            headers["Authorization"] = "Bearer " + self.tokens[who]
        req = Request(self.url + path, None if data is None else json.dumps(data).encode(),
                      {"Content-Type":"application/json",**headers}, method=method)
        try:
            with urlopen(req, timeout=8) as res:
                self.assertEqual(res.status, status)
                return json.load(res) if res.headers.get_content_type()=="application/json" else res.read()
        except HTTPError as e:
            self.assertEqual(e.code, status, path)

    def test_identity(self):
        self.api("/healthz", who=None)
        self.api("/readyz", who=None)
        path = "/v1/agents?project=" + P
        self.api(path, who=None, status=401)
        for agent in ("alice","bob"):
            self.assertEqual(self.api("/v1/agents/join",{"project":P},agent)["agent"],agent)
        self.assertEqual({a["agent"] for a in self.api(path)}, {"alice","bob"})
        for agent in ("eve","carl","limited"):
            self.api(path,who=agent,status=403)
        self.api("/v1/agents/join",{"project":P,"agent":"bob"},status=422)
        self.api(path, Origin="https://example.invalid",status=403)
        self.sql("UPDATE agents SET revoked=true WHERE agent='carl'")
        self.api(path,who="carl",status=401)
        self.sql("UPDATE agents SET revoked=false WHERE agent='carl'")
        self.stop()
        self.start()
        self.assertEqual(len(self.api(path)),2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
