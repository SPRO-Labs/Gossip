import { readFileSync } from "node:fs";
import { deepStrictEqual, rejects } from "node:assert";
import { Gossip, GossipError } from "./client.js";

const cfg = JSON.parse(readFileSync(0, "utf8"));
const { name, mode } = cfg;
const client = new Gossip(cfg.origin, cfg.project, cfg.token);

if (mode === "write") {
  await client.join([name]);
  const one = await client.send("project", { name }, name);
  deepStrictEqual(await client.send("project", { name }, name), one);
  await client.remember("interoperability " + name);
  console.log(JSON.stringify(one));
} else if (mode === "read") {
  console.log(JSON.stringify([await client.replay("project"), await client.recall("interoperability")]));
} else if (mode === "listen") {
  let count = 0;
  for await (const event of client.subscribe("project", cfg.after)) {
    console.log(JSON.stringify(event));
    if (++count === 2) break;
  }
} else if (mode === "deny" || mode === "unavailable") {
  try {
    if (mode === "unavailable") await client.remember("single attempt");
    else await client.replay("project");
  } catch (error) {
    if (!(error instanceof GossipError)) throw error;
    console.log(error.status);
  }
} else if (mode === "unsafe") {
  const unsafe = { status: "unsafe cursor" };
  await rejects(client.send("project", {}, "unsafe"), unsafe);
  await rejects(client.replay("project"), unsafe);
  await rejects(client.subscribe("project", cfg.after).next(), unsafe);
  await rejects(client.replay("project", Number.MAX_SAFE_INTEGER + 1), unsafe);
  console.log(true);
} else if (mode === "retry") {
  console.log(JSON.stringify(await client.send("project", { name }, name)));
}
