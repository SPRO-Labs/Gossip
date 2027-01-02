"use strict";
const login = document.querySelector("#login");
const settings = document.querySelector("#settings");
const change = document.querySelector("#change");
const status = document.querySelector("#status");
const lanHttp = !["127.0.0.1", "[::1]", "localhost"].includes(location.hostname);
if (lanHttp) {
  document.querySelector("#proof-field").hidden = true;
  document.querySelector("#proof-help").textContent = "For first use, paste your one-time setup code in Password.";
  document.querySelector("#agent-origin").value = location.origin;
}
let csrf;

async function post(action, body) {
  const headers = {"Content-Type": "application/json"};
  if (csrf) headers["X-CSRF-Token"] = csrf;
  const response = await fetch("/admin/api/" + action, {
    method: "POST", headers, body: JSON.stringify(body), redirect: "error"
  });
  if (!response.ok) throw new Error(
    response.status === 429 ? "Too many attempts. Try again in one minute." :
      "Request rejected (" + response.status + ")."
  );
  return response;
}

function signedOut(message) {
  csrf = undefined;
  hideOperator();
  settings.hidden = true;
  login.hidden = false;
  status.textContent = message;
  login.elements.password.focus();
}

login.addEventListener("submit", async event => {
  event.preventDefault();
  const data = Object.fromEntries(new FormData(login));
  try {
    const result = await (await post("login", data)).json();
    csrf = result.csrf;
    login.hidden = true;
    settings.hidden = false;
    status.textContent = result.must_change ? "Change your password to finish setup." : "Signed in.";
    if (result.must_change) change.elements.password.focus();
    else await showOperator();
  } catch (error) {
    status.textContent = error.message;
  } finally {
    login.reset();
  }
});

change.addEventListener("submit", async event => {
  event.preventDefault();
  try {
    await post("password", Object.fromEntries(new FormData(change)));
    signedOut("Password changed. Sign in with the new password.");
  } catch (error) {
    status.textContent = error.message;
  } finally {
    change.reset();
  }
});

document.querySelector("#logout").addEventListener("click", async () => {
  try {
    await post("logout", {});
    signedOut("Signed out.");
  } catch (error) {
    status.textContent = error.message;
  }
});

const byId = id => document.getElementById(id);
const projectForm = byId("project-form");
const agentForm = byId("agent-form");
const runtime = byId("runtime");
const inspectForm = byId("inspect-form");
let project, credential, inspectQuery, inspectCursor, liveTimer, previousHealth;
let liveRows = [];
let inspectionVersion = 0;

async function read(endpoint, params = {}) {
  const response = await fetch("/admin/api/" + endpoint + "?" + new URLSearchParams(params), {
    headers: {"X-CSRF-Token": csrf}, redirect: "error"
  });
  if (!response.ok) throw new Error("Request rejected (" + response.status + ").");
  return response.json();
}

function run(work) {
  return async event => {
    event?.preventDefault();
    try { await work(event); }
    catch (error) { status.textContent = error.message; }
  };
}

function stopLive() {
  clearInterval(liveTimer);
  liveTimer = undefined;
  byId("live").textContent = "Start live messages";
  inspectionVersion++;
}

function clearCredentials() {
  credential = undefined;
  byId("config").value = "";
  byId("credentials").hidden = true;
}

function hideOperator() {
  byId("operator").hidden = true;
  clearCredentials();
  stopLive();
  project = undefined;
  byId("agent-pane").disabled = true;
  byId("scope").textContent = "Select a project to manage its agents.";
  for (const id of ["projects", "agents", "records", "health"]) byId(id).textContent = "";
  previousHealth = undefined;
}

function renderList(id, items, describe, choose) {
  const elements = items.map(item => {
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = describe(item);
    button.addEventListener("click", run(() => choose(item)));
    return button;
  });
  byId(id).replaceChildren(...elements);
}

async function listProjects(after = "") {
  const page = await read("projects", {after});
  renderList("projects", page.items, row => [row.project, row.display_name, row.archived ? "archived" : ""].filter(Boolean).join(" · "), async row => {
    stopLive();
    clearCredentials();
    project = row.project;
    projectForm.elements.project.value = project;
    projectForm.elements.display_name.value = row.display_name ?? "";
    agentForm.reset();
    byId("scope").textContent = project;
    byId("agent-pane").disabled = false;
    byId("records").textContent = "";
    byId("more-records").hidden = true;
    await listAgents();
  });
  byId("more-projects").hidden = !page.next;
  byId("more-projects").onclick = run(() => listProjects(page.next));
}

async function listAgents(after = "") {
  const selected = project;
  const page = await read("agents", {project: selected, after});
  if (project !== selected) return;
  renderList("agents", page.items, row => row.agent + " · " + (row.removed ? "removed" : row.revoked ? "disabled" : row.online ? "online" : "offline"), row => {
    agentForm.elements.agent.value = row.agent;
    agentForm.elements.channels.value = row.channels.join(", ");
  });
  byId("more-agents").hidden = !page.next;
  byId("more-agents").onclick = run(() => listAgents(page.next));
}

projectForm.addEventListener("submit", run(async event => {
  const action = event.submitter.value;
  const data = Object.fromEntries(new FormData(projectForm));
  if (action === "archive" && !confirm("Archive this project and disable all its agents?")) return;
  await post("projects", {...data, display_name: data.display_name || null, action});
  status.textContent = "Project saved.";
  await listProjects();
  if (project === data.project) await listAgents();
}));

agentForm.addEventListener("submit", run(async event => {
  const action = event.submitter.value;
  const {agent, channels} = Object.fromEntries(new FormData(agentForm));
  if (action === "remove" && !confirm("Remove this agent and revoke access? Its history will remain.")) return;
  const selected = project;
  clearCredentials();
  const result = await (await post("agents", {
    project: selected, agent, action,
    channels: ["create", "edit"].includes(action) ? channels.split(",").map(c => c.trim()) : null
  })).json();
  if (result.token) {
    credential = result;
    byId("credentials").hidden = false;
    makeConfig();
  }
  status.textContent = "Agent saved.";
  if (project === selected) await listAgents();
}));

function makeConfig() {
  if (!credential) return;
  const field = byId("config");
  field.value = "";
  try {
    const origin = new URL(byId("agent-origin").value);
    const loopback = ["127.0.0.1", "[::1]", "localhost"].includes(origin.hostname);
    if (!(origin.protocol === "https:" || origin.protocol === "http:" && (loopback || lanHttp && origin.origin === location.origin))
        || origin.username || origin.password || origin.pathname !== "/" || origin.search || origin.hash) {
      throw new Error("Use a trusted HTTPS origin or loopback HTTP.");
    }
    const {token, project} = credential;
    field.value = JSON.stringify({
      mcpServers: {gossip: {url: origin.origin + "/mcp", headers: {Authorization: "Bearer " + token}}},
      sdk: {origin: origin.origin, project, token}
    }, null, 2);
  } catch (error) { status.textContent = error.message; }
}
byId("agent-origin").addEventListener("input", makeConfig);
byId("copy").onclick = run(async () => {
  if (!byId("config").value) return;
  if (navigator.clipboard) {
    await navigator.clipboard.writeText(byId("config").value);
  } else {
    byId("config").focus();
    byId("config").select();
    if (!document.execCommand("copy")) {
      status.textContent = "Configuration selected. Use your browser’s copy command.";
      return;
    }
  }
  status.textContent = "Configuration copied.";
});
byId("dismiss").onclick = clearCredentials;

async function loadSettings() {
  const result = await read("settings");
  for (const element of runtime.elements) {
    if (element.name) element.value = result.saved[element.name] ?? "";
  }
  byId("settings-info").textContent = result.restart_required ?
    "Saved changes will apply on restart." : "Saved settings are active.";
  byId("settings-info").textContent += " Database credentials, embedding destination and listener addresses are operator-managed.";
}

runtime.addEventListener("submit", run(async () => {
  const data = {};
  for (const [key, value] of new FormData(runtime)) {
    data[key] = value === "" ? null : key === "model" ? value : key === "embeddings" ? value === "true" : Number(value);
  }
  await post("settings", data);
  await loadSettings();
}));

async function loadHealth() {
  const current = await read("health");
  const now = performance.now();
  const p = current.process;
  const elapsed = previousHealth && (now - previousHealth.now) / 1000;
  const acks = previousHealth && p.durable_acks - previousHealth.acks;
  const ackRate = elapsed && acks >= 0 ? (acks / elapsed).toFixed(1) : "refresh to sample";
  const latency = acks > 0 ? ((p.publish_us_total - previousHealth.micros) / acks / 1000).toFixed(3) : "no new ACKs";
  previousHealth = {now, acks:p.durable_acks, micros:p.publish_us_total};
  byId("health").textContent = [
    current.ready ? "Ready" : "Database durability check failed",
    "Durable ACKs/s: " + ackRate, "Mean publish milliseconds: " + latency,
    JSON.stringify(p, null, 2)
  ].join("\n");
}
byId("health-refresh").onclick = run(loadHealth);

async function showOperator() {
  byId("operator").hidden = false;
  await listProjects();
  await loadSettings();
  await loadHealth();
}

async function inspectPage(params, append = false) {
  const version = ++inspectionVersion;
  const selected = project;
  const result = await read("inspect", {...params, project: selected});
  if (version !== inspectionVersion || selected !== project) return;
  if (result.next !== null) inspectCursor = result.next;
  liveRows = (append ? liveRows.concat(result.items) : result.items).slice(-50);
  byId("records").textContent = liveRows.length ? JSON.stringify(liveRows, null, 2) : "No matching records.";
  byId("more-records").hidden = !result.more || Boolean(liveTimer);
}

inspectForm.addEventListener("submit", run(async () => {
  if (!project) throw new Error("Select a project first.");
  stopLive();
  inspectQuery = Object.fromEntries(new FormData(inspectForm));
  inspectCursor = undefined;
  await inspectPage(inspectQuery);
}));
byId("more-records").onclick = run(() => inspectPage({
  ...inspectQuery, [inspectQuery.view === "leases" ? "after" : "cursor"]: inspectCursor
}));
byId("live").onclick = run(async () => {
  if (liveTimer) { stopLive(); return; }
  if (!project) throw new Error("Select a project first.");
  inspectCursor = "0";
  liveRows = [];
  let busy = false;
  async function poll() {
    if (busy) return;
    busy = true;
    try { await inspectPage({view:"messages", cursor:inspectCursor}, true); }
    catch (error) { stopLive(); status.textContent = error.message; }
    finally { busy = false; }
  }
  byId("live").textContent = "Stop live messages";
  liveTimer = setInterval(poll, 2000);
  await poll();
});
