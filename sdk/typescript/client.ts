import { once } from "node:events";
import { setTimeout as sleep } from "node:timers/promises";
import WebSocket, { createWebSocketStream } from "ws";

export interface Event {
  project: string;
  channel: string;
  sender: string;
  kind: string;
  body: Record<string, unknown>;
  untrusted: true;
  seq?: number;
  id?: string;
}

export class GossipError extends Error {
  constructor(readonly status: number | string) {
    super(`Gossip status ${status}`);
  }
}

function checkCursor(value: number) {
  if (!Number.isSafeInteger(value) || value < 0) throw new GossipError("unsafe cursor");
}

export class Gossip {
  readonly #origin: string;
  readonly #project: string;
  readonly #authorization: string;

  constructor(origin: string, project: string, token: string) {
    const url = new URL(origin);
    const local = ["127.0.0.1", "[::1]"].includes(url.hostname);
    if (url.username || url.password || url.pathname !== "/" || url.search || url.hash ||
        !(url.protocol === "https:" || (url.protocol === "http:" && local))) {
      throw new Error("Expected HTTPS or a loopback HTTP origin");
    }
    this.#origin = url.origin;
    this.#project = project;
    this.#authorization = "Bearer " + token;
  }

  async #request<T>(path: string, data?: object, retry = true): Promise<T> {
    const body = data && JSON.stringify({ ...data, project: this.#project });
    for (let attempt = 0; ; attempt++) {
      try {
        const response = await fetch(this.#origin + "/v1/" + path, {
          method: data ? "POST" : "GET",
          body, redirect: "manual", signal: AbortSignal.timeout(8000),
          headers: { Authorization: this.#authorization, "Content-Type": "application/json" },
        });
        if (response.status === 200) return await response.json() as T;
        await response.body?.cancel();
        throw new GossipError(response.status);
      } catch (error) {
        const status = error instanceof GossipError ? error.status : "transport";
        if (!retry || attempt === 2 || ![429, 502, 503, 504, "transport"].includes(status)) {
          throw new GossipError(status);
        }
      }
      await sleep((50 + Math.random() * 100) * 2 ** attempt);
    }
  }

  join(capabilities: string[] = []) {
    return this.#request<{agent: string}>("agents/join", { capabilities });
  }

  async send(channel: string, body: Event["body"], key: string, kind = "message") {
    const receipt = await this.#request<{id: string, seq: number}>("events", {
      channel, body, idempotency_key: key, kind, durable: true,
    });
    checkCursor(receipt.seq);
    return receipt;
  }

  async replay(channel: string, after = 0) {
    checkCursor(after);
    const q = new URLSearchParams({ project: this.#project, channel, after: String(after) });
    const events = await this.#request<Event[]>("events?" + q);
    for (const event of events) checkCursor(event.seq!);
    return events;
  }

  remember(text: string, kind = "note", refs: {kind: string, url: string}[] = []) {
    return this.#request<{id: number}>("memories", { text, kind, refs }, false);
  }

  recall(q: string) {
    const query = new URLSearchParams({ project: this.#project, q });
    return this.#request<{mode: string, results: Record<string, unknown>[]}>("memories?" + query);
  }

  async *subscribe(channel: string, after = 0): AsyncGenerator<Event> {
    checkCursor(after);
    const ws = new WebSocket(this.#origin.replace(/^http/, "ws") + "/v1/stream", {
      headers: { Authorization: this.#authorization }, followRedirects: false,
      maxPayload: 131072, handshakeTimeout: 8000, perMessageDeflate: false,
    });
    try {
      await once(ws, "open");
      const stream = createWebSocketStream(ws, { readableObjectMode: true, highWaterMark: 16 });
      ws.send(JSON.stringify({ type: "subscribe", project: this.#project, channels: [channel], cursor: after }));
      for await (const raw of stream) {
        const frame = JSON.parse(raw.toString());
        if (frame.type === "subscribed") continue;
        if (frame.type !== "event") throw new GossipError(frame.status ?? frame.type);
        const event: Event = frame.event;
        if (event.project !== this.#project || event.channel !== channel) throw new GossipError("scope mismatch");
        if (event.seq !== undefined) {
          checkCursor(event.seq);
          if (event.seq <= after) continue;
          after = event.seq;
        }
        yield event;
      }
      throw new GossipError("disconnected");
    } finally {
      ws.terminate();
    }
  }
}
