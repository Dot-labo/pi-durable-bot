import { createHmac } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";

export const TOKEN = "fake-line-access-token-for-local-tests";
export const SECRET = "fake-line-channel-secret-for-local-tests";
export const USER = `U${"1".repeat(32)}`;
export const GROUP = `C${"2".repeat(32)}`;
export const ROOM = `R${"3".repeat(32)}`;
export const BOT = { userId: `U${"9".repeat(32)}`, displayName: "Pots" };
export interface Call {
  path: string;
  method: string;
  body: Record<string, any>;
  retryKey?: string;
  query: Record<string, string>;
}
export function message(id = "1", source: Record<string, string | undefined> = { type: "user", userId: USER }, timestamp = Date.now()) {
  return {
    type: "message",
    webhookEventId: `event-${id}`,
    timestamp,
    source,
    replyToken: `reply-${id}`,
    mode: "active",
    deliveryContext: { isRedelivery: false },
    message: { type: "text", id, text: "hello" },
  };
}
export function signature(body: string): string {
  return createHmac("sha256", SECRET).update(body).digest("base64");
}
export async function deliver(url: string, events: unknown[], valid = true): Promise<Response> {
  const body = JSON.stringify({ destination: BOT.userId, events });
  return fetch(url, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "x-line-signature": valid ? signature(body) : "invalid",
    },
    body,
  });
}
export async function fakeLine() {
  const calls: Call[] = [];
  const files = new Map<string, Uint8Array>();
  const scripted = new Map<string, { status: number; body: unknown }[]>();
  const consumed = new Set<string>();
  const retries = new Map<string, unknown>();
  let nextMessage = 500;
  const server = createServer(async (request, response) => {
    if (request.headers.authorization !== `Bearer ${TOKEN}`) {
      response.writeHead(401).end();
      return;
    }
    const url = new URL(request.url!, "http://localhost");
    const path = url.pathname;
    const body = Buffer.concat(await request.toArray());
    const call: Call = {
      method: request.method!,
      query: Object.fromEntries(url.searchParams),
      path,
      body: body.length ? JSON.parse(body.toString("utf8")) : {},
      ...(typeof request.headers["x-line-retry-key"] === "string" ? { retryKey: request.headers["x-line-retry-key"] } : {}),
    };
    calls.push(call);
    const script = scripted.get(path)?.shift();
    if (script) {
      response.writeHead(script.status, { "content-type": "application/json" }).end(JSON.stringify(script.body));
      return;
    }
    const content = /^\/v2\/bot\/message\/([^/]+)\/content$/.exec(path);
    if (content) {
      const bytes = files.get(content[1]!);
      response
        .writeHead(bytes ? 200 : 404, {
          "content-type": "application/octet-stream",
          ...(bytes ? { "content-length": String(bytes.length) } : {}),
        })
        .end(bytes);
      return;
    }
    let result: unknown = {};
    if (path === "/v2/bot/info") result = BOT;
    if (path === "/v2/bot/message/reply" || path === "/v2/bot/message/push") {
      if (path.endsWith("/reply")) {
        const token = call.body.replyToken as string;
        if (consumed.has(token)) {
          response.writeHead(400, { "content-type": "application/json" }).end(JSON.stringify({ message: "Invalid reply token" }));
          return;
        }
        consumed.add(token);
      }
      result = {
        sentMessages: (call.body.messages as unknown[]).map(() => ({
          id: String(nextMessage++),
        })),
      };
      if (call.retryKey) {
        if (retries.has(call.retryKey)) {
          response
            .writeHead(409, {
              "content-type": "application/json",
              "x-line-accepted-request-id": "accepted",
            })
            .end(JSON.stringify({ message: "The retry key is already accepted" }));
          return;
        }
        retries.set(call.retryKey, result);
      }
    }
    response.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(result));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    calls,
    files,
    script(path: string, ...answers: { status: number; body: unknown }[]) {
      scripted.set(path, [...(scripted.get(path) ?? []), ...answers]);
    },
    deliver,
    async close() {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}
