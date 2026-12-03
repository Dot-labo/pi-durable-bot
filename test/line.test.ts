import { createServer } from "node:http";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { AddressInfo } from "node:net";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { createChannel } from "../src/channels/line/index.ts";
import type { ChannelAdapter, ChannelHttp, ChannelRequest, ChannelResponse, ChannelSink, Happening } from "../src/core/channel.ts";
import { BOT, GROUP, ROOM, SECRET, TOKEN, USER, deliver, fakeLine, message, signature } from "./support/line.ts";

let dir: string;
let line: Awaited<ReturnType<typeof fakeLine>>;
let channel: ChannelAdapter;
let handler: (request: ChannelRequest) => Promise<ChannelResponse>;
let closed: boolean;
let now: number;
const stored: { id: string; raw: unknown }[] = [];
const logs: unknown[] = [];
const http: ChannelHttp = {
  serve: (fn) => {
    handler = fn;
    return {
      path: "/channel/test/line",
      close: () => {
        closed = true;
      },
    };
  },
  publicUrl: () => "https://bot.example",
};
function sink(
  receive: ChannelSink["receive"] = async (id, raw) => {
    if (!stored.some((entry) => entry.id === id)) stored.push({ id, raw });
  },
): ChannelSink {
  return {
    receive,
    newestMessage: async () => undefined,
    logged: async () => stored.map((entry) => entry.raw),
    threads: async () => [],
    places: async () => [],
    lastAlive: () => undefined,
    form: async () => undefined,
    formOpened: async () => {},
    formOpening: async () => undefined,
    sending: async () => {},
    log: (message, data) => {
      logs.push({ message, data });
    },
  };
}
function make(): ChannelAdapter {
  return createChannel(
    { id: "line", type: "line", secrets: join(dir, "line.env") },
    { botDir: dir, botName: "Pots", http, log: () => {} },
    { api: line.url, content: line.url, now: () => now },
  );
}
async function webhook(events: unknown[], valid = true): Promise<ChannelResponse> {
  const body = JSON.stringify({ destination: BOT.userId, events });
  return handler({
    method: "POST",
    body: Buffer.from(body),
    headers: { "x-line-signature": valid ? signature(body) : "invalid" },
  });
}
const posts = (path: string) => line.calls.filter((call) => call.path.endsWith(path));
beforeEach(async () => {
  dir = mkdtempSync(join(tmpdir(), "pots-line-"));
  writeFileSync(join(dir, "line.env"), `LINE_CHANNEL_SECRET=${SECRET}\nLINE_CHANNEL_ACCESS_TOKEN=${TOKEN}\n`);
  line = await fakeLine();
  now = Date.now();
  stored.length = 0;
  logs.length = 0;
  closed = false;
  channel = make();
});
afterEach(async () => {
  await channel.stop();
  await line.close();
  rmSync(dir, { recursive: true, force: true });
});

describe("LINE webhook", () => {
  it("verifies signatures over the original bytes and closes its shared HTTP route", async () => {
    await channel.start(sink());
    expect(channel.me).toEqual({
      address: `line:@${BOT.userId}`,
      name: "Pots",
      bot: true,
    });
    expect(await webhook([message()], false)).toEqual({ status: 401 });
    expect(stored).toHaveLength(0);
    expect(await webhook([message()])).toEqual({ status: 200 });
    expect(stored.map((entry) => entry.id)).toEqual(["event-1"]);
    expect(logs).toContainEqual({
      message: "LINE webhook listening",
      data: {
        path: "/channel/test/line",
        endpoint: "https://bot.example/channel/test/line",
      },
    });
    await channel.stop();
    expect(closed).toBe(true);
  });
  it("does not acknowledge until storage completes, and accepts redelivery after storage fails", async () => {
    let release!: () => void;
    let fail = true;
    await channel.start(
      sink(async (id, raw) => {
        await new Promise<void>((resolve) => {
          release = resolve;
        });
        if (fail) throw new Error("disk full");
        stored.push({ id, raw });
      }),
    );
    let answered = false;
    const first = webhook([message()]).finally(() => {
      answered = true;
    });
    await Promise.resolve();
    expect(answered).toBe(false);
    release();
    await expect(first).rejects.toThrow("disk full");
    expect(stored).toHaveLength(0);
    fail = false;
    const retry = webhook([{ ...message(), deliveryContext: { isRedelivery: true } }]);
    await Promise.resolve();
    release();
    expect(await retry).toEqual({ status: 200 });
    expect(stored.map((entry) => entry.id)).toEqual(["event-1"]);
  });
  it("rejects malformed signed payloads and unsupported HTTP methods", async () => {
    await channel.start(sink());
    expect(await webhook([{ type: "message" }])).toEqual({ status: 400 });
    const bad = "{broken";
    expect(
      await handler({
        method: "POST",
        body: Buffer.from(bad),
        headers: { "x-line-signature": signature(bad) },
      }),
    ).toEqual({ status: 400 });
    expect(await handler({ method: "GET", body: Buffer.alloc(0), headers: {} })).toEqual({ status: 405 });
    expect(stored).toHaveLength(0);
  });
  it("rejects Unicode signatures and malformed nested fields before storage", async () => {
    await channel.start(sink());
    const body = Buffer.from(JSON.stringify({ events: [] }));
    expect(await handler({ method: "POST", body, headers: { "x-line-signature": "é".repeat(44) } })).toEqual({ status: 401 });
    for (const patch of [{ mention: { mentionees: "bad" } }, { fileSize: -1 }, { contentProvider: { type: 2 } }]) {
      const event = message("bad");
      expect(await webhook([{ ...event, message: { ...event.message, ...patch } }])).toEqual({ status: 400 });
    }
    expect(stored).toHaveLength(0);
  });
  it("receives a signed delivery over an actual local HTTP socket", async () => {
    await channel.start(sink());
    const server = createServer(async (request, response) => {
      const result = await handler({
        method: request.method!,
        body: Buffer.concat(await request.toArray()),
        headers: request.headers,
      });
      response.writeHead(result.status).end();
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    try {
      const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}/channel/test/line`;
      expect((await deliver(url, [message()], false)).status).toBe(401);
      expect((await deliver(url, [message()])).status).toBe(200);
      expect(stored).toHaveLength(1);
    } finally {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });
});
describe("translation", () => {
  it("maps 1:1, group and room sources and quotes without inventing threads", async () => {
    await channel.start(sink());
    for (const [type, id] of [
      ["user", USER],
      ["group", GROUP],
      ["room", ROOM],
    ] as const) {
      const source = type === "user" ? { type, userId: id } : type === "group" ? { type, groupId: id, userId: USER } : { type, roomId: id, userId: USER };
      await webhook([
        {
          ...message(type, source, now),
          message: {
            id: type,
            type: "text",
            text: "check this",
            quotedMessageId: "earlier",
            mention: {
              mentionees: [{ type: "user", userId: BOT.userId, isSelf: true }],
            },
          },
        },
      ]);
      const event = (await channel.translate(stored.at(-1)!.raw))[0]!;
      expect(event).toMatchObject({
        kind: "message",
        place: {
          address: `line:#${type}/${id}`,
          kind: type === "user" ? "dm" : "group",
        },
        person: { address: `line:@${USER}` },
        message: `line:#${type}/${id}/${type}`,
        replyTo: `line:#${type}/${id}/earlier`,
        text: "check this",
        mentionsMe: true,
        mentions: [`line:@${BOT.userId}`],
      });
      expect(event.thread).toBeUndefined();
      expect(channel.placeOf(event.message!)).toBe(event.place!.address);
    }
    expect(channel.placeOf(`line:@${USER}`)).toBeUndefined();
    await channel.backfill(sink());
    expect(line.calls).toHaveLength(1);
  });
  it("keeps lifecycle events, postbacks and unsends", async () => {
    await channel.start(sink());
    const base = message("1", { type: "group", groupId: GROUP, userId: USER }, now);
    const inputs = [
      { ...base, type: "join" },
      { ...base, type: "leave" },
      { ...base, type: "unsend", unsend: { messageId: "12" } },
      {
        ...base,
        type: "memberJoined",
        joined: { members: [{ userId: USER }] },
      },
      { ...base, type: "postback", postback: { data: "button=go" } },
    ];
    const translated: Happening[] = [];
    for (const event of inputs) translated.push(...(await channel.translate({ event, receivedAt: now })));
    expect(translated.map((event) => event.kind)).toEqual(["join", "leave", "delete", "join", "interaction"]);
    expect(translated[2]!.message).toBe(`line:#group/${GROUP}/12`);
  });
  it("downloads images, videos, audio and files with credentials kept out of the file URL", async () => {
    await channel.start(sink());
    for (const type of ["image", "video", "audio", "file"]) {
      const event = {
        ...message(type, undefined, now),
        message: {
          id: type,
          type,
          ...(type === "file" ? { fileName: "report.txt", fileSize: 5 } : {}),
        },
      };
      const file = (await channel.translate({ event, receivedAt: now }))[0]!.files![0]!;
      expect(file.url).toBe(`line-content:${type}`);
      line.files.set(type, Buffer.from("hello"));
      const chunks: Uint8Array[] = [];
      for await (const chunk of await channel.fetchFile!(file, new AbortController().signal))
        chunks.push(typeof chunk === "number" ? Uint8Array.of(chunk) : chunk);
      expect(Buffer.concat(chunks).toString()).toBe("hello");
      expect(JSON.stringify(file)).not.toContain(TOKEN);
    }
  });
});
describe("sending", () => {
  it("uses a fresh reply token once, then push with a stable retry key, and logs its own message", async () => {
    await channel.start(sink());
    await webhook([message("1", undefined, now)]);
    const sent = await channel.send(`line:#user/${USER}/1`, "**hello**", "send-1");
    expect(posts("/reply")[0]!.body).toEqual({
      replyToken: "reply-1",
      messages: [{ type: "text", text: "hello" }],
    });
    expect((await channel.translate(sent.raw))[0]).toMatchObject({
      fromMe: true,
      text: "hello",
      sendId: "send-1",
      place: { address: `line:#user/${USER}` },
    });
    await channel.send(`line:#user/${USER}`, "later", "send-2");
    expect(posts("/push")[0]!.body).toEqual({
      to: USER,
      messages: [{ type: "text", text: "later" }],
    });
    expect(posts("/push")[0]!.retryKey).toMatch(/^[0-9a-f-]{36}$/);
  });
  it("pushes after token expiry and after LINE rejects a token", async () => {
    await channel.start(sink());
    await webhook([message("1", undefined, now)]);
    now += 60_000;
    await channel.send(`line:#user/${USER}/1`, "late", "send-1");
    expect(posts("/reply")).toHaveLength(0);
    expect(posts("/push")).toHaveLength(1);
    await webhook([message("2", undefined, now)]);
    line.script("/v2/bot/message/reply", {
      status: 400,
      body: { message: "Invalid reply token" },
    });
    await channel.send(`line:#user/${USER}/2`, "again", "send-2");
    expect(posts("/reply")).toHaveLength(1);
    expect(posts("/push")).toHaveLength(2);
  });
  it("uses the receipt time for redelivery tokens without reviving events older than 20 minutes", async () => {
    await channel.start(sink());
    await webhook([{ ...message("redelivered", undefined, now - 5 * 60_000), deliveryContext: { isRedelivery: true } }]);
    await channel.send(`line:#user/${USER}/redelivered`, "recovered", "redelivered");
    expect(posts("/reply")[0]!.body.replyToken).toBe("reply-redelivered");
    await webhook([{ ...message("too-old", undefined, now - 21 * 60_000), deliveryContext: { isRedelivery: true } }]);
    await channel.send(`line:#user/${USER}/too-old`, "too late", "too-old");
    expect(posts("/push")).toHaveLength(1);
  });
  it("recovers fresh tokens from the durable log after restart, never refreshing an old token", async () => {
    await channel.start(sink());
    await webhook([message("1", undefined, now)]);
    await channel.stop();
    channel = make();
    await channel.start(sink());
    await channel.send(`line:#user/${USER}/1`, "recovered", "send-1");
    expect(posts("/reply")).toHaveLength(1);
    await channel.stop();
    now += 60_000;
    channel = make();
    await channel.start(sink());
    await channel.send(`line:#user/${USER}/1`, "old", "send-2");
    expect(posts("/push")).toHaveLength(1);
  });
  it("does not turn arbitrary reply failures into an extra push", async () => {
    await channel.start(sink());
    await webhook([message("1", undefined, now)]);
    line.script("/v2/bot/message/reply", {
      status: 500,
      body: { message: "unavailable" },
    });
    await expect(channel.send(`line:#user/${USER}/1`, "hello", "send-1")).rejects.toThrow("unavailable");
    expect(posts("/push")).toHaveLength(0);
  });
  it("sends native mentions in groups and rooms, and preserves text in a 1:1 chat", async () => {
    await channel.start(sink());
    for (const type of ["group", "room", "user"])
      await channel.send(`line:#${type}/${type === "group" ? GROUP : type === "room" ? ROOM : USER}`, `Hello <line:@${USER}>`, `send-${type}`);
    expect(posts("/push")[0]!.body.messages).toEqual([
      {
        type: "textV2",
        text: "Hello {mention0}",
        substitution: {
          mention0: {
            type: "mention",
            mentionee: { type: "user", userId: USER },
          },
        },
      },
    ]);
    expect(posts("/push")[1]!.body.messages[0].type).toBe("textV2");
    expect(posts("/push")[2]!.body.messages[0].type).toBe("text");
  });
  it("sends native HTTPS images and generic files as links, and stores calls as its own", async () => {
    await channel.start(sink());
    await channel.call("pushMessage", {
      to: USER,
      messages: [
        {
          type: "image",
          originalContentUrl: "https://example.test/image.jpg",
          previewImageUrl: "https://example.test/preview.jpg",
        },
      ],
    });
    await channel.send(`line:@${USER}`, "[report.txt](https://example.test/report.txt)", "file-1");
    expect(posts("/push")[0]!.body.messages[0]).toEqual({
      type: "image",
      originalContentUrl: "https://example.test/image.jpg",
      previewImageUrl: "https://example.test/preview.jpg",
    });
    expect(posts("/push")[1]!.body.messages[0].text).toContain("https://example.test/report.txt");
    expect((await channel.translate(stored[0]!.raw))[0]!.fromMe).toBe(true);
    expect(channel.checkText!(`line:@${USER}`, "x".repeat(5001))).toContain("5000");
    await expect(channel.send(`line:@${USER}`, "x".repeat(5001), "too-long")).rejects.toThrow("5000");
  });
  it("keeps a successful API call successful when recording its own message fails", async () => {
    await channel.start(
      sink(async () => {
        throw new Error("disk full");
      }),
    );
    const result = await channel.call("POST /v2/bot/message/push", { to: USER, messages: [{ type: "text", text: "hello" }] });
    expect(result).toEqual({ sentMessages: [{ id: "500" }] });
    expect(posts("/push")).toHaveLength(1);
    expect(logs).toContainEqual({ message: "sent message not stored", data: { method: "POST /v2/bot/message/push", error: "Error: disk full" } });
  });
  it("passes query parameters to raw GET calls", async () => {
    await channel.start(sink());
    await channel.call(`GET /v2/bot/group/${GROUP}/members/ids`, { start: "next-page", limit: 100 });
    expect(line.calls.at(-1)!.query).toEqual({ start: "next-page", limit: "100" });
    expect(line.calls.at(-1)!.body).toEqual({});
  });
  it("shows loading only in 1:1 chats", async () => {
    await channel.start(sink());
    for (const at of [`line:#user/${USER}/1`, `line:#group/${GROUP}/1`, `line:#room/${ROOM}`]) await channel.working!.show(at);
    expect(posts("/start").map((call) => call.body)).toEqual([{ chatId: USER, loadingSeconds: 20 }]);
    const stopped = new AbortController();
    stopped.abort();
    await channel.working!.show(`line:@${USER}`, stopped.signal);
    expect(posts("/start")).toHaveLength(1);
  });
});
