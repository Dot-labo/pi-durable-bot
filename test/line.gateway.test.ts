import { mkdirSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { type FakeModel, startFakeModel, wakes } from "./support/fake-model.ts";
import { BOT as BOT_ID, TestGateway, waitFor } from "./support/gateway.ts";
import { deliver, fakeLine, message, SECRET, TOKEN, USER } from "./support/line.ts";

let line: Awaited<ReturnType<typeof fakeLine>>;
let model: FakeModel;
let gateway: TestGateway;
let endpoint: string;
let clockFile: string;

beforeAll(async () => {
  line = await fakeLine();
  model = await startFakeModel((request) => {
    const last = request.messages.at(-1);
    if (last?.role !== "user" || !last.content.includes("line:#user/")) return { text: "done" };
    if (last.content.includes("expire before sending")) writeFileSync(clockFile, "advance");
    return { call: { name: "send", arguments: { to: `line:#user/${USER}`, text: "LINE received" } } };
  });
  const env: Record<string, string> = {};
  gateway = new TestGateway({ model, env });
  clockFile = join(gateway.home, "advance-clock");
  const bootstrap = join(gateway.home, "fake-line.mjs");
  writeFileSync(bootstrap, `
import { existsSync } from "node:fs";
const realNow = Date.now;
Date.now = () => realNow() + (existsSync(${JSON.stringify(clockFile)}) ? 65_000 : 0);
const { usePiNetwork } = await import(${JSON.stringify(new URL("../src/agent/models.ts", import.meta.url).href)});
await usePiNetwork();
const realFetch = globalThis.fetch;
globalThis.fetch = (input, init) => {
  const url = new URL(input instanceof Request ? input.url : String(input));
  if (url.hostname === 'api.line.me' || url.hostname === 'api-data.line.me') {
    const target = new URL(url.pathname + url.search, ${JSON.stringify(line.url)});
    return realFetch(input instanceof Request ? new Request(target, input) : target, init);
  }
  if (!['127.0.0.1', 'localhost', '[::1]'].includes(url.hostname)) throw new Error('nonlocal test request refused: ' + url.hostname);
  return realFetch(input, init);
};
`);
  env.NODE_OPTIONS = `--import=${pathToFileURL(bootstrap).href}`;
  mkdirSync(join(gateway.home, "secrets"), { recursive: true });
  const secrets = join(gateway.home, "secrets", "line.env");
  writeFileSync(secrets, `LINE_CHANNEL_SECRET=${SECRET}\nLINE_CHANNEL_ACCESS_TOKEN=${TOKEN}\n`);
  const definitionFile = join(gateway.botDir, "bot.json");
  const definition = JSON.parse(readFileSync(definitionFile, "utf8"));
  definition.channels = [{ id: "line", type: "line", secrets }];
  writeFileSync(definitionFile, JSON.stringify(definition));
  writeFileSync(join(gateway.home, "settings.json"), JSON.stringify({ publicUrl: "https://line.example.test" }));
  await gateway.start();
  await waitFor(() => {
    const failed = gateway.output.find((item) => item.message === "channel connect failed");
    if (failed) throw new Error(JSON.stringify(failed));
    return gateway.output.some((item) => item.message === "line: LINE webhook listening");
  }, { what: "LINE webhook route" }).catch((error) => { throw new Error(`${error}\n${JSON.stringify(gateway.output)}\n${JSON.stringify(line.calls)}`); });
  const settings = JSON.parse(readFileSync(join(gateway.home, "settings.json"), "utf8"));
  endpoint = `http://127.0.0.1:${settings.pagePort}/channel/${BOT_ID}/line`;
}, 60_000);

afterAll(async () => {
  await gateway?.dispose();
  await model?.close();
  await line?.close();
});

const sends = () => line.calls.filter((call) => /\/message\/(reply|push)$/.test(call.path));

async function waitForReply(id: string): Promise<void> {
  await waitFor(() => gateway.query<{ message: string }>("SELECT address FROM gw_messages WHERE address = ?", `line:#user/${USER}/${id}`).length === 1, { what: "stored LINE message" });
  await waitFor(() => sends().some((call) => call.body.replyToken === `reply-${id}`), { what: "LINE reply" });
}

describe("LINE through the gateway", { timeout: 60_000 }, () => {
  it("rejects invalid signatures, stores a valid message, wakes the bot and replies through LINE", async () => {
    expect((await deliver(endpoint, [message("invalid")], false)).status).toBe(401);
    expect(gateway.query("SELECT address FROM gw_messages WHERE channel = 'line'")).toEqual([]);
    expect((await deliver(endpoint, [message("fresh")])).status).toBe(200);
    await waitForReply("fresh");
    expect(sends()[0]).toMatchObject({ path: "/v2/bot/message/reply", body: { replyToken: "reply-fresh", messages: [{ type: "text", text: "LINE received" }] } });
    expect(wakes(model).some((wake) => wake.includes(`line:#user/${USER}`) && wake.includes("hello"))).toBe(true);
    expect((await deliver(endpoint, [message("fresh")])).status).toBe(200);
    expect(gateway.query("SELECT address FROM gw_messages WHERE address = ?", `line:#user/${USER}/fresh`)).toHaveLength(1);
  });

  it("downloads LINE content to files/tmp and removes a download that exceeds 10 MB without a declared size", async () => {
    line.files.set("small-file", Buffer.from("local LINE attachment"));
    const small = { ...message("small-file"), message: { id: "small-file", type: "file", fileName: "sample.txt", fileSize: 21 } };
    expect((await deliver(endpoint, [small])).status).toBe(200);
    await waitForReply("small-file");
    const root = join(gateway.botDir, "files", "tmp");
    const saved = readdirSync(root, { recursive: true }).map(String).filter((file) => file.endsWith("sample.txt"));
    expect(saved).toHaveLength(1);
    expect(readFileSync(join(root, saved[0]!), "utf8")).toBe("local LINE attachment");
    line.files.set("large-file", new Uint8Array(10 * 1024 * 1024 + 1));
    const large = { ...message("large-file"), message: { id: "large-file", type: "file", fileName: "large.bin" } };
    expect((await deliver(endpoint, [large])).status).toBe(200);
    await waitForReply("large-file");
    expect(readdirSync(root, { recursive: true }).map(String).some((file) => file.endsWith("large.bin"))).toBe(false);
    expect(wakes(model).some((wake) => wake.includes("large.bin") && wake.includes("10 MB"))).toBe(true);
  });
  it("pushes the bot's answer when the received message's reply token has expired", async () => {
    const before = sends().length;
    const event = message("expired");
    event.message.text = "expire before sending";
    expect((await deliver(endpoint, [event])).status).toBe(200);
    await waitFor(() => sends().length > before, { what: "LINE push after token expiry" });
    expect(sends().at(-1)).toMatchObject({ path: "/v2/bot/message/push", body: { to: USER, messages: [{ type: "text", text: "LINE received" }] } });
    expect(sends().some((call) => call.body.replyToken === "reply-expired")).toBe(false);
    expect(sends().at(-1)?.retryKey).toMatch(/^[0-9a-f-]{36}$/);
  });


});
