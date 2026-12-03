import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import { Readable } from "node:stream";
import type { ReadableStream as WebReadableStream } from "node:stream/web";
import { LineFormatConverter, buildTextMessage, type LineMentionSegment } from "chat-adapter-line";
import type {
  Address,
  ChannelAdapter,
  ChannelConfig,
  ChannelEnv,
  ChannelRequest,
  ChannelResponse,
  ChannelSink,
  FileInfo,
  Happening,
  PersonInfo,
  PlaceInfo,
  SentMessage,
  WorkingSign,
} from "../../core/channel.ts";
import { expandHome, readSecrets } from "../../core/env-file.ts";

type Source = { type: "user"; userId: string } | { type: "group"; groupId: string; userId?: string } | { type: "room"; roomId: string; userId?: string };
interface Event {
  type: string;
  webhookEventId: string;
  timestamp: number;
  source: Source;
  replyToken?: string;
  mode?: string;
  deliveryContext?: { isRedelivery: boolean };
  message?: {
    id: string;
    type: string;
    text?: string;
    quotedMessageId?: string;
    fileName?: string;
    fileSize?: number;
    contentProvider?: { type: string; originalContentUrl?: string };
    mention?: {
      mentionees: { type: string; userId?: string; isSelf?: boolean }[];
    };
  };
  unsend?: { messageId: string };
  postback?: { data: string; params?: unknown };
  joined?: { members: { userId: string }[] };
  left?: { members: { userId: string }[] };
}
type Raw =
  | { event: Event; receivedAt: number }
  | {
      sent: {
        id: string;
        source: Source;
        text?: string;
        messages?: unknown[];
        at: number;
      };
      sendId?: string;
    };
interface Reply {
  token: string;
  expires: number;
}
interface Endpoints {
  api?: string;
  content?: string;
  now?: () => number;
}
const API = "https://api.line.me";
const CONTENT = "https://api-data.line.me";
const converter = new LineFormatConverter();
const MEDIA: Record<string, { name: string; type: string }> = {
  image: { name: "image.jpg", type: "image/jpeg" },
  video: { name: "video.mp4", type: "video/mp4" },
  audio: { name: "audio.m4a", type: "audio/mp4" },
  file: { name: "file", type: "application/octet-stream" },
};

/** The optional endpoints are used only by local fake LINE tests. */
export function createChannel(config: ChannelConfig, env: ChannelEnv, endpoints: Endpoints = {}): ChannelAdapter {
  if (typeof config.secrets !== "string")
    throw new Error(`channel ${config.id}: "secrets" must name the env file with LINE_CHANNEL_SECRET and LINE_CHANNEL_ACCESS_TOKEN`);
  if (!env.http) throw new Error(`channel ${config.id}: LINE needs Pots' page server`);
  return new LineChannel(config.id, expandHome(config.secrets), env, endpoints);
}

class LineChannel implements ChannelAdapter {
  readonly id: string;
  readonly #secrets: string;
  readonly #env: ChannelEnv;
  readonly #endpoints: Endpoints;
  #token?: string;
  #secret?: string;
  #me?: PersonInfo;
  #sink?: ChannelSink;
  #route?: { close(): void };
  readonly #replies = new Map<string, Reply>();
  readonly #used = new Map<string, number>();

  constructor(id: string, secrets: string, env: ChannelEnv, endpoints: Endpoints) {
    this.id = id;
    this.#secrets = secrets;
    this.#env = env;
    this.#endpoints = endpoints;
  }
  get me(): PersonInfo | undefined {
    return this.#me;
  }
  #now(): number {
    return this.#endpoints.now?.() ?? Date.now();
  }
  async start(sink: ChannelSink): Promise<void> {
    const secrets = readSecrets(this.#secrets, ["LINE_CHANNEL_SECRET", "LINE_CHANNEL_ACCESS_TOKEN"]);
    this.#secret = secrets.LINE_CHANNEL_SECRET!;
    this.#token = secrets.LINE_CHANNEL_ACCESS_TOKEN!;
    const bot = await this.#api<{ userId: string; displayName: string }>("GET", "/v2/bot/info");
    this.#me = {
      address: `${this.id}:@${bot.userId}`,
      name: bot.displayName,
      bot: true,
    };
    this.#sink = sink;
    const route = this.#env.http!.serve((request) => this.#request(request));
    this.#route = route;
    const base = this.#env.http!.publicUrl();
    sink.log("LINE webhook listening", {
      path: route.path,
      ...(base
        ? { endpoint: `${base.replace(/\/+$/, "")}${route.path}` }
        : {
            problem: "settings.json has no publicUrl, so LINE cannot reach this computer",
          }),
    });
  }
  async stop(): Promise<void> {
    this.#route?.close();
    this.#route = undefined;
  }
  /** LINE cannot read history. Only webhook redeliveries can recover messages missed during downtime. */
  async backfill(): Promise<void> {}
  owns(address: Address): boolean {
    return address.startsWith(`${this.id}:`);
  }
  #place(source: Source): string {
    return `${this.id}:#${source.type}/${sourceId(source)}`;
  }
  #parse(address: Address): { source: Source; message?: string } | { user: string } {
    if (!this.owns(address)) throw new Error(`not a ${this.id} address: ${address}`);
    const rest = address.slice(this.id.length + 1);
    const user = /^@([^/]+)$/.exec(rest);
    if (user) return { user: user[1]! };
    const place = /^#(user|group|room)\/([^/]+)(?:\/([^/]+))?$/.exec(rest);
    if (!place) throw new Error(`bad ${this.id} address: ${address}`);
    return {
      source: makeSource(place[1] as Source["type"], place[2]!),
      ...(place[3] ? { message: place[3] } : {}),
    };
  }
  placeOf(address: Address): Address | undefined {
    const parsed = this.#parse(address);
    return "source" in parsed ? this.#place(parsed.source) : undefined;
  }
  #info(source: Source): PlaceInfo {
    return {
      address: this.#place(source),
      kind: source.type === "user" ? "dm" : "group",
    };
  }
  #remember(event: Event, receivedAt: number): void {
    for (const [token, expires] of this.#used) if (expires <= this.#now()) this.#used.delete(token);
    if (!event.replyToken || event.mode === "standby" || /^0+$/.test(event.replyToken) || this.#used.has(event.replyToken)) return;
    const place = this.#place(event.source);
    const expires = receivedAt + 55_000;
    if (event.timestamp < this.#now() - 20 * 60_000) return;
    if (expires <= this.#now()) return;
    this.#replies.set(place, { token: event.replyToken, expires });
    if (this.#replies.size > 10_000) this.#replies.delete(this.#replies.keys().next().value!);
  }
  async #request(request: ChannelRequest): Promise<ChannelResponse> {
    if (request.method !== "POST") return { status: 405 };
    const signature = request.headers["x-line-signature"];
    const expected = createHmac("sha256", this.#secret!).update(request.body).digest("base64");
    if (
      typeof signature !== "string" ||
      Buffer.byteLength(signature) !== Buffer.byteLength(expected) ||
      !timingSafeEqual(Buffer.from(signature), Buffer.from(expected))
    )
      return { status: 401 };
    let payload: { events: Event[] };
    try {
      payload = JSON.parse(request.body.toString("utf8"));
      if (!Array.isArray(payload.events) || !payload.events.every(validEvent)) return { status: 400 };
    } catch {
      return { status: 400 };
    }
    for (const event of payload.events) {
      const receivedAt = this.#now();
      await this.#sink!.receive(event.webhookEventId, {
        event,
        receivedAt,
      } satisfies Raw);
      this.#remember(event, receivedAt);
    }
    return { status: 200 };
  }
  async translate(value: unknown): Promise<Happening[]> {
    const raw = value as Raw;
    if ("sent" in raw) {
      const sent = raw.sent;
      return [
        {
          kind: "message",
          at: sent.at,
          place: this.#info(sent.source),
          message: `${this.#place(sent.source)}/${sent.id}`,
          person: this.me!,
          fromMe: true,
          ...(sent.text !== undefined ? { text: sent.text } : {}),
          ...(raw.sendId ? { sendId: raw.sendId } : {}),
          ...(sent.messages
            ? {
                files: sent.messages.flatMap((value): FileInfo[] => {
                  const m = value as { type?: string; originalContentUrl?: string };
                  const media = m.type ? MEDIA[m.type] : undefined;
                  return media && m.originalContentUrl ? [{ name: media.name, type: media.type, url: m.originalContentUrl }] : [];
                }),
              }
            : {}),
          raw,
        },
      ];
    }
    const { event, receivedAt } = raw;
    this.#remember(event, receivedAt);
    const place = this.#info(event.source);
    const person = event.source.userId ? { address: `${this.id}:@${event.source.userId}` } : undefined;
    const base = {
      at: event.timestamp,
      place,
      ...(person ? { person } : {}),
      fromMe: false,
      raw,
    };
    if (event.type === "message" && event.message) {
      const m = event.message;
      const media = MEDIA[m.type];
      const mentions =
        m.mention?.mentionees.flatMap((who) => (who.userId ? [`${this.id}:@${who.userId}`] : who.isSelf && this.me ? [this.me.address] : [])) ?? [];
      return [
        {
          ...base,
          kind: "message",
          message: `${place.address}/${m.id}`,
          ...(m.text !== undefined ? { text: m.text } : {}),
          ...(m.quotedMessageId ? { replyTo: `${place.address}/${m.quotedMessageId}` } : {}),
          mentionsMe: m.mention?.mentionees.some((who) => who.isSelf || `${this.id}:@${who.userId}` === this.me?.address) ?? false,
          ...(mentions.length ? { mentions } : {}),
          ...(media
            ? {
                files: [
                  {
                    name: m.fileName ?? media.name,
                    type: media.type,
                    ...(m.fileSize !== undefined ? { size: m.fileSize } : {}),
                    url: m.contentProvider?.type === "external" ? m.contentProvider.originalContentUrl : `line-content:${m.id}`,
                  },
                ],
              }
            : {}),
        },
      ];
    }
    if (event.type === "unsend" && event.unsend)
      return [
        {
          ...base,
          kind: "delete",
          message: `${place.address}/${event.unsend.messageId}`,
        },
      ];
    if (event.type === "postback") return [{ ...base, kind: "interaction", text: JSON.stringify(event.postback) }];
    if (["memberJoined", "memberLeft"].includes(event.type))
      return (event.joined?.members ?? event.left?.members ?? []).map((member) => ({
        ...base,
        kind: event.type === "memberJoined" ? "join" : "leave",
        person: { address: `${this.id}:@${member.userId}` },
      }));
    return [
      {
        ...base,
        kind: ["follow", "join"].includes(event.type) ? "join" : ["unfollow", "leave"].includes(event.type) ? "leave" : "system",
        text: event.type,
      },
    ];
  }
  checkText(_to: Address, text: string): string | undefined {
    return converter.fromMarkdown(text).length > 5000 ? "LINE allows at most 5000 characters per text message. Send it in parts." : undefined;
  }
  async send(to: Address, text: string, sendId: string): Promise<SentMessage> {
    const parsed = this.#parse(to);
    const source = "user" in parsed ? makeSource("user", parsed.user) : parsed.source;
    const place = this.#place(source);
    const invalid = this.checkText(to, text);
    if (invalid) throw new Error(invalid);
    // After restart, the logged webhook carries the token and when it arrived; it is never made fresh by replay.
    if (!this.#replies.has(place) && "message" in parsed && parsed.message) {
      for (const value of await this.#sink!.logged(to)) {
        const stored = value as Partial<Raw>;
        if ("event" in stored && stored.event && "receivedAt" in stored && typeof stored.receivedAt === "number")
          this.#remember(stored.event, stored.receivedAt);
      }
    }
    const mentioned = new Set<string>();
    const normalized = text.replace(new RegExp(`<${this.id}:@([^>]+)>`, "g"), (_all, userId: string) => {
      mentioned.add(userId);
      return `@${userId}`;
    });
    const plain = converter.fromMarkdown(normalized);
    const mentions: LineMentionSegment[] = [];
    for (const match of plain.matchAll(/@(U[0-9a-f]{32})/g)) {
      if (source.type !== "user" && mentioned.has(match[1]!))
        mentions.push({
          index: match.index,
          length: match[0].length,
          userId: match[1]!,
        });
    }
    const messages = [buildTextMessage(plain, mentions.length ? { mentions } : {})];
    await this.#sink!.sending(place);
    const reply = this.#replies.get(place);
    this.#replies.delete(place);
    let result: { sentMessages: { id: string }[] };
    if (reply && reply.expires > this.#now() && !this.#used.has(reply.token)) {
      this.#used.set(reply.token, reply.expires);
      try {
        result = await this.#api("POST", "/v2/bot/message/reply", {
          replyToken: reply.token,
          messages,
        });
      } catch (error) {
        if (!(error instanceof LineError) || error.status !== 400 || !/invalid reply token/i.test(error.message)) throw error;
        result = await this.#push(source, messages, sendId);
      }
    } else result = await this.#push(source, messages, sendId);
    const id = result.sentMessages?.[0]?.id;
    if (!id) throw new Error("LINE returned no sent message ID");
    return {
      message: `${place}/${id}`,
      place,
      raw: {
        sent: { id, source, text: plain, at: this.#now() },
        sendId,
      } satisfies Raw,
    };
  }
  #push(source: Source, messages: unknown[], sendId: string): Promise<{ sentMessages: { id: string }[] }> {
    const hex = createHash("sha256").update(`${this.id}:${sendId}`).digest("hex");
    const retryKey = `${hex.slice(0, 8)}-${hex.slice(8, 12)}-4${hex.slice(13, 16)}-a${hex.slice(17, 20)}-${hex.slice(20, 32)}`;
    return this.#api("POST", "/v2/bot/message/push", { to: sourceId(source), messages }, undefined, { "X-Line-Retry-Key": retryKey });
  }
  /** LINE has no history lookup. Push retry keys deduplicate transport retries; reply tokens are one-shot. */
  async findSent(): Promise<SentMessage | undefined> {
    return undefined;
  }
  async react(): Promise<void> {
    throw new Error("LINE Messaging API does not support reactions");
  }
  async call(method: string, params: Record<string, unknown>): Promise<unknown> {
    const routes: Record<string, [string, string]> = {
      pushMessage: ["POST", "/v2/bot/message/push"],
      replyMessage: ["POST", "/v2/bot/message/reply"],
      getBotInfo: ["GET", "/v2/bot/info"],
      showLoadingAnimation: ["POST", "/v2/bot/chat/loading/start"],
    };
    const direct = /^(GET|POST|PUT|DELETE) (\/v2\/bot\/[^\s?#]+)$/.exec(method);
    const route = routes[method] ?? (direct && !direct[2]!.includes("..") ? [direct[1]!, direct[2]!] : undefined);
    if (!route) throw new Error(`unsupported LINE method ${method}; use a Messaging API path such as POST /v2/bot/message/push`);
    const messages = params.messages;
    if (["/v2/bot/message/push", "/v2/bot/message/reply"].includes(route[1]!) && Array.isArray(messages)) {
      let source: Source | undefined;
      if (typeof params.to === "string") source = makeSource(params.to.startsWith("U") ? "user" : params.to.startsWith("C") ? "group" : "room", params.to);
      else if (typeof params.replyToken === "string") {
        const known = [...this.#replies.entries()].find(([, reply]) => reply.token === params.replyToken);
        if (known) {
          const parsed = this.#parse(known[0]);
          if ("source" in parsed) source = parsed.source;
          this.#used.set(known[1].token, known[1].expires);
          this.#replies.delete(known[0]);
        }
      }
      if (source) await this.#sink!.sending(this.#place(source));
      const result = await this.#api<{ sentMessages?: { id: string }[] }>(route[0]!, route[1]!, params);
      if (source) {
        for (const [i, sent] of (result.sentMessages ?? []).entries()) {
          const message = messages[i] as { text?: string } | undefined;
          await this.#sink!.receive(`call:${sent.id}`, {
            sent: {
              id: sent.id,
              source,
              text: message?.text,
              messages: [messages[i]],
              at: this.#now(),
            },
          } satisfies Raw).catch((error: unknown) => this.#sink!.log("sent message not stored", { method, error: String(error) }));
        }
      }
      return result;
    }
    return this.#api(route[0], route[1], params);
  }
  async fetchFile(file: FileInfo, signal: AbortSignal): Promise<AsyncIterable<Uint8Array>> {
    const id = /^line-content:([^/]+)$/.exec(file.url ?? "")?.[1];
    const external = !id && file.url ? new URL(file.url) : undefined;
    if (!id && external?.protocol !== "https:") throw new Error("not a LINE content URL or external HTTPS content URL");
    const url = id ? `${this.#endpoints.content ?? CONTENT}/v2/bot/message/${encodeURIComponent(id)}/content` : external!.href;
    const response = await fetch(url, {
      ...(id ? { headers: { Authorization: `Bearer ${this.#token}` } } : {}),
      signal,
    });
    if (response.status === 202) throw new Error("LINE is still preparing this message's content");
    if (!response.ok || !response.body) throw new Error(`LINE content answered ${response.status}`);
    return Readable.fromWeb(response.body as WebReadableStream<Uint8Array>);
  }
  readonly working: WorkingSign = {
    every: 15_000,
    show: async (at, signal) => {
      const parsed = this.#parse(at);
      const source = "user" in parsed ? makeSource("user", parsed.user) : parsed.source;
      if (source.type !== "user" || signal?.aborted) return;
      await this.#api("POST", "/v2/bot/chat/loading/start", { chatId: source.userId, loadingSeconds: 20 }, signal);
    },
  };
  async #api<T>(method: string, path: string, body?: unknown, signal?: AbortSignal, extraHeaders: Record<string, string> = {}): Promise<T> {
    const url = new URL(path, this.#endpoints.api ?? API);
    const query = method === "GET" || method === "DELETE";
    if (query && body && typeof body === "object")
      for (const [key, value] of Object.entries(body)) {
        if (value !== undefined) url.searchParams.set(key, typeof value === "string" ? value : JSON.stringify(value));
      }
    const response = await fetch(url, {
      method,
      headers: {
        Authorization: `Bearer ${this.#token}`,
        "content-type": "application/json",
        ...extraHeaders,
      },
      ...(!query ? { body: JSON.stringify(body) } : {}),
      signal: signal ?? AbortSignal.timeout(30_000),
    });
    const data = (await response.json().catch(() => ({}))) as T & {
      message?: string;
    };
    if (!response.ok) throw new LineError(response.status, data.message ?? `HTTP ${response.status}`);
    return data;
  }
}
class LineError extends Error {
  readonly status: number;
  constructor(status: number, message: string) {
    super(`LINE: ${message}`);
    this.status = status;
  }
}
function sourceId(source: Source): string {
  return source.type === "user" ? source.userId : source.type === "group" ? source.groupId : source.roomId;
}
function makeSource(type: Source["type"], id: string): Source {
  return type === "user" ? { type, userId: id } : type === "group" ? { type, groupId: id } : { type, roomId: id };
}
function validEvent(value: unknown): value is Event {
  if (
    !isRecord(value) ||
    typeof value.webhookEventId !== "string" ||
    !value.webhookEventId ||
    typeof value.type !== "string" ||
    typeof value.timestamp !== "number" ||
    !Number.isFinite(value.timestamp) ||
    value.timestamp < 0
  )
    return false;
  const source = value.source;
  if (!isRecord(source) || !["user", "group", "room"].includes(String(source.type))) return false;
  const id = source.type === "user" ? source.userId : source.type === "group" ? source.groupId : source.roomId;
  if (typeof id !== "string" || !/^[A-Za-z0-9_-]+$/.test(id) || (source.userId !== undefined && typeof source.userId !== "string")) return false;
  if (value.replyToken !== undefined && typeof value.replyToken !== "string") return false;
  if (value.mode !== undefined && typeof value.mode !== "string") return false;
  if (value.type === "message") {
    const m = value.message;
    if (!isRecord(m) || typeof m.id !== "string" || !/^[A-Za-z0-9_-]+$/.test(m.id) || typeof m.type !== "string") return false;
    for (const field of ["text", "quotedMessageId", "fileName"]) if (m[field] !== undefined && typeof m[field] !== "string") return false;
    if (m.fileSize !== undefined && (typeof m.fileSize !== "number" || !Number.isFinite(m.fileSize) || m.fileSize < 0)) return false;
    if (m.mention !== undefined) {
      if (
        !isRecord(m.mention) ||
        !Array.isArray(m.mention.mentionees) ||
        !m.mention.mentionees.every(
          (who) =>
            isRecord(who) &&
            typeof who.type === "string" &&
            (who.userId === undefined || typeof who.userId === "string") &&
            (who.isSelf === undefined || typeof who.isSelf === "boolean"),
        )
      )
        return false;
    }
    if (
      m.contentProvider !== undefined &&
      (!isRecord(m.contentProvider) ||
        typeof m.contentProvider.type !== "string" ||
        (m.contentProvider.originalContentUrl !== undefined && typeof m.contentProvider.originalContentUrl !== "string"))
    )
      return false;
  }
  if (value.type === "unsend" && (!isRecord(value.unsend) || typeof value.unsend.messageId !== "string")) return false;
  for (const field of ["joined", "left"])
    if (value[field] !== undefined) {
      const members = value[field];
      if (!isRecord(members) || !Array.isArray(members.members) || !members.members.every((member) => isRecord(member) && typeof member.userId === "string"))
        return false;
    }
  return true;
}
function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
