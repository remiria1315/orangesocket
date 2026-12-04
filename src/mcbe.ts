import { DurableObject } from "cloudflare:workers";

export type Listener<T = any> = (data: T, serverId: string) => void;

export type PlayerMessage = {
  message: string;
  sender: string;
  receiver?: string;
  type: "chat" | "me" | "say" | "tell";
  serverId: string;
};

export type Player = {
  activeSessionId: string;
  clientId: string;
  color: string;
  deviceSessionId: string;
  id: number;
  name: string;
  randomId: number;
  uuid: string;
};

type ListDResult = {
  command: "listd";
  result: Player[];
};

export type BedrockMessage = {
  header?: {
    messagePurpose?: string;
    eventName?: string;
    requestId?: string;
    version?: number;
  };
  body?: Record<string, any>;
};

export type PollResult = {
  serverId: string;
  players: Player[];
  join: Player[];
  leave: Player[];
  currentCount: number;
  maxCount: number;
};

export type MCBEStartOptions = {
  attachListeners?: boolean;
  subscribe?: boolean;
  previousPlayers?: Player[];
  externalPolling?: boolean;
  onPollingChange?: (intervalMs: number | undefined) => void;
};

type PlayerJoinEvent = Player & { serverId: string };
type PlayerLeaveEvent = Player & { serverId: string };

type Events = {
  chat: PlayerMessage;
  me: PlayerMessage;
  say: PlayerMessage;
  tell: PlayerMessage;
  tellraw: PlayerMessage;
  join: PlayerJoinEvent;
  leave: PlayerLeaveEvent;
  playerList: Player[];
  poll: PollResult;
  raw: BedrockMessage;
  error: Error;
};

type EventName = keyof Events;

/**
 * 最小限のイベントエミッタ。
 * リスナー内の例外は "error" イベントへ変換して伝搬し、"error" 自体の例外は握りつぶす
 * (無限ループを避けるため)。
 */
class EventEmitter {
  private listeners = new Map<EventName, Set<Listener>>();

  on<K extends EventName>(event: K, listener: Listener<Events[K]>): this {
    let set = this.listeners.get(event);
    if (!set) {
      set = new Set();
      this.listeners.set(event, set);
    }
    set.add(listener as Listener);
    return this;
  }

  once<K extends EventName>(event: K, listener: Listener<Events[K]>): this {
    const wrapper: Listener<Events[K]> = (data, serverId) => {
      this.off(event, wrapper);
      listener(data, serverId);
    };
    return this.on(event, wrapper);
  }

  off<K extends EventName>(event: K, listener: Listener<Events[K]>): this {
    this.listeners.get(event)?.delete(listener as Listener);
    return this;
  }

  emit<K extends EventName>(event: K, data: Events[K], serverId = ""): boolean {
    const set = this.listeners.get(event);
    if (!set?.size) return false;

    for (const listener of [...set]) {
      try {
        listener(data, serverId);
      } catch (error) {
        if (event === "error") continue;
        this.emit(
          "error",
          error instanceof Error ? error : new Error(String(error)),
          serverId,
        );
      }
    }
    return true;
  }

  removeAllListeners(event?: EventName): this {
    if (event) this.listeners.delete(event);
    else this.listeners.clear();
    return this;
  }

  listenerCount(event: EventName): number {
    return this.listeners.get(event)?.size ?? 0;
  }
}

function createHeader(purpose: string) {
  return {
    version: 1,
    requestId: crypto.randomUUID(),
    messageType: "commandRequest",
    messagePurpose: purpose,
  };
}

function toText(raw: unknown): string {
  if (typeof raw === "string") return raw;
  if (raw instanceof ArrayBuffer) return new TextDecoder().decode(raw);
  if (ArrayBuffer.isView(raw)) return new TextDecoder().decode(raw as ArrayBufferView);
  return String(raw);
}

function isRawText(message: string): boolean {
  try {
    const parsed = JSON.parse(message);
    return typeof parsed === "object" && parsed !== null && "rawtext" in parsed;
  } catch {
    return false;
  }
}

const LISTD_RESULT_RE = /###\*\s*(\{.*?\})\s*\*###/s;

export class MCBEWebSocket extends EventEmitter {
  private socket: WebSocket;
  public readonly serverId: string;

  private started = false;
  private polling?: ReturnType<typeof setInterval>;
  private externalPolling = false;
  private defaultAttachListeners = true;
  private defaultSubscribe = true;
  private pollingIntervalMs?: number;
  private onPollingChange?: (intervalMs: number | undefined) => void;

  private pending = new Map<string, (body: Record<string, any>) => void>();
  private previousPlayers: Player[] = [];

  public playerList: Player[] = [];
  public currentCount = 0;
  public maxCount = 0;

  constructor(socket: WebSocket, serverId = "default") {
    super();
    this.socket = socket;
    this.serverId = serverId;
  }

  // すべての emit に自分の serverId を乗せる
  emit<K extends EventName>(event: K, data: Events[K]): boolean {
    return super.emit(event, data, this.serverId);
  }

  configure(options: MCBEStartOptions): this {
    if (options.attachListeners !== undefined) {
      this.defaultAttachListeners = options.attachListeners;
    }
    if (options.subscribe !== undefined) {
      this.defaultSubscribe = options.subscribe;
    }
    if (options.externalPolling !== undefined) {
      this.externalPolling = options.externalPolling;
    }
    if (options.onPollingChange !== undefined) {
      this.onPollingChange = options.onPollingChange;
    }
    if (options.previousPlayers) {
      this.restorePlayers(options.previousPlayers);
    }
    return this;
  }

  start(options: MCBEStartOptions = {}): this {
    if (this.started) return this;

    this.configure(options);

    const attachListeners = options.attachListeners ?? this.defaultAttachListeners;
    const subscribe = options.subscribe ?? this.defaultSubscribe;

    this.started = true;

    if (attachListeners) {
      this.socket.addEventListener("message", (event) => this.handleMessage(event.data));
      this.socket.addEventListener("close", () => this.handleClose());
      this.socket.addEventListener("error", () => this.handleError(new Error("WebSocket error")));
    }

    if (subscribe) {
      this.send({
        header: createHeader("subscribe"),
        body: { eventName: "PlayerMessage" },
      });
    }

    return this;
  }

  restorePlayers(players: Player[]): this {
    this.previousPlayers = players;
    this.playerList = players;
    return this;
  }

  handleClose(): void {
    this.stop();
  }

  handleError(error: unknown = new Error("WebSocket error")): void {
    this.emit("error", error instanceof Error ? error : new Error(String(error)));
  }

  handleMessage(raw: unknown): void {
    let msg: BedrockMessage;
    try {
      msg = JSON.parse(toText(raw));
    } catch (error) {
      this.emit("error", error instanceof Error ? error : new Error(String(error)));
      return;
    }

    this.emit("raw", msg);

    const { header, body } = msg;
    if (!header || !body) return;

    if (header.messagePurpose === "commandResponse") {
      this.resolvePending(header.requestId, body);
      return;
    }

    if (header.messagePurpose !== "event") return;

    switch (header.eventName) {
      case "PlayerMessage":
        this.handlePlayerMessage(body as unknown as Omit<PlayerMessage, "serverId">);
        break;
      case "PlayerJoin":
        this.emit("join", { ...(body as Player), serverId: this.serverId });
        break;
      case "PlayerLeave":
        this.emit("leave", { ...(body as Player), serverId: this.serverId });
        break;
    }
  }

  private resolvePending(requestId: string | undefined, body: Record<string, any>): void {
    if (!requestId) return;
    const callback = this.pending.get(requestId);
    if (!callback) return;
    this.pending.delete(requestId);
    callback(body);
  }

  private handlePlayerMessage(body: Omit<PlayerMessage, "serverId">): void {
    const message: PlayerMessage = { ...body, serverId: this.serverId };

    switch (message.type) {
      case "chat":
      case "me":
      case "say":
        this.emit(message.type, message);
        break;
      case "tell":
        this.emit(isRawText(message.message) ? "tellraw" : "tell", message);
        break;
    }
  }

  private send(payload: unknown): void {
    this.socket.send(JSON.stringify(payload));
  }

  sendCommand(command: string, origin = "player"): Promise<Record<string, any>> {
    if (!this.started) {
      return Promise.reject({});
    }

    const header = createHeader("commandRequest");
    const payload = {
      header,
      body: { origin: { type: origin }, commandLine: command },
      version: 1,
    };

    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        this.pending.delete(header.requestId);
        reject(new Error("Command timeout"));
      }, 10000);

      this.pending.set(header.requestId, (body) => {
        clearTimeout(timeout);
        resolve(body);
      });

      try {
        this.send(payload);
      } catch (error) {
        clearTimeout(timeout);
        this.pending.delete(header.requestId);
        reject(error);
      }
    });
  }

  private parseListD(details: unknown): Player[] {
    if (typeof details !== "string") {
      throw new Error("Invalid listd response: details not found");
    }

    const match = details.match(LISTD_RESULT_RE);
    if (!match) {
      throw new Error("Invalid listd response: listd data not found");
    }

    let result: ListDResult;
    try {
      result = JSON.parse(match[1]);
    } catch {
      throw new Error("Invalid listd JSON");
    }

    if (result.command !== "listd" || !Array.isArray(result.result)) {
      throw new Error("Invalid listd command result");
    }

    return result.result;
  }

  async poll(): Promise<PollResult> {
    const response = await this.sendCommand("/listd");
    const players = this.parseListD(response.details);

    const join = players.filter(
      (p) => !this.previousPlayers.some((old) => old.uuid === p.uuid),
    );
    const leave = this.previousPlayers.filter(
      (p) => !players.some((current) => current.uuid === p.uuid),
    );

    this.previousPlayers = players;
    this.playerList = players;
    this.currentCount = response.currentPlayerCount;
    this.maxCount = response.maxPlayerCount;

    const resultData: PollResult = {
      serverId: this.serverId,
      players,
      join,
      leave,
      currentCount: this.currentCount,
      maxCount: this.maxCount,
    };

    this.emit("poll", resultData);
    this.emit("playerList", players);

    for (const player of join) {
      this.emit("join", { ...player, serverId: this.serverId });
    }
    for (const player of leave) {
      this.emit("leave", { ...player, serverId: this.serverId });
    }

    return resultData;
  }

  startPolling(interval = 1000): this {
    this.pollingIntervalMs = interval;

    if (this.externalPolling) {
      this.onPollingChange?.(interval);
      return this;
    }

    if (this.polling) return this;

    this.polling = setInterval(() => {
      this.poll().catch((error) => this.handleError(error));
    }, interval);

    return this;
  }

  stopPolling(): this {
    this.pollingIntervalMs = undefined;

    if (this.externalPolling) {
      this.onPollingChange?.(undefined);
    }

    if (this.polling) {
      clearInterval(this.polling);
      this.polling = undefined;
    }

    return this;
  }

  stop(): void {
    this.stopPolling();
    this.started = false;
    this.pending.clear();
    this.removeAllListeners();
  }

  get isStarted(): boolean {
    return this.started;
  }

  get pollInterval(): number | undefined {
    return this.pollingIntervalMs;
  }

  get connected(): boolean {
    return this.socket.readyState === WebSocket.OPEN;
  }
}

export type BroadcastCommandResult =
  | { ok: true; data: Record<string, any> }
  | { ok: false; error: string };

type SocketAttachment = {
  serverId: string;
  previousPlayers?: Player[];
  pollIntervalMs?: number;
};

export abstract class MCBEDurableObject<E = unknown> extends DurableObject<E> {
  protected clients = new Map<string, MCBEWebSocket>();
  private socketToClient = new Map<WebSocket, MCBEWebSocket>();
  private socketAttachments = new Map<WebSocket, SocketAttachment>();

  constructor(ctx: DurableObjectState, env: E) {
    super(ctx, env);

    this.ctx.blockConcurrencyWhile(() => this.restoreAllSockets());
  }

  /**
   * Override this method in your Durable Object subclass to register MCBE event handlers.
   */
  protected abstract onConnect(
    mc: MCBEWebSocket,
    serverId: string,
  ): void | Promise<void>;

  /**
   * Override to customize how serverId is extracted from incoming WebSocket requests.
   */
  protected resolveServerId(request: Request): string {
    const url = new URL(request.url);
    return (
      url.searchParams.get("serverId") ||
      url.searchParams.get("id") ||
      crypto.randomUUID()
    );
  }

  getServerIds(): string[] {
    return [...this.clients.keys()];
  }

  async sendCommand(
    serverId: string,
    command: string,
    origin = "player",
  ): Promise<Record<string, any>> {
    const mc = this.clients.get(serverId);
    if (!mc) {
      throw new Error(`Client "${serverId}" is not connected`);
    }
    return mc.sendCommand(command, origin);
  }

  async broadcastCommand(
    command: string,
    origin = "player",
  ): Promise<Record<string, BroadcastCommandResult>> {
    const entries = [...this.clients.entries()];
    const results = await Promise.allSettled(
      entries.map(([, mc]) => mc.sendCommand(command, origin)),
    );

    const output: Record<string, BroadcastCommandResult> = {};
    entries.forEach(([serverId], index) => {
      const result = results[index];
      output[serverId] =
        result.status === "fulfilled"
          ? { ok: true, data: result.value }
          : {
              ok: false,
              error:
                result.reason instanceof Error
                  ? result.reason.message
                  : String(result.reason),
            };
    });

    return output;
  }

  async fetch(request: Request): Promise<Response> {
    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("Expected WebSocket", { status: 426 });
    }

    const serverId = this.resolveServerId(request);

    // 同じ serverId で既存接続がある場合は置き換える
    for (const [existingWs, existingMc] of this.socketToClient.entries()) {
      if (existingMc.serverId !== serverId) continue;
      try {
        existingWs.close(1000, "Replaced by new connection");
      } catch {
        // Ignore already-closed sockets
      }
      existingMc.handleClose();
      this.socketToClient.delete(existingWs);
      this.socketAttachments.delete(existingWs);
    }

    const { 0: client, 1: server } = new WebSocketPair();

    const attachment: SocketAttachment = { serverId };
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment(attachment);

    await this.initMcbe(server, attachment, { subscribe: true });
    await this.scheduleNextAlarm();

    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
    this.socketToClient.get(ws)?.handleMessage(message);
  }

  async webSocketClose(
    ws: WebSocket,
    code: number,
    reason: string,
    _wasClean: boolean,
  ): Promise<void> {
    try {
      ws.close(code, reason);
    } catch {
      // Ignore if already closed
    }

    const mc = this.socketToClient.get(ws);
    if (mc) {
      mc.handleClose();
      this.socketToClient.delete(ws);
      if (this.clients.get(mc.serverId) === mc) {
        this.clients.delete(mc.serverId);
      }
    }
    this.socketAttachments.delete(ws);
    await this.scheduleNextAlarm();
  }

  async webSocketError(ws: WebSocket, error: unknown): Promise<void> {
    this.socketToClient.get(ws)?.handleError(error);
  }

  async alarm(): Promise<void> {
    await this.restoreAllSockets();

    const pollingClients = [...this.socketToClient.entries()].filter(
      ([ws]) => this.socketAttachments.get(ws)?.pollIntervalMs !== undefined,
    );

    if (pollingClients.length === 0) return;

    await Promise.allSettled(
      pollingClients.map(async ([, mc]) => {
        try {
          await mc.poll();
        } catch (error) {
          mc.handleError(error);
        }
      }),
    );

    await this.scheduleNextAlarm();
  }

  private async restoreAllSockets(): Promise<void> {
    for (const ws of this.ctx.getWebSockets()) {
      if (this.socketToClient.has(ws)) continue;

      const attachment =
        (ws.deserializeAttachment() as SocketAttachment | null) ?? {
          serverId: crypto.randomUUID(),
        };

      await this.initMcbe(ws, attachment, { subscribe: false });
    }
  }

  private async scheduleNextAlarm(): Promise<void> {
    let minInterval: number | undefined;

    for (const ws of this.ctx.getWebSockets()) {
      const interval = this.socketAttachments.get(ws)?.pollIntervalMs;
      if (interval === undefined) continue;
      minInterval = minInterval === undefined ? interval : Math.min(minInterval, interval);
    }

    if (minInterval !== undefined) {
      await this.ctx.storage.setAlarm(Date.now() + minInterval);
    } else {
      await this.ctx.storage.deleteAlarm();
    }
  }

  private async initMcbe(
    socket: WebSocket,
    attachment: SocketAttachment,
    options: { subscribe: boolean },
  ): Promise<MCBEWebSocket> {
    const mc = new MCBEWebSocket(socket, attachment.serverId);
    this.socketAttachments.set(socket, attachment);
    this.socketToClient.set(socket, mc);
    this.clients.set(attachment.serverId, mc);

    mc.configure({
      attachListeners: false,
      subscribe: options.subscribe,
      externalPolling: true,
      previousPlayers: attachment.previousPlayers,
      onPollingChange: (intervalMs) => {
        attachment.pollIntervalMs = intervalMs;
        socket.serializeAttachment(attachment);
        void this.scheduleNextAlarm();
      },
    });

    if (attachment.pollIntervalMs !== undefined) {
      mc.startPolling(attachment.pollIntervalMs);
    }

    mc.on("playerList", (players) => {
      attachment.previousPlayers = players;
      socket.serializeAttachment(attachment);
    });

    await this.onConnect(mc, attachment.serverId);

    if (!mc.isStarted) {
      mc.start({
        attachListeners: false,
        subscribe: options.subscribe,
        externalPolling: true,
      });
    }

    return mc;
  }
}

export type MCBEHandlerOptions = {
  binding?: string;
  getRoom?: (request: Request) => string;
};

export function createMCBEHandler(options: MCBEHandlerOptions = {}) {
  const binding = options.binding ?? "MCBE_DO";
  const getRoom =
    options.getRoom ??
    ((request: Request) => new URL(request.url).searchParams.get("room") || "default");

  return {
    async fetch(request: Request, env: Record<string, unknown>): Promise<Response> {
      if (request.headers.get("Upgrade") !== "websocket") {
        return new Response("Expected WebSocket", { status: 426 });
      }

      const namespace = env[binding] as DurableObjectNamespace | undefined;
      if (!namespace) {
        console.error("[WORKER] Missing DO binding:", binding);
        return new Response("DO binding missing", { status: 500 });
      }

      const room = getRoom(request);
      const id = namespace.idFromName(room);
      return namespace.get(id).fetch(request);
    },
  };
}
