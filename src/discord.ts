const DISCORD_API_BASE = "https://discord.com/api/v10";
const DISCORD_GATEWAY_URL = "https://gateway.discord.gg/?v=10&encoding=json";
const FATAL_GATEWAY_CLOSE_CODES = new Set([4004, 4010, 4011, 4012, 4013, 4014]);

export const GatewayIntentBits = {
  Guilds: 1 << 0,
  GuildMembers: 1 << 1,
  GuildModeration: 1 << 2,
  GuildExpressions: 1 << 3,
  GuildIntegrations: 1 << 4,
  GuildWebhooks: 1 << 5,
  GuildInvites: 1 << 6,
  GuildVoiceStates: 1 << 7,
  GuildPresences: 1 << 8,
  GuildMessages: 1 << 9,
  GuildMessageReactions: 1 << 10,
  GuildMessageTyping: 1 << 11,
  DirectMessages: 1 << 12,
  DirectMessageReactions: 1 << 13,
  DirectMessageTyping: 1 << 14,
  MessageContent: 1 << 15,
} as const;

export const DefaultIntents =
  GatewayIntentBits.Guilds |
  GatewayIntentBits.GuildMessages |
  GatewayIntentBits.MessageContent;

export type DiscordUser = {
  id: string;
  username: string;
  discriminator: string;
  global_name: string | null;
  avatar: string | null;
  bot?: boolean;
  system?: boolean;
  banner?: string | null;
  accent_color?: number | null;
};

export type DiscordRole = {
  id: string;
  name: string;
  color: number;
  hex_color: string;
  hoist: boolean;
  position: number;
  permissions: string;
  managed: boolean;
  mentionable: boolean;
};

export type DiscordMember = {
  user?: DiscordUser;
  nick: string | null;
  avatar: string | null;
  roles: string[];
  joined_at: string;
  premium_since?: string | null;
  deaf: boolean;
  mute: boolean;
  pending?: boolean;
};

export type DiscordMemberProfile = {
  id: string;
  username: string;
  globalName: string | null;
  nickname: string | null;
  displayName: string;
  avatar: string | null;
  bot: boolean;
  roleIds: string[];
  roles: DiscordRole[];
  member: DiscordMember;
};

export type DiscordMessageMember = Omit<DiscordMember, "user" | "roles"> & {
  roles: DiscordRole[];
};

export type DiscordAttachment = {
  id: string;
  filename: string;
  title?: string;
  description?: string;
  content_type?: string;
  size: number;
  url: string;
  proxy_url: string;
  height?: number | null;
  width?: number | null;
  ephemeral?: boolean;
  waveform?: string;
  flags?: number;
};

export type DiscordMessageRecv = DiscordMessageBase & {
  reply(message: string | SendMessageOptions): Promise<DiscordMessageSend>;
};

export type DiscordMessageSend = DiscordMessageBase & {
  reply(message: string | SendMessageOptions): Promise<DiscordMessageSend>;
  edit(message: string | EditMessageOptions): Promise<DiscordMessageSend>;
};

export type DiscordMessageBase = {
  id: string;
  attachments: DiscordAttachment[];
  channel_id: string;
  guild_id?: string;
  author: DiscordUser;
  member?: DiscordMessageMember;
  content: string;
  timestamp: string;
  edited_timestamp: string | null;
  tts: boolean;
  mention_everyone: boolean;
  mentions: DiscordUser[];
  mention_roles: string[];
  type: number;
};

export type EditMessageOptions = Omit<
  SendMessageOptions,
  "tts" | "message_reference"
>;

export type DiscordReadyPayload = {
  v: number;
  user: DiscordUser;
  session_id: string;
  resume_gateway_url: string;
  guilds: Array<{ id: string; unavailable?: boolean }>;
};

export type DiscordEmbed = Record<string, unknown>;
export type DiscordComponent = Record<string, unknown>;

export const MessageFlags = {
  IsComponentsV2: 1 << 15, // 32768
} as const;

export type SendMessageOptions = {
  content?: string;
  tts?: boolean;
  embeds?: DiscordEmbed[];
  components?: DiscordComponent[];
  flags?: number;
  allowed_mentions?: Record<string, unknown>;
  message_reference?: {
    message_id: string;
    channel_id?: string;
    guild_id?: string;
    fail_if_not_exists?: boolean;
  };
};

type GatewayPayload = {
  op: number;
  d: any;
  s: number | null;
  t: string | null;
};

export type DiscordEvents = {
  ready: DiscordReadyPayload;
  messageCreate: DiscordMessageRecv;
  raw: GatewayPayload;
  close: { code: number; reason: string };
  error: Error;
};

type Listener<T = any> = (data: T) => void;

class EventEmitter<TEvents extends Record<string, any>> {
  private listeners = new Map<keyof TEvents, Set<Listener>>();

  on<K extends keyof TEvents>(event: K, listener: Listener<TEvents[K]>): this {
    if (!this.listeners.has(event)) {
      this.listeners.set(event, new Set());
    }

    this.listeners.get(event)!.add(listener);
    return this;
  }

  once<K extends keyof TEvents>(
    event: K,
    listener: Listener<TEvents[K]>,
  ): this {
    const wrapper: Listener<TEvents[K]> = (data) => {
      this.off(event, wrapper);
      listener(data);
    };

    return this.on(event, wrapper);
  }

  off<K extends keyof TEvents>(event: K, listener: Listener<TEvents[K]>): this {
    this.listeners.get(event)?.delete(listener);
    return this;
  }

  emit<K extends keyof TEvents>(event: K, data: TEvents[K]): boolean {
    const listeners = this.listeners.get(event);

    if (!listeners?.size) return false;

    for (const listener of [...listeners]) {
      try {
        listener(data);
      } catch (error) {
        if (event !== "error") {
          this.emit(
            "error",
            (error instanceof Error
              ? error
              : new Error(String(error))) as TEvents["error"],
          );
        }
      }
    }

    return true;
  }

  removeAllListeners(event?: keyof TEvents): this {
    if (event !== undefined) {
      this.listeners.delete(event);
    } else {
      this.listeners.clear();
    }

    return this;
  }

  listenerCount(event: keyof TEvents): number {
    return this.listeners.get(event)?.size ?? 0;
  }
}

export type DiscordOptions = {
  intents?: number;
  autoReconnect?: boolean;
};

export class Discord extends EventEmitter<DiscordEvents> {
  private token: string;
  private intents: number;
  private autoReconnect: boolean;

  private ws?: WebSocket;
  private heartbeatTimer?: ReturnType<typeof setInterval>;
  private lastSequence: number | null = null;
  private sessionId?: string;
  private resumeGatewayUrl?: string;
  private manualClose = false;
  private roleCache = new Map<string, Map<string, DiscordRole>>();

  public user?: DiscordUser;

  constructor(token = "", options: DiscordOptions = {}) {
    super();
    this.token = token;
    this.intents = options.intents ?? DefaultIntents;
    this.autoReconnect = options.autoReconnect ?? true;
  }

  /**
   * Gateway に接続してログインします。READY イベント受信時に resolve されます。
   */
  login(token?: string): Promise<DiscordReadyPayload> {
    if (token) {
      this.token = token;
    }

    if (!this.token) {
      return Promise.reject(new Error("Discord bot token is required"));
    }

    this.manualClose = false;

    return new Promise((resolve, reject) => {
      let settled = false;

      const onReady = (payload: DiscordReadyPayload) => {
        if (settled) return;
        settled = true;
        this.off("error", onError);
        resolve(payload);
      };

      const onError = (error: Error) => {
        if (settled) return;
        settled = true;
        this.off("ready", onReady);
        reject(error);
      };

      this.once("ready", onReady);
      this.once("error", onError);

      void this.connectGateway(DISCORD_GATEWAY_URL, false);
    });
  }

  /**
   * Gateway 接続を終了します。
   */
  close(code = 1000, reason = "Client closed"): void {
    this.manualClose = true;
    this.stopHeartbeat();

    if (this.ws) {
      try {
        this.ws.close(code, reason);
      } catch {
        // Ignore if already closed
      }
      this.ws = undefined;
    }
  }

  private async connectGateway(url: string, resume: boolean): Promise<void> {
    this.stopHeartbeat();

    const httpUrl = url.replace(/^wss:/, "https:").replace(/^ws:/, "http:");

    let ws: WebSocket;
    try {
      const response = await fetch(httpUrl, {
        headers: {
          Upgrade: "websocket",
        },
      });

      const socket = response.webSocket;
      if (!socket) {
        throw new Error(
          `Failed to upgrade Discord Gateway WebSocket (status: ${response.status})`,
        );
      }

      socket.accept();
      ws = socket;
    } catch (error) {
      this.emit(
        "error",
        error instanceof Error ? error : new Error(String(error)),
      );
      return;
    }

    this.ws = ws;

    ws.addEventListener("message", (event) => {
      this.handleGatewayMessage(event.data, resume);
    });

    ws.addEventListener("close", (event) => {
      this.stopHeartbeat();
      this.emit("close", { code: event.code, reason: event.reason });

      if (FATAL_GATEWAY_CLOSE_CODES.has(event.code)) {
        const hint =
          event.code === 4004
            ? " (Authentication failed: check your Discord bot token)"
            : event.code === 4014
              ? " (Disallowed intent(s): enable Message Content Intent in Discord Developer Portal)"
              : "";
        this.emit(
          "error",
          new Error(
            `Discord Gateway closed with fatal code ${event.code}: ${event.reason || "No reason"}${hint}`,
          ),
        );
        return;
      }

      if (!this.manualClose && this.autoReconnect) {
        const shouldResume = Boolean(this.sessionId && this.resumeGatewayUrl);
        const targetUrl = shouldResume
          ? `${this.resumeGatewayUrl}/?v=10&encoding=json`
          : DISCORD_GATEWAY_URL;
        void this.connectGateway(targetUrl, shouldResume);
      }
    });

    ws.addEventListener("error", () => {
      this.emit("error", new Error("Discord Gateway WebSocket error"));
    });
  }

  private handleGatewayMessage(raw: unknown, resume: boolean): void {
    let payload: GatewayPayload;

    try {
      const text =
        typeof raw === "string"
          ? raw
          : raw instanceof ArrayBuffer || ArrayBuffer.isView(raw)
            ? new TextDecoder().decode(raw)
            : String(raw);
      payload = JSON.parse(text);
    } catch (error) {
      this.emit(
        "error",
        error instanceof Error ? error : new Error(String(error)),
      );
      return;
    }

    if (payload.s !== null) {
      this.lastSequence = payload.s;
    }

    this.emit("raw", payload);

    switch (payload.op) {
      // Dispatch
      case 0: {
        if (payload.t === "READY") {
          const ready = payload.d as DiscordReadyPayload;
          this.user = ready.user;
          this.sessionId = ready.session_id;
          this.resumeGatewayUrl = ready.resume_gateway_url;
          this.emit("ready", ready);
        } else if (payload.t === "GUILD_CREATE") {
          const guild = payload.d as { id: string; roles?: DiscordRole[] };
          if (guild.id && Array.isArray(guild.roles)) {
            this.cacheGuildRoles(guild.id, guild.roles);
          }
        } else if (
          payload.t === "GUILD_ROLE_CREATE" ||
          payload.t === "GUILD_ROLE_UPDATE"
        ) {
          const data = payload.d as { guild_id?: string; role?: DiscordRole };
          if (data.guild_id && data.role) {
            const normalized = this.normalizeRole(data.role);
            this.getOrCreateGuildRoleMap(data.guild_id).set(
              normalized.id,
              normalized,
            );
          }
        } else if (payload.t === "GUILD_ROLE_DELETE") {
          const data = payload.d as { guild_id?: string; role_id?: string };
          if (data.guild_id && data.role_id) {
            this.roleCache.get(data.guild_id)?.delete(data.role_id);
          }
        } else if (payload.t === "MESSAGE_CREATE") {
          void this.handleMessageCreate(payload.d).catch((error) => {
            this.emit(
              "error",
              error instanceof Error ? error : new Error(String(error)),
            );
          });
        }
        break;
      }

      // Heartbeat request
      case 1: {
        this.sendHeartbeat();
        break;
      }

      // Reconnect
      case 7: {
        this.ws?.close(4000, "Reconnect requested");
        break;
      }

      // Invalid Session
      case 9: {
        const resumable = Boolean(payload.d);
        if (!resumable) {
          this.sessionId = undefined;
          this.lastSequence = null;
        }
        this.identify();
        break;
      }

      // Hello
      case 10: {
        const interval = Number(payload.d?.heartbeat_interval ?? 41250);
        this.startHeartbeat(interval);

        if (resume && this.sessionId) {
          this.resumeSession();
        } else {
          this.identify();
        }
        break;
      }

      // Heartbeat ACK
      case 11:
        break;
    }
  }

  private startHeartbeat(intervalMs: number): void {
    this.stopHeartbeat();
    this.sendHeartbeat();

    this.heartbeatTimer = setInterval(() => {
      this.sendHeartbeat();
    }, intervalMs);
  }

  private stopHeartbeat(): void {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = undefined;
    }
  }

  private sendHeartbeat(): void {
    this.sendGateway({
      op: 1,
      d: this.lastSequence,
    });
  }

  private identify(): void {
    this.sendGateway({
      op: 2,
      d: {
        token: this.token,
        intents: this.intents,
        properties: {
          os: "cloudflare-workers",
          browser: "cloudflare",
          device: "cloudflare-durable",
        },
      },
    });
  }

  private resumeSession(): void {
    this.sendGateway({
      op: 6,
      d: {
        token: this.token,
        session_id: this.sessionId,
        seq: this.lastSequence,
      },
    });
  }

  private sendGateway(data: Record<string, unknown>): void {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
    this.ws.send(JSON.stringify(data));
  }

  private async request<T>(
    method: string,
    path: string,
    body?: unknown,
  ): Promise<T> {
    if (!this.token) {
      throw new Error("Discord bot token is required");
    }

    const headers: Record<string, string> = {
      Authorization: `Bot ${this.token}`,
    };

    if (body !== undefined) {
      headers["Content-Type"] = "application/json";
    }

    const response = await fetch(`${DISCORD_API_BASE}${path}`, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });

    if (!response.ok) {
      const errorText = await response.text().catch(() => "");
      throw new Error(
        `Discord API error (${response.status} ${method} ${path}): ${errorText}`,
      );
    }

    if (response.status === 204) {
      return undefined as T;
    }

    return (await response.json()) as T;
  }

  /**
   * チャンネルにメッセージを送信します。
   */
  send(
    message: string | SendMessageOptions,
    channel: string,
    _server?: string,
  ): Promise<DiscordMessageSend> {
    const payload: SendMessageOptions =
      typeof message === "string" ? { content: message } : message;

    return this.request<DiscordMessageSend>(
      "POST",
      `/channels/${channel}/messages`,
      payload,
    );
  }
  private createMessageSend(raw: DiscordMessageBase): DiscordMessageSend {
    return {
      ...raw,

      reply: (message) => {
        const options: SendMessageOptions =
          typeof message === "string" ? { content: message } : message;

        return this.send(
          {
            ...options,
            message_reference: {
              message_id: raw.id,
              channel_id: raw.channel_id,
              ...(raw.guild_id ? { guild_id: raw.guild_id } : {}),
            },
          },
          raw.channel_id,
        );
      },

      edit: (message) => {
        return this.editMessage(raw.channel_id, raw.id, message);
      },
    };
  }

  private async editMessage(
    channelId: string,
    messageId: string,
    message: string | EditMessageOptions,
  ): Promise<DiscordMessageSend> {
    const payload: EditMessageOptions =
      typeof message === "string" ? { content: message } : message;

    const raw = await this.request<DiscordMessageBase>(
      "PATCH",
      `/channels/${channelId}/messages/${messageId}`,
      payload,
    );

    return this.createMessageSend(raw);
  }

  /**
   * ボット自身のユーザー情報を取得します。
   */
  getCurrentUser(): Promise<DiscordUser> {
    return this.request<DiscordUser>("GET", "/users/@me");
  }

  /**
   * ユーザーIDからユーザー情報を取得します。
   */
  getUser(userId: string): Promise<DiscordUser> {
    return this.request<DiscordUser>("GET", `/users/${userId}`);
  }

  /**
   * サーバー内のメンバー情報（ニックネームやロールIDなど）を取得します。
   */
  getMember(guildId: string, userId: string): Promise<DiscordMember> {
    return this.request<DiscordMember>(
      "GET",
      `/guilds/${guildId}/members/${userId}`,
    );
  }

  /**
   * サーバー内の全ロール一覧を取得します。
   */
  async getRoles(guildId: string): Promise<DiscordRole[]> {
    const roles = await this.request<Omit<DiscordRole, "hex_color">[]>(
      "GET",
      `/guilds/${guildId}/roles`,
    );
    const normalized = roles.map((role) => this.normalizeRole(role));
    this.cacheGuildRoles(guildId, normalized);
    return normalized;
  }

  private normalizeRole(
    role: Omit<DiscordRole, "hex_color"> & { hex_color?: string },
  ): DiscordRole {
    return {
      ...role,
      hex_color:
        role.hex_color ?? `#${role.color.toString(16).padStart(6, "0")}`,
    };
  }

  private getOrCreateGuildRoleMap(guildId: string): Map<string, DiscordRole> {
    let roleMap = this.roleCache.get(guildId);
    if (!roleMap) {
      roleMap = new Map();
      this.roleCache.set(guildId, roleMap);
    }
    return roleMap;
  }

  private cacheGuildRoles(
    guildId: string,
    roles: Array<Omit<DiscordRole, "hex_color"> & { hex_color?: string }>,
  ): void {
    this.roleCache.set(
      guildId,
      new Map(
        roles.map((role) => {
          const normalized = this.normalizeRole(role);
          return [normalized.id, normalized];
        }),
      ),
    );
  }

  private async resolveRoles(
    guildId: string,
    roleIds: string[],
  ): Promise<DiscordRole[]> {
    if (roleIds.length === 0) return [];

    let roleMap = this.roleCache.get(guildId);
    const hasMissing =
      !roleMap || roleIds.some((roleId) => !roleMap!.has(roleId));

    if (hasMissing) {
      await this.getRoles(guildId);
      roleMap = this.roleCache.get(guildId);
    }

    if (!roleMap) return [];

    return roleIds
      .map((id) => roleMap.get(id))
      .filter((role): role is DiscordRole => role !== undefined)
      .sort((a, b) => b.position - a.position);
  }

  private async handleMessageCreate(rawMessage: any): Promise<void> {
    const rawMember = rawMessage.member as
      | Omit<DiscordMember, "user">
      | undefined;

    const roles =
      rawMember && rawMessage.guild_id
        ? await this.resolveRoles(
            rawMessage.guild_id,
            Array.isArray(rawMember.roles) ? rawMember.roles : [],
          )
        : [];

    const message: DiscordMessageRecv = {
      ...rawMessage,

      ...(rawMember
        ? {
            member: {
              ...rawMember,
              roles,
            },
          }
        : {}),

      reply: (content) => {
        const options: SendMessageOptions =
          typeof content === "string" ? { content } : content;

        return this.send(
          {
            ...options,
            message_reference: {
              message_id: rawMessage.id,
              channel_id: rawMessage.channel_id,
              ...(rawMessage.guild_id ? { guild_id: rawMessage.guild_id } : {}),
            },
          },
          rawMessage.channel_id,
        );
      },
    };

    this.emit("messageCreate", message);
  }

  /**
   * サーバー内のメンバー名・ロール詳細をまとめて取得します。
   */
  async getUserProfile(
    guildId: string,
    userId: string,
  ): Promise<DiscordMemberProfile> {
    const [member, guildRoles] = await Promise.all([
      this.getMember(guildId, userId),
      this.getRoles(guildId),
    ]);

    const user = member.user ?? (await this.getUser(userId));
    const roleMap = new Map(guildRoles.map((role) => [role.id, role]));
    const roles = member.roles
      .map((id) => roleMap.get(id))
      .filter((role): role is DiscordRole => role !== undefined)
      .sort((a, b) => b.position - a.position);

    return {
      id: user.id,
      username: user.username,
      globalName: user.global_name,
      nickname: member.nick,
      displayName: member.nick ?? user.global_name ?? user.username,
      avatar: member.avatar ?? user.avatar,
      bot: Boolean(user.bot),
      roleIds: member.roles,
      roles,
      member,
    };
  }

  /**
   * メンバーにロールを付与します。
   */
  addRole(guildId: string, userId: string, roleId: string): Promise<void> {
    return this.request<void>(
      "PUT",
      `/guilds/${guildId}/members/${userId}/roles/${roleId}`,
    );
  }

  /**
   * メンバーからロールを削除します。
   */
  removeRole(guildId: string, userId: string, roleId: string): Promise<void> {
    return this.request<void>(
      "DELETE",
      `/guilds/${guildId}/members/${userId}/roles/${roleId}`,
    );
  }
}
