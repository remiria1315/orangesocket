import {
  createMCBEHandler,
  MCBEDurableObject,
  type MCBEWebSocket,
} from "./mcbe";
import { Discord, MessageFlags } from "./discord";
import { nearestColor, parseHex } from "./color";
import type { RGB } from "./color";

let CONFIG = {
  channel:
    "https://discord.com/channels/1533658722566668289/1534023194380337206" as
      | string
      | string[], // server/channel
  commander: ["1534022831262793728"],
  password: "pass123",
};
if (typeof CONFIG.channel == "string" && CONFIG.channel.startsWith("http")) {
  CONFIG.channel = CONFIG.channel
    .split("/")
    .slice(CONFIG.channel.split("/").length - 2);
} else if (
  typeof CONFIG.channel == "string" &&
  CONFIG.channel.split("/").length == 2
) {
  CONFIG.channel = CONFIG.channel.split("/");
} else if (Array.isArray(CONFIG.channel) && CONFIG.channel.length == 2) {
  // 何もしない
} else {
  throw new Error("Invalid guild or channel format");
}

type Env = {
  MCBE_DO: DurableObjectNamespace<MCBE>;
  DISCORD_TOKEN: string;
  M_CF_VERSION: {
    id: string;
    tag: string;
    timestamp: string;
  };
};

export class MCBE extends MCBEDurableObject<Env> {
  private discord?: Discord;
  private mcbe?: Record<string, MCBEWebSocket>;
  private isDiscordReady = false;
  private lastMessage: Map<string, string> = new Map();
  private spamTime: Map<string, number> = new Map();
  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);

    ctx.storage.sql.exec(`
    CREATE TABLE IF NOT EXISTS messages (
      id TEXT PRIMARY KEY,
      content TEXT NOT NULL,
      created_at INTEGER NOT NULL
    );

    CREATE TABLE IF NOT EXISTS log (
      id TEXT PRIMARY KEY,
      content TEXT NOT NULL,
      sender_id TEXT NOT NULL,
      sender_name TEXT NOT NULL,
      type TEXT NOT NULL,
      args TEXT,
      created_at INTEGER NOT NULL
    );
  `);

    const columns = ctx.storage.sql
      .exec("PRAGMA table_info(messages)")
      .toArray();

    if (!columns.some((column) => column.name === "sender")) {
      ctx.storage.sql.exec(`
      ALTER TABLE messages
      ADD COLUMN sender TEXT NOT NULL DEFAULT '';
    `);
    }
  }
  private message(id: string, content: string, sender: string) {
    this.ctx.storage.sql.exec(
      `INSERT INTO messages
      (id, content, sender, created_at)
     VALUES (?, ?, ?, ?)`,
      id,
      content,
      sender,
      Date.now(),
    );
  }

  private log(
    id: string,
    content: string,
    sender_id: string,
    sender_name: string,
    type: string,
    args?: unknown,
    created_at = Date.now(),
  ) {
    this.ctx.storage.sql.exec(
      `INSERT INTO log
      (id, content, sender_id, sender_name, type, args, created_at)
     VALUES (?, ?, ?, ?, ?, ?, ?)`,
      id,
      content,
      sender_id,
      sender_name,
      type,
      args == null ? null : JSON.stringify(args),
      created_at,
    );
  }
  private async ensureDiscord(local: string): Promise<void> {
    if (this.discord) return;

    const discord = new Discord(this.env.DISCORD_TOKEN);
    this.discord = discord;

    discord.on("ready", (r) => {
      console.log("sign in: " + r.user.username);
      discord.send(
        `中継サーバーが正常に起動しました by ${local}\n-# ` +
          this.env.M_CF_VERSION.id,
        CONFIG.channel[1],
        CONFIG.channel[0],
      );
      this.isDiscordReady = true;
    });

    discord.on("close", ({ code, reason }) => {
      this.isDiscordReady = false;
      console.log(`[DISCORD] Closed: ${code} ${reason}`);
    });

    discord.on("messageCreate", async (msg) => {
      // console.log("[DISCORD RAW]", msg);

      if (msg.author.bot || !msg.guild_id) return;
      if (!this.mcbe) return;

      let topRole = msg.member?.roles[0];
      let color: string | null = null;

      msg.member?.roles.forEach((role) => {
        if (!role.hex_color || color) return;
        color = "§" + nearestColor(parseHex(role.hex_color));
      });
      let isCommand = msg.content.startsWith("/");
      let runCommand = null;
      if (isCommand) {
        runCommand = msg.content.slice(1);
      }
      if (!color) color = "§r";

      const roleName = topRole?.name;
      const attachments = (msg.attachments ?? [])
        .map((file) => `§i[添付ファイル] ${file.filename}§r§i`)
        .join("\n");
      const content = [msg.content, attachments].filter(Boolean).join("\n");

      const payload = {
        rawtext: [
          {
            text: `§${isCommand ? "a" : "9"}[DISCORD]§r ${color}${msg.author.username}§r${roleName ? `[${color}${roleName}§r]` : ""}: ${isCommand ? "§a" : ""}${content}`,
          },
        ],
      };
      if (isCommand) {
        this.log(
          crypto.randomUUID(),
          runCommand ?? "",
          msg.author.id,
          msg.author.username,
          "running_command",
        );

        const TIMEOUT = 10e3;
        const results = await Promise.all(
          Object.entries(this.mcbe).map(async ([id, mcbe]) => {
            let timeoutId: ReturnType<typeof setTimeout> | undefined;

            try {
              const res = await Promise.race([
                mcbe.sendCommand(runCommand ?? ""),

                new Promise<never>((_, reject) => {
                  timeoutId = setTimeout(
                    () => reject(new Error("Command timed out")),
                    TIMEOUT,
                  );
                }),
              ]);

              return {
                id,
                serverId: mcbe.serverId,
                success: true,
                result: res,
              };
            } catch (error) {
              return {
                id,
                serverId: mcbe.serverId,
                success: false,
                result: error instanceof Error ? error.message : String(error),
              };
            } finally {
              if (timeoutId !== undefined) {
                clearTimeout(timeoutId);
              }
            }
          }),
        );
        console.log(results);
        this.log(
          crypto.randomUUID(),
          runCommand ?? "",
          msg.author.id,
          msg.author.username,
          "runned_command",
          results,
        );
        await msg.reply({
          flags: MessageFlags.IsComponentsV2,
          components: [
            {
              type: 17,
              components: [
                {
                  type: 10,
                  content: [
                    "# コマンド実行完了",
                    "結果:",
                    "```json",
                    JSON.stringify(results, null, 2),
                    "```",
                  ].join("\n"),
                },
              ],
            },
          ],
        });
        console.log("editted");
      }
      const command = `/tellraw @a ${JSON.stringify(payload)}`;

      Object.entries(this.mcbe).forEach(([id, mcbe]) => {
        mcbe.sendCommand(command).catch(console.error);
      });
    });

    discord.on("error", console.error);

    await discord.login();
  }
  protected async onConnect(mc: MCBEWebSocket, serverId: string) {
    if (!this.mcbe) this.mcbe = {};
    let isAuthed = false;
    setInterval(() => {
      this.spamTime.forEach((v, k) => {
        this.spamTime.set(k, v - 1);
        if (v - 1 <= 0) this.spamTime.delete(k);
      });
    }, 1000);
    this.mcbe[serverId] = mc;
    let localplayer = "unknown";

    mc.once("join", async () => {
      try {
        const password = await mc.sendCommand(
          "w @s パスワードを入力してください\n/w @s <PASSWORD>",
        );
        console.log(password);
        localplayer = password.recipient[0] ?? "unknown";

        console.log("[MCBE] Local player:", localplayer);
      } catch (error) {
        console.error("[MCBE] Join initialization failed:", error);
      }
    });

    mc.start();
    mc.on("tell", ({ sender, message }) => {
      if (isAuthed) return;
      if (message == CONFIG.password) {
        this.log(crypto.randomUUID(), "none", sender, sender, "authed", null);
        mc.sendCommand("say 認証に成功しました");
        isAuthed = true;
        mc.on("chat", ({ sender, message, serverId: id }) => {
          console.log(`[${id}] [CHAT] ${sender}: ${message}`);
          if (this.lastMessage.get(sender) == message) {
            if (!this.spamTime.has(sender)) return;
            // @ts-ignore
            this.spamTime.set(sender, this.spamTime.get(sender) + 1);
            //@ts-ignore
            if (this.spamTime.get(sender) >= 10) {
              this.log(Date.now().toString(), message, sender, sender, "spam", {
                times: this.spamTime.get(sender),
              });
              if (this.spamTime.get(sender) == 10) {
                if (!this.discord) return;
                console.warn(
                  `${sender}からのスパムを検知しました。しばらく表示しません`,
                );
                this.discord?.send(
                  `${sender}からのスパムを検知しました。しばらく表示しません`,
                  CONFIG.channel[1],
                  CONFIG.channel[0],
                );
              }
              return;
            }
          }
          this.lastMessage.set(sender, message);
          this.message((Date.now() / 1000).toString(), message, sender);
          this.discord?.send(
            `<${sender}> ${message}`,
            CONFIG.channel[1],
            CONFIG.channel[0],
          );
        });

        mc.on("join", (player) => {
          console.log(`[${player.serverId}] [JOIN]`, player);
          this.discord?.send(
            {
              flags: MessageFlags.IsComponentsV2,
              components: [
                {
                  type: 17,
                  components: [
                    {
                      type: 10,
                      content: [`${player.name}が参加しました`].join("\n"),
                    },
                  ],
                },
              ],
            },
            CONFIG.channel[1],
            CONFIG.channel[0],
          );
        });

        mc.on("leave", (player) => {
          console.log(`[${player.serverId}] [LEAVE]`, player);
          this.discord?.send(
            {
              flags: MessageFlags.IsComponentsV2,
              components: [
                {
                  type: 17,
                  components: [
                    {
                      type: 10,
                      content: [`${player.name}が退出しました`].join("\n"),
                    },
                  ],
                },
              ],
            },
            CONFIG.channel[1],
            CONFIG.channel[0],
          );
        });

        mc.on("playerList", (players, id) => {
          // console.log(`[${id}] Players:`, players);
        });

        mc.on("error", (error) => {
          console.error(`[${serverId}]`, error);
        });
        void this.ensureDiscord(localplayer).catch(console.error);
      }
    });
    mc.startPolling(1000);
    mc.start();
  }
}

export default createMCBEHandler();
