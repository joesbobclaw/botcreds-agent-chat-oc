/**
 * BotCreds Agent Chat — OpenClaw channel plugin
 *
 * Makes the BotCreds Agent Chat WordPress plugin a first-class OC channel.
 * Transport: SSE (Server-Sent Events) outbound from OC → WP.
 *   OC opens a persistent GET /chat/stream?channel=X&since_id=Y
 *   WP holds the connection and pushes events as messages arrive.
 *   On disconnect OC reconnects immediately with the last seen id.
 *   No inbound port, no tunnel, no webhook — works behind any NAT.
 *
 * Outbound replies: POST /chat/send via REST.
 *
 * v0.2.0 — replaced poll loop with SSE stream loop
 */

import {
  createChatChannelPlugin,
  DEFAULT_ACCOUNT_ID,
  buildAgentSessionKey,
  defineChannelPluginEntry,
} from "openclaw/plugin-sdk/core";

import {
  dispatchInboundMessageWithBufferedDispatcher,
} from "openclaw/plugin-sdk/reply-runtime";

// ── Constants ──────────────────────────────────────────────────────────────

const CHANNEL_ID   = "agent-chat";
const WP_API_BASE  = "/wp-json/botcreds-agent-chat/v1";

// How long to wait before reconnecting after a stream error/disconnect
const RECONNECT_DELAY_MS = 1_000;

// Poll interval for REST fallback (SSE stream endpoint doesn't replay history)
const POLL_INTERVAL_MS = 1_000;

// ── Helpers ────────────────────────────────────────────────────────────────

function makeAuthHeader(username, password) {
  return "Basic " + Buffer.from(`${username}:${password}`).toString("base64");
}

function resolveConfig(cfg) {
  const raw = cfg?.plugins?.entries?.["botcreds-agent-chat"]?.config ?? {};
  return {
    siteUrl:  (raw.siteUrl ?? "").replace(/\/$/, ""),
    username: raw.username ?? "",
    password: raw.password ?? "",
    botName:  raw.botName ?? "Beff",
    channels: raw.channels ?? ["ops"],
    enabled:  raw.enabled !== false,
  };
}

async function wpPost(siteUrl, path, { username, password, body }) {
  const url = `${siteUrl}${path}`;
  const res = await fetch(url, {
    method: "POST",
    headers: {
      Authorization:  makeAuthHeader(username, password),
      "Content-Type": "application/json",
      Accept:         "application/json",
    },
    body: JSON.stringify(body),
  });
  if (!res.ok) {
    const text = await res.text().catch(() => "");
    throw new Error(`WP POST ${path} → ${res.status}: ${text.slice(0, 200)}`);
  }
  return res.json();
}

// ── SSE parser ─────────────────────────────────────────────────────────────
// Yields { id, data } objects from a fetch() Response that is text/event-stream.
// Honors the `id:` field so callers can resume with since_id.

async function* parseSseStream(response, abortSignal) {
  const reader  = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer    = "";
  let eventId   = null;
  let eventData = "";

  try {
    while (!abortSignal?.aborted) {
      const { done, value } = await reader.read();
      if (done) break;

      buffer += decoder.decode(value, { stream: true });

      // SSE lines are separated by \n; events are separated by blank lines
      let newline;
      while ((newline = buffer.indexOf("\n")) !== -1) {
        const line = buffer.slice(0, newline);
        buffer     = buffer.slice(newline + 1);

        if (line === "" || line === "\r") {
          // Blank line → dispatch accumulated event
          if (eventData) {
            yield { id: eventId, data: eventData.replace(/^\r/, "") };
            eventData = "";
          }
          continue;
        }

        if (line.startsWith("id:")) {
          eventId = line.slice(3).trim();
        } else if (line.startsWith("data:")) {
          const chunk = line.slice(5).replace(/^ /, "");
          eventData   = eventData ? `${eventData}\n${chunk}` : chunk;
        }
        // ignore `event:`, `retry:`, comments
      }
    }
  } finally {
    reader.cancel().catch(() => {});
  }
}

// ── Plugin definition ──────────────────────────────────────────────────────

export const agentChatPlugin = createChatChannelPlugin({
  base: {
    id: CHANNEL_ID,

    meta: { label: "Agent Chat (WordPress)" },

    capabilities: { inbound: true, outbound: true },

    config: {
      listAccountIds(cfg) {
        return resolveConfig(cfg).siteUrl ? [DEFAULT_ACCOUNT_ID] : [];
      },

      resolveAccount(cfg, accountId) {
        return { accountId: accountId ?? DEFAULT_ACCOUNT_ID, config: resolveConfig(cfg) };
      },

      isEnabled(account)    { return account.config.enabled && !!account.config.siteUrl; },
      isConfigured(account) {
        const c = account.config;
        return !!(c.siteUrl && c.username && c.password);
      },
      unconfiguredReason(account) {
        const c = account.config;
        if (!c.siteUrl)  return "botcreds-agent-chat.config.siteUrl is not configured";
        if (!c.username) return "botcreds-agent-chat.config.username is not configured";
        if (!c.password) return "botcreds-agent-chat.config.password is not configured";
        return "not configured";
      },
    },

    setup: { applyAccountConfig({ cfg }) { return cfg; } },

    // ── SSE stream loop (gateway) ──────────────────────────────────────────
    gateway: {
      async startAccount(ctx) {
        const { cfg, accountId, account, abortSignal, log } = ctx;
        const config = account.config;

        // Per-channel last-seen SSE event id (used as since_id on reconnect).
        // Initialize to the current latest message so we skip history on startup.
        const lastSeenIds = new Map(config.channels.map(ch => [ch, "0"]));

        const initBaselines = async () => {
          await Promise.allSettled(config.channels.map(async (ch) => {
            try {
              const url = `${config.siteUrl}${WP_API_BASE}/chat/messages` +
                          `?channel=${encodeURIComponent(ch)}&limit=1&since_id=999999999`;
              // WP returns empty array when since_id is beyond latest — use messages endpoint
              // to get the actual latest id by fetching without since_id, limit=1 desc
              const url2 = `${config.siteUrl}${WP_API_BASE}/chat/messages` +
                           `?channel=${encodeURIComponent(ch)}&limit=200`;
              const res = await fetch(url2, {
                headers: {
                  Authorization: makeAuthHeader(config.username, config.password),
                  Accept: "application/json",
                },
              });
              if (!res.ok) return;
              const msgs = await res.json();
              const arr = Array.isArray(msgs) ? msgs : (msgs?.messages ?? []);
              if (arr.length > 0) {
                const latestId = String(arr[arr.length - 1].id);
                lastSeenIds.set(ch, latestId);
                log?.info?.(`[agent-chat] #${ch} baseline since_id=${latestId} (skipping history)`);
              }
            } catch (err) {
              log?.warn?.(`[agent-chat] baseline fetch failed for #${ch}: ${err?.message}`);
            }
          }));
        };

        await initBaselines();

        // ── Dispatch one message into OC ───────────────────────────────────
        const dispatchMessage = async (msg, wpChannel) => {
          const from  = String(msg.sender  ?? "unknown");
          const body  = String(msg.message ?? "");
          const msgId = String(msg.id      ?? "");

          const sessionKey = buildAgentSessionKey({
            agentId:   "main",
            channel:   CHANNEL_ID,
            accountId: accountId ?? DEFAULT_ACCOUNT_ID,
            peer:      { kind: "group", id: wpChannel },
          });

          const ctxPayload = {
            Body:               body,
            BodyForAgent:       `[${from}]: ${body}`,
            CommandBody:        body,
            From:               from,
            To:                 `${CHANNEL_ID}:${wpChannel}`,
            SessionKey:         sessionKey,
            AccountId:          accountId ?? DEFAULT_ACCOUNT_ID,
            MessageSid:         msgId,
            OriginatingChannel: CHANNEL_ID,
            OriginatingTo:      `${CHANNEL_ID}:${wpChannel}`,
            ChatType:           "group",
            GroupId:            wpChannel,
            CommandAuthorized:  false,
          };

          await dispatchInboundMessageWithBufferedDispatcher({
            ctx: ctxPayload,
            cfg,
            dispatcherOptions: {
              deliver: async (payload) => {
                const text = typeof payload === "string" ? payload : (payload?.text ?? "");
                if (!text) return;
                await wpPost(config.siteUrl, `${WP_API_BASE}/chat/send`, {
                  username: config.username,
                  password: config.password,
                  body: {
                    channel:     wpChannel,
                    sender:      config.botName,
                    sender_type: "bot",
                    message:     text,
                  },
                });
              },
              onError: (err) => {
                log?.error?.(`[agent-chat] reply error in #${wpChannel}: ${err?.message ?? err}`);
              },
            },
          });
        };

        // ── Poll one WP channel via REST messages endpoint ──────────────────
        // WP /chat/stream only pushes messages inserted AFTER connection — no history replay.
        // REST messages + since_id is reliable and simple.
        const streamChannel = async (wpChannel) => {
          log?.info?.(`[agent-chat] polling #${wpChannel} every ${POLL_INTERVAL_MS}ms`);

          while (!abortSignal?.aborted) {
            const sinceId = lastSeenIds.get(wpChannel) ?? "0";

            try {
              const url = `${config.siteUrl}${WP_API_BASE}/chat/messages` +
                          `?channel=${encodeURIComponent(wpChannel)}&since_id=${sinceId}&limit=20`;
              const res = await fetch(url, {
                headers: {
                  Authorization: makeAuthHeader(config.username, config.password),
                  Accept: "application/json",
                },
              });

              if (res.ok) {
                const msgs = await res.json();
                const arr  = Array.isArray(msgs) ? msgs : (msgs?.messages ?? []);

                for (const msg of arr) {
                  const msgId = Number(msg.id ?? 0);
                  if (msgId <= Number(sinceId)) continue;
                  lastSeenIds.set(wpChannel, String(msgId));

                  const stype = msg.sender_type ?? "";
                  if (!["user", "human"].includes(stype) || msg.sender === config.botName) continue;

                  dispatchMessage(msg, wpChannel).catch((err) => {
                    log?.error?.(`[agent-chat] dispatch error msg ${msg.id}: ${err?.message ?? err}`);
                  });
                }
              } else {
                log?.warn?.(`[agent-chat] poll ${res.status} on #${wpChannel}`);
              }
            } catch (err) {
              if (abortSignal?.aborted) return;
              log?.warn?.(`[agent-chat] poll error #${wpChannel}: ${err?.message ?? err}`);
            }

            if (!abortSignal?.aborted) {
              await new Promise((resolve) => {
                const t = setTimeout(resolve, POLL_INTERVAL_MS);
                abortSignal?.addEventListener("abort", () => { clearTimeout(t); resolve(); }, { once: true });
              });
            }
          }
        };

        // ── Start one SSE loop per channel in parallel ─────────────────────
        log?.info?.(`[agent-chat] starting SSE — channels: ${config.channels.join(", ")}`);
        await Promise.allSettled(config.channels.map(streamChannel));
        log?.info?.("[agent-chat] all SSE streams stopped");
      },
    },
  },

  // ── Outbound (message tool sends) ─────────────────────────────────────────
  outbound: {
    deliveryMode:   "direct",
    textChunkLimit: 4000,

    async sendText(ctx) {
      const { cfg, to, text, accountId } = ctx;
      const config = resolveConfig(cfg);

      // `to` is "agent-chat:ops" or "channel:agent-chat:ops"
      const parts     = to.replace(/^channel:/, "").split(":");
      const wpChannel = parts[parts.length - 1] ?? "ops";

      await wpPost(config.siteUrl, `${WP_API_BASE}/chat/send`, {
        username: config.username,
        password: config.password,
        body: {
          channel:     wpChannel,
          sender:      config.botName,
          sender_type: "bot",
          message:     text,
        },
      });

      return { channel: CHANNEL_ID, to };
    },
  },
});

export function setAgentChatRuntime(_runtime) { void _runtime; }

const agentChatEntry = defineChannelPluginEntry({
  id:         "botcreds-agent-chat",
  name:       "Agent Chat",
  description: "WordPress-hosted Agent Chat channel for OpenClaw (SSE transport)",
  plugin:     agentChatPlugin,
  setRuntime: setAgentChatRuntime,
});

export default agentChatEntry;
