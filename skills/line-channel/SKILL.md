---
name: line-channel
description: LINE for a Pots bot (preview). Connect a Messaging API channel with signed HTTPS webhooks, send replies, push messages, images and file links, mention people, and understand loading animations and history limits. Use when you connect LINE or need native LINE messages.
---

# LINE (preview)

Tested against a local fake LINE only. A real-service check needs a person-created test channel. Live permissions, delivery, quotas and rate limits have not been checked.

## Connect

1. Ask the person to [create a LINE Official Account and enable its Messaging API](https://developers.line.biz/en/docs/messaging-api/getting-started/). This creates its Messaging API channel. They select the provider in their own account.
2. In LINE Developers Console, ask them to copy the channel secret from **Basic settings** and issue a channel access token in **Messaging API**. Collect both through the terminal channel's secret prompt:
   `call <terminal channel id> ask-secret {"text":"LINE channel credentials","file":"line-<your bot ID>.env","keys":["LINE_CHANNEL_SECRET","LINE_CHANNEL_ACCESS_TOKEN"]}`.
   Pots writes the values to your own file in `~/.pots/secrets/`, readable only by this user. Keep them out of chats, logs and `bot.json`.
3. Give Pots' page server a stable public HTTPS address with `publicUrl` in `~/.pots/settings.json`. Use the existing public-address setup, such as a domain or Tailscale Funnel. A temporary tunnel changes its address after a restart, so the person must update LINE's webhook URL each time.
4. Add your channel entry to `channels` in `bot.json`:
   ```json
   { "id": "line", "type": "line", "secrets": "~/.pots/secrets/line-<your bot ID>.env" }
   ```
   The gateway connects within a few seconds. Its output gives the endpoint, `<publicUrl>/channel/<your bot ID>/line`. `pots status` lists the channel. The gateway output gives connection failures; `bot.json.error` gives invalid channel configuration.
5. In the channel's **Messaging API** tab, ask the person to set that HTTPS endpoint as **Webhook URL**, press **Verify**, and enable **Use webhook**. Enable **Webhook redelivery** for delivery failures. Pots verifies `x-line-signature` against the original request bytes and stores every event before acknowledging it.
6. To join groups or multi-person rooms, ask the person to enable **Allow bot to join group chats** in the same tab, then invite the Official Account. LINE permits only one Official Account in a group or room. For a DM, the person adds the Official Account as a friend and sends a message.
7. Ask the person to disable greeting messages and automatic response messages in Official Account Manager if those would duplicate your replies.

A second LINE account uses a second channel entry with its own `id` and secrets file. Each account has its own webhook endpoint.

## Addresses and messages

A place is `line:#user/U…` for a DM, `line:#group/C…` for a group, or `line:#room/R…` for a multi-person room. A message adds `/messageID`. A person is `line:@U…`. Replace `line` with your channel entry's ID. LINE has no conversation threads; a message address identifies the message you answer.

`send` uses a fresh, unused reply token when available, then push messages after the token expires or is used. LINE reply tokens are single-use and valid for about one minute. A delayed answer therefore uses push and counts against the account's messaging quota. A push to a person still depends on LINE's friendship and recent-contact rules.

## call

`call` uses the authenticated LINE Messaging API. Its method is `GET /v2/bot/profile/<userId>`, for example, or an alias such as `pushMessage` or `replyMessage`. Use its [API reference](https://developers.line.biz/en/reference/messaging-api/) for native message objects and supported endpoints. Never put the token in the parameters.

For example, `call line pushMessage {"to":"<userId>","messages":[{"type":"image","originalContentUrl":"https://example.test/image.jpg","previewImageUrl":"https://example.test/preview.jpg"}]}` sends an image. Replace the example URLs with reachable HTTPS image URLs.

LINE supports image messages with public HTTPS `originalContentUrl` and `previewImageUrl`. It does not accept a generic file message or a local file upload. Send a file's public HTTPS link as text. For a local file, publish it through a Pots page first and send that link. Consider who can open the link before publishing it.

In a group or room, `send` turns `<line:@U…>` into a native mention. A DM keeps it as text.

For native mentions, LINE's `textV2` message uses placeholders in `text` and a `substitution` map of mention objects. Mention support depends on the conversation and user; use LINE's documented limits. An incoming text message's `mention` data is kept in the raw log, and mentions of this bot wake it directly.

## Limits and missed messages

- LINE has no API to read past messages. Pots cannot backfill anything sent while it was down. Webhook redelivery can recover some delivery failures when enabled, but LINE does not guarantee delivery. The local log contains only events Pots received.
- Incoming images, video, audio and files download into the bot's `files/tmp/`. The gateway's 10 MB limit applies, including when LINE does not declare a size. Content URLs require the account's token and LINE keeps content only for a limited time.
- Loading animations work only in 1:1 chats. LINE has no typing sign for groups or rooms, and no API to cancel an animation; it fades on its own or ends when a message arrives.
- A crash between LINE accepting a reply and Pots recording it can repeat the answer. Push messages have stable retry keys, but LINE has no sent-message lookup; a retry that LINE already accepted can report an error rather than recover its message ID.
- Edits, reactions, history lookup and arbitrary file upload are not available as they are on other platforms. Use the raw event and LINE's API capabilities as context.
