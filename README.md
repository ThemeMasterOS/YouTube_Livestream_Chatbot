# YouTube Livestream Chatbot

A Python bot that connects to YouTube Live Stream chat, listens for commands, and replies in real time. Supports multiple streams at once, each running independently in its own thread.

This is the bot behind **Theme Master Bot**, running live on [@ThemeMasterEXE](https://www.youtube.com/@ThemeMasterEXE)'s streams.

Free to use, fork, and modify.

---

## Features

- Listens to one or more YouTube live chats simultaneously
- Custom chat commands (`!commands`, `!help`, `!leaderboard`, and more — fully customizable in `bot.py`)
- `!ai` / `!chatmbr` command powered by your own ChatMBR (optional — see [Optional: ChatMBR](#optional-chatmbr-ai--chatmbr) below)
- Primary connection via [ThemeMasterChat](https://github.com/ThemeMasterOS/ThemeMasterChat) (a pytchat fork, imported as `pytchat`) (0 quota cost), with an automatic YouTube Data API fallback if it fails (it uses your Main project's quota unless you add backup projects)
- Web dashboard at `/live` to add, label, and manage streams
- Automatic token refresh — no need to re-login every time you restart the bot
- Update notice: the bot checks this repo's `version.json` and tells you when a newer version exists (turn off with `UPDATE_CHECK=0`)

---

## Quick Start

1. **Download** this repo as a ZIP (Code → Download ZIP) and extract it somewhere on your computer.
2. **Install Python** (3.10 or newer) if you don't already have it — [python.org/downloads](https://www.python.org/downloads/). Make sure to check **"Add Python to PATH"** during install.
3. **Install dependencies:**
   ```
   pip install -r requirements.txt
   ```
4. **Get your own YouTube API credentials** from [Google Cloud Console](https://console.cloud.google.com/):
   - Enable the **YouTube Data API v3**
   - Create an **OAuth client ID** (Desktop app type)
   - Download it and rename it to `client_secret.json`, placed in the same folder as `bot.py`
5. **Generate your token:**
   ```
   python token_generator.py
   ```
   Choose option `1` (Main) and follow the browser login prompt. This creates `token.json`.
6. **Run the bot:**
   ```
   python bot.py
   ```
7. Open `http://localhost:10000/live` (or whatever port is shown in your terminal) to manage streams from the dashboard.

For a more detailed, beginner-friendly walkthrough, see `How to make your own bot.txt` in this repo.

---

## Optional: Backup Projects (extra quota for the API fallback)

If ThemeMasterChat has issues, the bot falls back to the YouTube Data API automatically. With only the Main credentials (`client_secret.json` + `token.json`), that fallback uses your **Main** project's quota, which it shares with the bot's replies.

Backup projects are optional. They give the fallback its own, **separate** Google Cloud project quota, so it doesn't eat into your main project's quota:

| Slot | Files needed | Required? |
|---|---|---|
| Main | `client_secret.json`, `token.json` | ✅ Yes |
| Backup 1 | `backup_client_secret.json`, `backup_token.json` | ❌ Optional |
| Backup 2 | `backup2_client_secret.json`, `backup2_token.json` | ❌ Optional |

To set up a backup, create a **second** (and/or third) OAuth client in Google Cloud Console — can be a separate project if you want fully separate quota — rename the downloaded file accordingly, and run `token_generator.py` again, choosing option `2` or `3`.

If any backup's files are missing, the bot detects this automatically at startup, logs that it's skipping that backup, and continues running normally with whatever is configured.

---

## Optional: ChatMBR (`!ai` / `!chatmbr`)

`!ai` and `!chatmbr` are **off by default**. They need your own ChatMBR (it uses your own Groq API key, so the usage limits are yours). Follow the guide in the ChatMBR repo: [SETUP_CHATMBR.md](https://github.com/ThemeMasterOS/chatmbr-bot/blob/main/SETUP_CHATMBR.md), then add this line to your `.env`:

```
CHATMBR_API_URL=https://your-project.vercel.app/api/chat
```

Until it is set, the bot logs a notice at startup and replies "The owner of this bot hasn't set up ChatMBR yet." when a viewer tries the command.

---

## Settings (`.env`)

Copy `.env.example` to `.env` and uncomment what you need. Useful ones:

| Setting | What it does |
|---|---|
| `CHATMBR_API_URL` | Turns on `!ai` / `!chatmbr` (see above) |
| `CHAT_LINK_BASE_URL` | Public address of your dashboard, used for the `!commands` and `!leaderboard` chat links (off until set) |
| `BOT_NAME` | Name shown on the dashboard (default: YouTube Livestream Bot) |
| `BLOCKED_BOTS_EXTRA` | More chat bots to ignore, comma-separated. Already ignored: nightbot, streamelements, streamlabs, botrix |
| `SPAM_WINDOW_SECONDS` | Repeats of the same message only count as spam within this many seconds (default 60) |
| `UPDATE_CHECK` | Set to `0` to turn off the update check |
| `ADMIN_PASSWORD` | Password for editing in the dashboard |

---

## Infinite NeilCoins

Stop the bot, set a user's `"balance": "infinity"` in the coins JSON (also in the GitHub copy if you sync it), then start the bot. Their balance shows as ∞, never changes, and they can gift any amount.

## If the bot crashes without a traceback

A crash in native code (exit code `139`, "Segmentation fault") ends Python instantly, so no traceback can print. When that happens the bot writes the Python stack of every thread to `crash_traces.txt`, with a header line for each start, so the last entry under a header belongs to that run. At the next start the Logs tab says "The previous run ended in a crash". The file is not committed to GitHub.

A kill for running out of memory (exit code `137`) can't be recorded. In that case the Logs tab says the previous run "did not exit cleanly".

---

## Deploying to a hosting platform (e.g. SillyDev, Render)

`auth.py` also supports reading credentials from environment variables (`TOKEN`, `TOKEN_BACKUP`, `TOKEN_BACKUP2`) as a fallback if the token files aren't present on disk — useful for hosting platforms where you can't easily upload files but can set secret environment variables. Each variable should contain the full contents of the matching `token.json` file as text.

---

## Files

| File | Purpose |
|---|---|
| `bot.py` | Main bot — chat listening, commands, dashboard |
| `bot initial release.py` | The initial release version (not recommended bcuz it'll waste ur quota faster) |
| `bot v0.2.8.1 (Original pytchat).py` | Original pytchat version (not recommended: all streams share one connection, which often causes Errno 11). For ThemeMasterChat, use bot.py instead. This version will not be updated. |
| `bot v0.2.8.2.py` | The last bot v0.2.x family. I added this in case if u miss the old layout |
| `auth.py` | Handles Google OAuth login and token refresh |
| `token_generator.py` | Standalone script to generate `token.json` and backups |
| `thememasterchat_manual_channel_patch.py` | Lets you enter a channel ID manually if the automatic lookups fail. Required by `bot.py` |
| `pytchat_oembed_patch.py` | Patch used by the original pytchat version only. Not needed by `bot.py` |
| `requirements.txt` | Python dependencies |
| `.env.example` | Template for your `.env` settings |
| `version.json` | Latest version number, read by the bot's update check |
| `How to make your own bot.txt` | Full beginner setup guide |

---

## License

This project is licensed under the [MIT License](LICENSE) — free to use, modify, and distribute.

---

## Questions / Issues?

Message **@ThemeMasterEXE** on YouTube for help setting this up.
