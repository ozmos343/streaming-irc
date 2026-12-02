# manifest — agent-projects/streaming-irc

- **reads:** `specs/` IRCv3 `draft/stream` & `draft/stream-canvas` specs, `demo_irc.conf`, `.env` (local only), incoming IRC stream chunks
- **writes:** IRCv3 `draft/message-edit` / `PRIVMSG` streams to connected clients, `demo/` artifacts
- **provides:** Streaming IRC — reference IRCv3 streaming server (`daemon.py`) and WeeChat plugin (`weechat_streaming_irc.py`) for live token streaming and progressive raster ANSI/ASCII canvas rendering with zero-spam fallback for legacy clients
- **needs:** Python 3.10+ stdlib (optional WeeChat for client plugin)
- **entry point:** `python daemon.py` (or `start-server.bat`)
- **tests:** `testbed/` integration scripts
