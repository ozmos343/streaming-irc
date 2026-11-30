# Streaming IRC (IRCv3 `draft/stream` & `draft/stream-canvas`)

[![License: WTFPL](https://img.shields.io/badge/License-WTFPL-brightgreen.svg)](LICENSE)
[![IRCv3](https://img.shields.io/badge/IRCv3-Stream%20Specification-purple.svg)]()
[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-blue.svg)]()

An IRCv3 specification and complete working reference implementation for **real-time progressive token streaming** (LLMs, generative text) and **progressive raster canvas rendering** (ANSI/ASCII art) over standard IRC networks with **zero-spam graceful degradation** for legacy clients.

## demo

![llmbot streaming the protocol explainer in place](demo/stream.gif)

![three gemini streams at once, after artbot finishes it_is_you_know](demo/multi-gemini-stream.gif)

---

## 🌟 The Dual-Primitive Architecture (Spec v0.2)

Standard IRC protocols treat every message as a monolithic, static block. `Streaming IRC` introduces two native primitives designed specifically for live, progressive content:

```
                      ┌───────────────────────────────────────────────┐
                      │              IRCv3 Stream Source              │
                      │    (LLM Inference / ANSI Art Engine / Bot)    │
                      └───────────────────────┬───────────────────────┘
                                              │
                      ┌───────────────────────▼───────────────────────┐
                      │    Reference Streaming IRCd (daemon.py)       │
                      │             Dual Multiplexer                  │
                      └───────────────┬───────────────┬───────────────┘
                                      │               │
       draft/stream CAP Negotiated    │               │  No draft/stream CAP
       (Stream-Aware Clients)         │               │  (Legacy / Dumb Clients)
                                      ▼               ▼
                      ┌───────────────────────┐   ┌───────────────────┐
                      │ WeeChat Plugin        │   │ Stock WeeChat /   │
                      │ / Web Inspector       │   │ Irssi / HexChat   │
                      │ (Live in-place edits /│   │ (Zero spam!       │
                      │  raster art scan)     │   │  1 clean message  │
                      └───────────────────────┘   │  at stream end)   │
                                                  └───────────────────┘
```

### 1. Inline Stream (`draft/stream` — Horizontal Growth)
- **Use Case**: Real-time LLM token generation, live speech-to-text, typing indicators with preview.
- **Mechanism**: The sender issues a `start` chunk with a stable `msgid`. Subsequent tokens arrive as incremental `chunk` edits modifying the original message line in place via `draft/message-edit`.
- **Dumb Client Isolation**: Legacy clients receive **zero** intermediate chunks. When the stream concludes (`draft/stream=end`), the server sends exactly **one** final `PRIVMSG`.
- **Clean Abort**: If a stream aborts (`draft/stream=abort`), stream clients see a transient `[aborted]` indicator while legacy clients receive **nothing**, preventing partial or hallucinated text from entering channel history.

### 2. Canvas Raster Stream (`draft/stream-canvas` — Vertical Raster)
- **Use Case**: ANSI art scene releases, ASCII diagrams, terminal dashboards.
- **Mechanism**: Wrapped inside standard IRCv3 `BATCH +<id> draft/stream-canvas <channel> :<name>`. Each row is transmitted sequentially as a discrete raster line.
- **Stream Viewers**: Render each row live as it arrives (BBS raster scan aesthetic) without buffer overflow.
- **Legacy Clients**: Held by the IRCv3 batch parser until `BATCH -<id>` closes, then presented as a complete unified block—preventing chat interleaving from fracturing artwork.

---

## 📁 Repository Structure

```
├── specs/
│   └── streaming-irc-spec-v0.2.md    # Ratified IRCv3 Streaming Extension Specification
├── daemon.py                         # Standalone Reference IRC Server & Web Inspector
├── weechat_streaming_irc.py          # WeeChat Python Client Plugin (in-place line updating)
├── testbed/
│   ├── test_stream.py                # Automated pytest/unittest suite
│   ├── client.py                     # Mock scriptable IRC client
│   └── server.py                     # Minimal test mock server
├── start-server.bat                  # 1-click Windows launcher
├── demo_irc.conf                     # Ready-to-use WeeChat demo profile
├── .env.example                      # Environment template (Gemini API key)
└── README.md                         # This documentation
```

---

## 🚀 Quick Start

### 1. Start the Reference Daemon

#### Windows (One-Click):
```cmd
start-server.bat
```

#### Linux / macOS / WSL:
```bash
python3 daemon.py --port 6667 --web-port 8080 --maxline 2048
```

The daemon provides:
- **IRC Server**: `127.0.0.1:6667`
- **Web Inspector & Control Deck**: `http://localhost:8080`

### 2. (Optional) Configure Gemini API for Live LLM Streaming

Copy `.env.example` to `.env` and insert your Gemini API key:
```bash
cp .env.example .env
```
*(If unset, the daemon falls back to a high-speed cyberpunk scene hacker vignette).*

---

## 💻 WeeChat Setup

1. Copy the plugin into your WeeChat autoload directory:
   ```bash
   cp weechat_streaming_irc.py ~/.local/share/weechat/python/autoload/
   ```

2. Connect to the local streaming daemon:
   ```text
   /server add local 127.0.0.1/6667
   /connect local
   /join #test
   ```

3. Ensure the script is loaded:
   ```text
   /python reload streaming_irc
   ```

4. Trigger a live stream from the Web Inspector at `http://localhost:8080`:
   - Click **Stream LLM**: Watch the text generate character-by-character in place with organic human typing jitter!
   - Click **Stream ANSI Art**: Watch the ANSI canvas raster scan line-by-line in real time!
   - Click **Stream Abort**: Watch the stream cleanly terminate with zero garbage.

---

## 🔍 The Live Web Inspector (`http://localhost:8080`)

The reference daemon hosts a real-time web dashboard featuring:
- **Dual Live Panes**: Side-by-side view comparing a **Stream-Capable Client** (rendering in place) against a **Legacy Dumb Client** (receiving 1 final payload).
- **Wire Frame Trace**: Real-time raw IRC command log showing `@tags`, `BATCH`, and `PRIVMSG` wire frames.
- **Interactive Control Buttons**: Instantly fire LLM generation, ANSI art rendering, and abort tests.

---

## 🧪 Automated Test Suite

Run the testbed assertion suite to verify dual client isolation, abort cleanup, and batch mechanics:
```bash
python3 testbed/test_stream.py
```

Expected output:
```text
>>> 1. Initializing Clients...
>>> 2. Running LLM Streaming Test...
>>> PASS: LLM Streaming & Dumb Client Degradation Verified!
>>> 3. Running Abort Stream Test...
>>> PASS: Abort Stream Handled Cleanly (Zero leakage to dumb clients)!
>>> 4. Running ANSI Art Line Streaming Test (Section 7/8.2)...
>>> PASS: ANSI Art Streaming Complete!

>>> ALL TESTS PASSED SUCCESSFULLY! <<<
```

---

## 📜 Wire Protocol Examples

### LLM Inline Stream (`draft/stream`)
```text
# 1. Stream Start
@msgid=msg_101;draft/stream=start;draft/stream-id=s_1 :Gemini!ai@127.0.0.1 PRIVMSG #test :h

# 2. Sequential Token Edits
@msgid=edit_01;draft/edit=msg_101;draft/stream=chunk;draft/stream-id=s_1;draft/stream-seq=2 :Gemini!ai@127.0.0.1 PRIVMSG #test :hello

@msgid=edit_02;draft/edit=msg_101;draft/stream=chunk;draft/stream-id=s_1;draft/stream-seq=3 :Gemini!ai@127.0.0.1 PRIVMSG #test :hello world

# 3. Stream End
@msgid=edit_03;draft/edit=msg_101;draft/stream=end;draft/stream-id=s_1 :Gemini!ai@127.0.0.1 PRIVMSG #test :hello world!

# (At this point, legacy clients receive exactly one PRIVMSG):
@msgid=msg_101 :Gemini!ai@127.0.0.1 PRIVMSG #test :hello world!
```

### Canvas Batch Stream (`draft/stream-canvas`)
```text
# 1. Open Canvas Batch
@draft/stream=start;draft/stream-id=c_1 :ArtBot!bot@127.0.0.1 BATCH +b101 draft/stream-canvas #test :acid_burn

# 2. Live Raster Rows (Stream clients render immediately; legacy clients buffered)
@batch=b101;draft/stream-row=1 :ArtBot!bot@127.0.0.1 PRIVMSG #test :  _____  
@batch=b101;draft/stream-row=2 :ArtBot!bot@127.0.0.1 PRIVMSG #test : /     \ 
@batch=b101;draft/stream-row=3 :ArtBot!bot@127.0.0.1 PRIVMSG #test :| () () |

# 3. Close Batch
@draft/stream=end;draft/stream-id=c_1 :ArtBot!bot@127.0.0.1 BATCH -b101
```

---

## 📄 License
This project is licensed under the **WTFPL** (Do What The Fuck You Want To Public License) - see the [LICENSE](LICENSE) file for details.
