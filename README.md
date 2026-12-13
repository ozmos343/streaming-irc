# streaming irc (IRCv3 `draft/stream` & `draft/stream-canvas`)

[![License: WTFPL](https://img.shields.io/badge/License-WTFPL-brightgreen.svg)](LICENSE)
[![IRCv3](https://img.shields.io/badge/IRCv3-Stream%20Specification-purple.svg)]()
[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-blue.svg)]()

irc, but the message is still being typed by a machine that
thinks in tokens. an IRCv3 specification and complete working
reference implementation for **real-time progressive token
streaming** (LLMs, generative text) and **progressive raster
canvas rendering** (ANSI/ASCII art) over standard IRC networks
with **zero-spam graceful degradation** for legacy clients.
modern clients watch the words arrive; ancient clients receive
one clean finished message and never learn what they missed.
everybody wins, nobody gets spammed, the protocol from 1988
keeps its dignity.

## demo

![three gemini streams at once, after artbot finishes it_is_you_know](demo/multi-gemini-stream.gif)

---

## the dual-primitive architecture (spec v0.2)

standard IRC protocols treat every message as a monolithic,
static block — a brick thrown over the wall, complete or
nothing. `streaming irc` introduces two native primitives
designed specifically for live, progressive content, because
sometimes the brick is still being baked and watching it bake
is the whole point:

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

### 1. inline stream (`draft/stream` — horizontal growth)
- **use case**: real-time LLM token generation, live speech-to-text, typing indicators with preview.
- **mechanism**: the sender issues a `start` chunk with a stable `msgid`. subsequent tokens arrive as incremental `chunk` edits modifying the original message line in place via `draft/message-edit`. one line, growing sideways, like a thought being had in public.
- **dumb client isolation**: legacy clients receive **zero** intermediate chunks. when the stream concludes (`draft/stream=end`), the server sends exactly **one** final `PRIVMSG`. the old client sees a finished sentence arrive all at once, as god and RFC 1459 intended.
- **clean abort**: if a stream aborts (`draft/stream=abort`), stream clients see a transient `[aborted]` indicator while legacy clients receive **nothing**, preventing partial or hallucinated text from entering channel history. the hallucination dies in the womb, unlogged.

### 2. canvas raster stream (`draft/stream-canvas` — vertical raster)
- **use case**: ANSI art scene releases, ASCII diagrams, terminal dashboards.
- **mechanism**: wrapped inside standard IRCv3 `BATCH +<id> draft/stream-canvas <channel> :<name>`. each row is transmitted sequentially as a discrete raster line.
- **stream viewers**: render each row live as it arrives (BBS raster scan aesthetic) without buffer overflow. the picture paints itself downward, the way the old gods of dial-up decreed.
- **legacy clients**: held by the IRCv3 batch parser until `BATCH -<id>` closes, then presented as a complete unified block—preventing chat interleaving from fracturing artwork. no one's "lol" lands in the middle of the dragon.

---

## repository structure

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

## quick start

### 1. start the reference daemon

#### windows (one-click):
```cmd
start-server.bat
```

#### linux / macOS / WSL:
```bash
python3 daemon.py --port 6667 --web-port 8080 --maxline 2048
```

the daemon provides:
- **IRC server**: `127.0.0.1:6667`
- **web inspector & control deck**: `http://localhost:8080`

### 2. (optional) configure Gemini API for live LLM streaming

copy `.env.example` to `.env` and insert your Gemini API key:
```bash
cp .env.example .env
```
*(if unset, the daemon falls back to a high-speed cyberpunk scene hacker vignette — no key, no problem, the daemon improvises its own little noir.)*

---

## WeeChat setup

1. copy the plugin into your WeeChat autoload directory:
   ```bash
   cp weechat_streaming_irc.py ~/.local/share/weechat/python/autoload/
   ```

2. connect to the local streaming daemon:
   ```text
   /server add local 127.0.0.1/6667
   /connect local
   /join #test
   ```

3. ensure the script is loaded:
   ```text
   /python reload streaming_irc
   ```

4. trigger a live stream from the web inspector at `http://localhost:8080`:
   - click **Stream LLM**: watch the text generate character-by-character in place with organic human typing jitter!
   - click **Stream ANSI Art**: watch the ANSI canvas raster scan line-by-line in real time!
   - click **Stream Abort**: watch the stream cleanly terminate with zero garbage. the rarest trick in streaming: stopping.

---

## the live web inspector (`http://localhost:8080`)

the reference daemon hosts a real-time web dashboard featuring:
- **dual live panes**: side-by-side view comparing a **stream-capable client** (rendering in place) against a **legacy dumb client** (receiving 1 final payload). two timelines, one truth, visible at once.
- **wire frame trace**: real-time raw IRC command log showing `@tags`, `BATCH`, and `PRIVMSG` wire frames.
- **interactive control buttons**: instantly fire LLM generation, ANSI art rendering, and abort tests.

---

## automated test suite

run the testbed assertion suite to verify dual client isolation, abort cleanup, and batch mechanics:
```bash
python3 testbed/test_stream.py
```

expected output:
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

## wire protocol examples

the actual bytes, for the protocol goblins among us.

### LLM inline stream (`draft/stream`)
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

### canvas batch stream (`draft/stream-canvas`)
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

## license
this project is licensed under the **WTFPL** (Do What The Fuck You Want To Public License) - see the [LICENSE](LICENSE) file for details. the most honest license ever drafted, and we stand by it.
