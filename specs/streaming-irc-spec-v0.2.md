# streaming irc — spec draft v0.2

status: draft v0.2 (incorporating live prototype testbed findings & dual-primitive architecture).
date: 2026-11-29
idea: oz — an irc daemon that supports streaming input, a message that pops up and struggles its way into the buffer piece by piece.
authors: oz, antigravity team.
context: tested and ratified against live WeeChat, InspIRCd testbed, and 56,443-entry ANSI SQLite archive.

---

## 1. the fundamental breakthrough (v0.1 -> v0.2)

in v0.1, we attempted to treat an llm token stream and an ascii art playback through the identical wire transport (`draft/stream` on a single message). live testing proved that **these are fundamentally different primitives**:

1. **an llm is a single growing message (inline stream):**
   - grows horizontally and word-by-word within one logical line/bubble.
   - degrades cleanly to exactly **one final PRIVMSG** on legacy clients.
   - fits comfortably inside `maxline` (2048).

2. **art is a progressive canvas (canvas batch):**
   - spans $N$ vertical rows.
   - packing $N$ lines into one message with raw `\n` breaks irc RFC line framing, blows past `maxline` (512 or 2048) on color runs, and breaks terminal buffer indexing.
   - emitting $N$ individual streams spams legacy clients with 25+ unbuffered messages, violating the compatibility promise.

**spec v0.2 formally defines two distinct capabilities:**
- `draft/stream`: inline token streaming (single message growth).
- `draft/stream-canvas`: batched vertical canvas raster streaming (art, tables, terminal ui).

---

## 2. capabilities

server advertises in `CAP LS`:

```
draft/stream
draft/stream-canvas
msgid
echo-message
draft/message-edit
draft/multiline
batch
```

- `draft/stream`: client understands inline stream lifecycle tags on `PRIVMSG` / `TAGMSG`.
- `draft/stream-canvas`: client understands streaming batches (`BATCH +<id> draft/stream-canvas <target>`).
- `msgid`: mandatory requirement. negotiating `draft/stream` without `msgid` returns:
  `FAIL draft/stream msgid_required :draft/stream requires msgid`
- `echo-message`: required for sender self-reflection.
- `batch`: required for canvas raster streaming.

> **TAG PREFIX RULE (v0.2 FIX):** Clients MAY send tags prefixed with `+` (e.g. `+draft/stream=start`). The server **MUST strip or normalize the `+` prefix** when validating and emitting official capability tags to receivers (e.g. `@draft/stream=start`).

---

## 3. primitive 1: inline streaming (`draft/stream`)

used for: llm token streams, progressive shell commands, live typing indicators.

### 3.1 lifecycle

**1. open (sender -> server):**
```irc
@+draft/stream=start;+draft/stream-id=<uuid> PRIVMSG #chan :<first chunk>
```
Server assigns canonical `msgid`, echoes to sender, and emits to stream-capable receivers:
```irc
@msgid=<msgid>;draft/stream=start;draft/stream-id=<uuid>;draft/stream-seq=1 :alice!u@h PRIVMSG #chan :<first chunk>
```
Legacy clients receive **nothing**.

**2. chunk (sender -> server):**
```irc
@+draft/stream=chunk;+draft/stream-id=<uuid>;+draft/stream-seq=2 PRIVMSG #chan :<accumulated text>
```
Server broadcasts to stream-capable receivers as an in-place edit:
```irc
@msgid=<new-edit-msgid>;draft/edit=<msgid>;draft/stream=chunk;draft/stream-id=<uuid>;draft/stream-target=<msgid>;draft/stream-seq=2 :alice!u@h PRIVMSG #chan :<accumulated text>
```
Notes:
- Full text on every update (accumulated), never deltas.
- Monotonically increasing sequence integers (`draft/stream-seq`). Clients discard chunks with `seq <= last_seen_seq`.
- Non-stream clients continue to receive **nothing**.

**3. end (sender -> server):**
```irc
@+draft/stream=end;+draft/stream-id=<uuid> PRIVMSG #chan :<final accumulated text>
```
Server sends final edit to stream receivers:
```irc
@msgid=<edit-id>;draft/edit=<msgid>;draft/stream=end;draft/stream-id=<uuid>;draft/stream-target=<msgid> :alice!u@h PRIVMSG #chan :<final text>
```
And simultaneously delivers **exactly ONE final PRIVMSG** to non-stream receivers:
```irc
@msgid=<msgid> :alice!u@h PRIVMSG #chan :<final text>
```

**4. abort (sender -> server or server timeout):**
```irc
@+draft/stream=abort;+draft/stream-id=<uuid>;reason="Execution interrupted" TAGMSG #chan
```
Server forwards abort to stream receivers:
```irc
@draft/stream=abort;draft/stream-id=<uuid>;draft/stream-target=<msgid>;reason="Execution interrupted" :alice!u@h TAGMSG #chan
```
Non-stream clients receive **nothing** (zero leakage, zero phantom partial lines).

---

## 4. primitive 2: canvas raster streaming (`draft/stream-canvas`)

used for: ansi/ascii art playback (`:art.play`), ascii charts, system tables.

### 4.1 the problem solved
A 30-line scene ANSI file contains ~15,000 bytes with color runs.
- If sent as 1 line with `\n`, it overflows `maxline` and breaks terminal rendering.
- If sent as 30 independent `draft/stream` messages, dumb clients receive 30 rapid lines that interleave with chat and flood buffers.

### 4.2 canvas batch lifecycle

**1. open canvas batch (sender -> server):**
```irc
@draft/stream=start;draft/stream-id=<canvas-uuid> BATCH +<batch_id> draft/stream-canvas #chan :<art_name>
```
Server forwards batch open to stream receivers. Dumb receivers receive **nothing**.

**2. progressive row streaming (sender -> server):**
Each row of the canvas is emitted sequentially inside the batch boundary:
```irc
@batch=<batch_id>;draft/stream-row=1 :alice!u@h PRIVMSG #chan :<row 1 content with mirc/hex colors>
@batch=<batch_id>;draft/stream-row=2 :alice!u@h PRIVMSG #chan :<row 2 content with mirc/hex colors>
...
@batch=<batch_id>;draft/stream-row=N :alice!u@h PRIVMSG #chan :<row N content with mirc/hex colors>
```

- **Stream-capable receivers (`draft/stream-canvas`):**
  Render each row **immediately** as it arrives, displaying the classic retro BBS raster-scan drawing effect live down the buffer.
- **Legacy / non-stream receivers:**
  The server **holds and buffers** the entire canvas batch in memory. Non-stream clients see **nothing** while the canvas is being drawn.

**3. close canvas batch (sender -> server):**
```irc
@draft/stream=end;draft/stream-id=<canvas-uuid> BATCH -<batch_id>
```
- **Stream-capable receivers:**
  Receive `BATCH -<batch_id>` and seal the canvas.
- **Legacy receivers (clean degradation):**
  The server flushes the completed batch as an atomic sequence of PRIVMSGs (or single multiline block if `draft/multiline` is negotiated), tagged with the batch completion timestamp so normal chat never interleaves mid-art.

**4. abort canvas:**
```irc
@draft/stream=abort;draft/stream-id=<canvas-uuid>;reason="Cancelled by user" BATCH -<batch_id>
```
- Stream receivers freeze or collapse the partial canvas with an `[art cancelled]` marker.
- Legacy receivers receive **nothing**.

---

## 5. limits and wire specifications

| limit | default | notes |
|---|---|---|
| `maxline` | 2048 | verified sweet spot. fits 80-col 24-bit hex color runs without buffer overflow |
| max stream inline size | 16,384 bytes | cumulative UTF-8 text for inline `draft/stream` |
| max canvas rows | 120 rows | maximum vertical rows in a `draft/stream-canvas` batch |
| inline chunk interval | 100–140 ms | optimal human-paced token delivery |
| canvas row interval | 80–120 ms | classic BBS raster drawing pace (~10 rows/sec) |
| stream timeout | 60 s | auto-abort if no chunk/row received for 60 seconds |

---

## 6. fallback matrix

| client capabilities | inline stream (`draft/stream`) | canvas art (`draft/stream-canvas`) |
|---|---|---|
| `draft/stream` + `msgid` + `draft/message-edit` | real-time in-place token growth | receives raw rows, standard fallback |
| `draft/stream-canvas` + `batch` | dumb degradation (1 final msg) | real-time line-by-line raster canvas |
| both (`draft/stream` + `draft/stream-canvas`) | in-place token growth | real-time line-by-line raster canvas |
| legacy / stock irc (no stream caps) | 0 chunks, exactly 1 final message at end | 0 chunks, clean atomic delivery at batch close |
