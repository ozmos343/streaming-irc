"""
Standalone Streaming IRC Server Daemon with Embedded Live Web Terminal & Inspector.

Run:
    python daemon.py [--port 6667] [--web-port 8080] [--maxline 2048]

Provides:
- Standard RFC 1459/2812 IRC server on port 6667 (compatible with WeeChat, The Lounge, HexChat, Irssi, netcat, etc.)
- IRCv3 Capabilities: draft/stream, msgid, echo-message, draft/message-edit, draft/multiline, batch
- Dual multiplexer:
  * Stream-capable clients see chunks render in place
  * Dumb / stock IRC clients see nothing until stream=end, then 1 clean PRIVMSG
- Built-in Web UI on port 8080:
  * Visual live inspector showing side-by-side:
    1. Stream-capable View (watching tokens/art stream into place live)
    2. Legacy IRC Client View (showing how standard clients wait silently and receive one message)
    3. Live Wire Log (raw IRC protocol frames)
  * Interactive trigger buttons: "Stream LLM Response", "Stream ANSI Art", "Stream Abort"
"""

import argparse
import asyncio
import http.server
import json
import logging
import os
import sys
import threading
import time
import uuid
import socketserver
from typing import Dict, Set, Optional, List
import sqlite3
import zlib
from pathlib import Path

logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(name)s: %(message)s")
logger = logging.getLogger("StreamingIRC")

GLOBAL_EVENT_HISTORY: List[dict] = []
MAX_EVENT_HISTORY = 300

def record_event(kind: str, data: dict):
    entry = {"ts": time.time(), "kind": kind, **data}
    GLOBAL_EVENT_HISTORY.append(entry)
    if len(GLOBAL_EVENT_HISTORY) > MAX_EVENT_HISTORY:
        GLOBAL_EVENT_HISTORY.pop(0)

class ClientSession:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self.reader = reader
        self.writer = writer
        self.nick: str = ""
        self.user: str = ""
        self.real: str = ""
        self.caps: Set[str] = set()
        self.cap_negotiating: bool = False
        self.registered: bool = False
        self.channels: Set[str] = set()

    @property
    def prefix(self) -> str:
        return f"{self.nick}!{self.user or 'user'}@127.0.0.1"

    def send_raw(self, line: str):
        if not self.writer.is_closing():
            self.writer.write((line + "\r\n").encode("utf-8"))

    async def flush(self):
        try:
            await self.writer.drain()
        except Exception:
            pass

class ActiveStream:
    def __init__(self, stream_id: str, msgid: str, sender_nick: str, channel: str, initial_text: str):
        self.stream_id = stream_id
        self.msgid = msgid
        self.sender_nick = sender_nick
        self.channel = channel
        self.accumulated_text = initial_text
        self.last_seq = 1
        self.start_time = time.time()
        self.last_update = time.time()
        self.closed = False
        self.aborted = False

class ActiveCanvasBatch:
    def __init__(self, batch_id: str, stream_id: str, sender_nick: str, channel: str, art_name: str):
        self.batch_id = batch_id
        self.stream_id = stream_id
        self.sender_nick = sender_nick
        self.channel = channel
        self.art_name = art_name
        self.rows: List[str] = []
        self.start_time = time.time()
        self.closed = False
        self.aborted = False

class StreamingIRCd:
    SUPPORTED_CAPS = {
        "draft/stream",
        "draft/stream-canvas",
        "msgid",
        "echo-message",
        "draft/message-edit",
        "draft/multiline",
        "batch"
    }

    def __init__(self, host=None, port=6667, maxline=2048):
        self.host = host  # None binds to all available interfaces (IPv4 0.0.0.0 and IPv6 ::)
        self.port = port
        self.maxline = maxline
        self.clients: Dict[str, ClientSession] = {}
        self.channels: Dict[str, Set[ClientSession]] = {}
        self.active_streams: Dict[str, ActiveStream] = {}
        self.stream_id_to_msgid: Dict[str, str] = {}
        self.server_name = "streaming.irc.local"
        self._server = None

    async def start(self):
        self._server = await asyncio.start_server(self.handle_client, self.host, self.port)
        logger.info(f"=== Streaming IRC Daemon listening on {self.host}:{self.port} (maxline={self.maxline}) ===")
        record_event("server_start", {"port": self.port, "maxline": self.maxline})

    async def stop(self):
        if self._server:
            self._server.close()
            await self._server.wait_closed()

    def parse_tags(self, raw_tags: str) -> Dict[str, str]:
        tags = {}
        for item in raw_tags.split(";"):
            if not item:
                continue
            if "=" in item:
                k, v = item.split("=", 1)
            else:
                k, v = item, "true"
            tags[k.lstrip("+")] = v
        return tags

    def format_tags(self, tags: Dict[str, str]) -> str:
        if not tags:
            return ""
        return "@" + ";".join(f"{k}={v}" if v != "true" else k for k, v in tags.items())

    async def handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        client = ClientSession(reader, writer)
        peer = writer.get_extra_info("peername")
        logger.info(f"New connection from {peer}")

        try:
            while not reader.at_eof():
                line = await reader.readline()
                if not line:
                    break
                raw_str = line.decode("utf-8", errors="replace").rstrip("\r\n")
                if not raw_str:
                    continue
                record_event("wire_in", {"from": client.nick or str(peer), "raw": raw_str})
                await self.dispatch_command(client, raw_str)
        except Exception as e:
            logger.error(f"Error handling client {client.nick or peer}: {e}")
        finally:
            await self.disconnect_client(client)

    async def disconnect_client(self, client: ClientSession):
        logger.info(f"Client disconnected: {client.nick or 'unregistered'}")
        record_event("client_disconnect", {"nick": client.nick})
        for msgid, stream in list(self.active_streams.items()):
            if stream.sender_nick == client.nick and not stream.closed:
                await self.abort_stream(stream, reason="Sender connection dropped")

        for chan in list(client.channels):
            if chan in self.channels:
                self.channels[chan].discard(client)
        if client.nick in self.clients:
            del self.clients[client.nick]

        try:
            client.writer.close()
            await client.writer.wait_closed()
        except Exception:
            pass

    async def dispatch_command(self, client: ClientSession, raw_line: str):
        tags = {}
        line = raw_line
        if line.startswith("@"):
            tag_part, rest = line.split(" ", 1)
            tags = self.parse_tags(tag_part[1:])
            line = rest

        parts = line.split(" ", 1)
        cmd = parts[0].upper()
        arg_str = parts[1] if len(parts) > 1 else ""

        args = []
        if arg_str:
            if " :" in arg_str:
                leading, trailing = arg_str.split(" :", 1)
                args = leading.split() + [trailing]
            elif arg_str.startswith(":"):
                args = [arg_str[1:]]
            else:
                args = arg_str.split()

        if cmd == "CAP":
            await self.handle_cap(client, args)
        elif cmd == "NICK":
            await self.handle_nick(client, args)
        elif cmd == "USER":
            await self.handle_user(client, args)
        elif cmd == "PING":
            client.send_raw(f":{self.server_name} PONG {self.server_name} :{args[0] if args else ''}")
            await client.flush()
        elif cmd == "JOIN":
            await self.handle_join(client, args)
        elif cmd == "PRIVMSG":
            await self.handle_privmsg(client, args, tags)
        elif cmd == "TAGMSG":
            await self.handle_tagmsg(client, args, tags)
        elif cmd == "QUIT":
            await self.disconnect_client(client)

    async def handle_cap(self, client: ClientSession, args):
        sub = args[0].upper() if args else "LS"
        if sub == "LS":
            client.cap_negotiating = True
            cap_list = " ".join(self.SUPPORTED_CAPS)
            client.send_raw(f":{self.server_name} CAP * LS :{cap_list}")
            await client.flush()
        elif sub == "REQ":
            req_caps = set(args[1].split()) if len(args) > 1 else set()
            accepted = []
            for c in req_caps:
                if c in self.SUPPORTED_CAPS:
                    client.caps.add(c)
                    accepted.append(c)
            if "draft/stream" in client.caps and "msgid" not in client.caps:
                client.send_raw(f"FAIL draft/stream msgid_required :draft/stream requires msgid")
                client.caps.discard("draft/stream")
                accepted = [c for c in accepted if c != "draft/stream"]

            client.send_raw(f":{self.server_name} CAP * ACK :{' '.join(accepted)}")
            await client.flush()
        elif sub == "END":
            client.cap_negotiating = False
            self.check_registration(client)

    async def handle_nick(self, client: ClientSession, args):
        if not args:
            return
        nick = args[0]
        client.nick = nick
        self.clients[nick] = client
        self.check_registration(client)

    async def handle_user(self, client: ClientSession, args):
        if len(args) >= 4:
            client.user = args[0]
            client.real = args[3]
        self.check_registration(client)

    def check_registration(self, client: ClientSession):
        if client.nick and client.user and not client.registered and not client.cap_negotiating:
            client.registered = True
            client.send_raw(f":{self.server_name} 001 {client.nick} :Welcome to the Streaming IRC Daemon, {client.nick}")
            client.send_raw(f":{self.server_name} 005 {client.nick} MAXLINE={self.maxline} CHANTYPES=# :are supported by this server")
            record_event("client_registered", {"nick": client.nick, "caps": list(client.caps)})

    async def handle_join(self, client: ClientSession, args):
        if not args:
            return
        chan = args[0]
        if chan not in self.channels:
            self.channels[chan] = set()
        self.channels[chan].add(client)
        client.channels.add(chan)

        join_line = f":{client.prefix} JOIN {chan}"
        for member in self.channels[chan]:
            member.send_raw(join_line)
            await member.flush()

        client.send_raw(f":{self.server_name} 332 {client.nick} {chan} :Streaming IRC testbed channel")
        names = " ".join(m.nick for m in self.channels[chan])
        client.send_raw(f":{self.server_name} 353 {client.nick} = {chan} :{names}")
        client.send_raw(f":{self.server_name} 366 {client.nick} {chan} :End of /NAMES list.")
        await client.flush()
        record_event("client_join", {"nick": client.nick, "channel": chan})

    async def handle_privmsg(self, client: ClientSession, args, tags: Dict[str, str]):
        if len(args) < 2:
            return
        target = args[0]
        text = args[1]

        stream_state = tags.get("draft/stream")
        stream_id = tags.get("draft/stream-id")
        stream_target = tags.get("draft/stream-target")

        # 1. STREAM START
        if stream_state == "start":
            msgid = f"msg_{uuid.uuid4().hex[:12]}"
            effective_stream_id = stream_id or str(uuid.uuid4())
            stream = ActiveStream(effective_stream_id, msgid, client.nick, target, text)
            self.active_streams[msgid] = stream
            self.stream_id_to_msgid[effective_stream_id] = msgid

            out_tags = {
                "msgid": msgid,
                "draft/stream": "start",
                "draft/stream-id": effective_stream_id,
                "draft/stream-seq": "1"
            }
            tag_str = self.format_tags(out_tags)
            wire_line = f"{tag_str} :{client.prefix} PRIVMSG {target} :{text}"

            record_event("stream_start", {
                "msgid": msgid,
                "stream_id": effective_stream_id,
                "sender": client.nick,
                "channel": target,
                "text": text
            })
            await self.broadcast_to_channel(target, wire_line, sender=client, stream_only=True)
            return

        # 2. STREAM CHUNK
        if stream_state == "chunk":
            target_msgid = stream_target or self.stream_id_to_msgid.get(stream_id)
            if not target_msgid or target_msgid not in self.active_streams:
                client.send_raw(f"FAIL draft/stream invalid_target :Active stream not found")
                await client.flush()
                return

            stream = self.active_streams[target_msgid]
            if stream.sender_nick != client.nick:
                client.send_raw(f"FAIL draft/stream forbidden :You do not own this stream")
                await client.flush()
                return

            seq = int(tags.get("draft/stream-seq", stream.last_seq + 1))
            if seq <= stream.last_seq:
                return

            stream.last_seq = seq
            stream.accumulated_text = text
            stream.last_update = time.time()

            edit_msgid = f"edit_{uuid.uuid4().hex[:8]}"
            out_tags = {
                "msgid": edit_msgid,
                "draft/edit": target_msgid,
                "draft/stream": "chunk",
                "draft/stream-id": stream.stream_id,
                "draft/stream-target": target_msgid,
                "draft/stream-seq": str(seq)
            }
            tag_str = self.format_tags(out_tags)
            wire_line = f"{tag_str} :{client.prefix} PRIVMSG {target} :{text}"

            record_event("stream_chunk", {
                "msgid": target_msgid,
                "seq": seq,
                "text": text
            })
            await self.broadcast_to_channel(target, wire_line, sender=client, stream_only=True)
            return

        # 3. STREAM END
        if stream_state == "end":
            target_msgid = stream_target or self.stream_id_to_msgid.get(stream_id)
            if not target_msgid or target_msgid not in self.active_streams:
                pass
            else:
                stream = self.active_streams[target_msgid]
                stream.closed = True
                stream.accumulated_text = text

                # Send final edit to stream receivers
                final_edit_msgid = f"edit_{uuid.uuid4().hex[:8]}"
                stream_tags = {
                    "msgid": final_edit_msgid,
                    "draft/edit": target_msgid,
                    "draft/stream": "end",
                    "draft/stream-id": stream.stream_id,
                    "draft/stream-target": target_msgid
                }
                stream_line = f"{self.format_tags(stream_tags)} :{client.prefix} PRIVMSG {target} :{text}"
                await self.broadcast_to_channel(target, stream_line, sender=client, stream_only=True)

                # Send final to non-stream receivers:
                # If the accumulated text has newlines (e.g. art) and client didn't negotiate draft/multiline,
                # send individual PRIVMSG lines so standard RFC clients don't drop or truncate after the first \n.
                dumb_tags = {"msgid": target_msgid}
                tag_prefix = self.format_tags(dumb_tags)
                if "\n" in text:
                    for subline in text.split("\n"):
                        dumb_line = f"{tag_prefix} :{client.prefix} PRIVMSG {target} :{subline}"
                        await self.broadcast_to_channel(target, dumb_line, sender=client, non_stream_only=True)
                else:
                    dumb_line = f"{tag_prefix} :{client.prefix} PRIVMSG {target} :{text}"
                    await self.broadcast_to_channel(target, dumb_line, sender=client, non_stream_only=True)

                record_event("stream_end", {
                    "msgid": target_msgid,
                    "stream_id": stream.stream_id,
                    "final_text": text
                })

                del self.active_streams[target_msgid]
                if stream.stream_id in self.stream_id_to_msgid:
                    del self.stream_id_to_msgid[stream.stream_id]
                return

        # Normal message
        normal_msgid = f"msg_{uuid.uuid4().hex[:12]}"
        out_tags = {"msgid": normal_msgid}
        tag_str = self.format_tags(out_tags)
        wire_line = f"{tag_str} :{client.prefix} PRIVMSG {target} :{text}"
        record_event("privmsg", {"msgid": normal_msgid, "sender": client.nick, "channel": target, "text": text})
        await self.broadcast_to_channel(target, wire_line, sender=client, stream_only=False)

    async def handle_tagmsg(self, client: ClientSession, args, tags: Dict[str, str]):
        if not args:
            return
        target = args[0]
        if tags.get("draft/stream") == "abort":
            target_msgid = tags.get("draft/stream-target") or self.stream_id_to_msgid.get(tags.get("draft/stream-id"))
            if target_msgid and target_msgid in self.active_streams:
                stream = self.active_streams[target_msgid]
                await self.abort_stream(stream, reason="Sender aborted")

    async def abort_stream(self, stream: ActiveStream, reason: str = "Stream aborted"):
        stream.closed = True
        stream.aborted = True
        out_tags = {
            "draft/stream": "abort",
            "draft/stream-id": stream.stream_id,
            "draft/stream-target": stream.msgid,
            "reason": reason
        }
        tag_str = self.format_tags(out_tags)
        wire_line = f"{tag_str} :{stream.sender_nick}!stream@127.0.0.1 TAGMSG {stream.channel}"

        record_event("stream_abort", {
            "msgid": stream.msgid,
            "stream_id": stream.stream_id,
            "reason": reason
        })
        await self.broadcast_to_channel(stream.channel, wire_line, sender=None, stream_only=True)

        if stream.msgid in self.active_streams:
            del self.active_streams[stream.msgid]
        if stream.stream_id in self.stream_id_to_msgid:
            del self.stream_id_to_msgid[stream.stream_id]

    async def broadcast_to_channel(self, channel: str, line: str, sender: Optional[ClientSession], stream_only: bool = False, non_stream_only: bool = False):
        if channel not in self.channels:
            return
        for member in self.channels[channel]:
            is_sender = (member == sender)
            if is_sender and "echo-message" not in member.caps:
                continue

            has_stream_cap = "draft/stream" in member.caps
            if stream_only and not has_stream_cap:
                continue
            if non_stream_only and has_stream_cap:
                continue

            record_event("wire_out", {"to": member.nick, "raw": line})
            member.send_raw(line)
            await member.flush()


# --- Embedded Web Live-Inspector ---

HTML_DASHBOARD = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Streaming IRC Live Inspector</title>
<style>
  :root {
    --bg: #0f111a;
    --panel-bg: #181a24;
    --border: #282b3c;
    --text: #c8d3f5;
    --accent: #82aaff;
    --green: #c3e88d;
    --yellow: #ffc777;
    --red: #ff757f;
    --mono: "Cascadia Code", "Fira Code", Consolas, monospace;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    background: var(--bg);
    color: var(--text);
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    padding: 16px;
    height: 100vh;
    display: flex;
    flex-direction: column;
    gap: 16px;
  }
  header {
    display: flex;
    justify-content: space-between;
    align-items: center;
    border-bottom: 1px solid var(--border);
    padding-bottom: 12px;
  }
  h1 { font-size: 1.25rem; font-weight: 600; color: #fff; }
  .badge { background: #22293d; color: var(--accent); padding: 4px 10px; border-radius: 4px; font-size: 0.8rem; font-family: var(--mono); }
  .controls { display: flex; gap: 8px; }
  button {
    background: #202436;
    color: #fff;
    border: 1px solid var(--border);
    padding: 6px 14px;
    border-radius: 6px;
    cursor: pointer;
    font-size: 0.85rem;
    font-weight: 500;
    transition: 0.15s;
  }
  button:hover { background: var(--accent); color: #000; }
  .grid {
    display: grid;
    grid-template-columns: 1fr 1fr;
    grid-template-rows: 1fr 180px;
    gap: 16px;
    flex: 1;
    min-height: 0;
  }
  .card {
    background: var(--panel-bg);
    border: 1px solid var(--border);
    border-radius: 8px;
    display: flex;
    flex-direction: column;
    overflow: hidden;
  }
  .card-header {
    padding: 10px 14px;
    background: #141620;
    font-size: 0.85rem;
    font-weight: bold;
    display: flex;
    justify-content: space-between;
    border-bottom: 1px solid var(--border);
  }
  .card-body {
    padding: 14px;
    flex: 1;
    overflow-y: auto;
    font-family: var(--mono);
    font-size: 0.85rem;
    line-height: 1.5;
  }
  .wire-card {
    grid-column: 1 / -1;
  }
  .bubble {
    background: #202436;
    border-left: 3px solid var(--accent);
    padding: 8px 12px;
    margin-bottom: 8px;
    border-radius: 4px;
    white-space: pre-wrap;
    word-break: break-word;
  }
  .streaming-cursor {
    display: inline-block;
    width: 8px;
    height: 15px;
    background: var(--accent);
    animation: blink 0.8s infinite;
    vertical-align: middle;
    margin-left: 4px;
  }
  @keyframes blink { 0%, 100% { opacity: 1; } 50% { opacity: 0; } }
  .wire-entry { font-size: 0.78rem; margin-bottom: 4px; color: #828bb8; }
  .wire-entry .wire-tag { color: var(--yellow); }
  .wire-entry .wire-cmd { color: var(--green); font-weight: bold; }
</style>
</head>
<body>
  <header>
    <div>
      <h1>Streaming IRC Protocol v0.1 Inspector</h1>
      <span style="font-size: 0.8rem; color: #676e95;">IRC Port: <strong>6667</strong> | Protocol: <strong>draft/stream (Profile A)</strong></span>
    </div>
    <div class="controls">
      <button onclick="triggerAction('stream_llm')">Stream LLM</button>
      <button onclick="triggerAction('stream_art')">Stream ANSI Art</button>
      <button onclick="triggerAction('stream_abort')">Stream Abort</button>
      <button onclick="triggerAction('clear')">Clear Logs</button>
    </div>
  </header>

  <div class="grid">
    <div class="card">
      <div class="card-header">
        <span>Stream-Capable Client (draft/stream + msgid)</span>
        <span class="badge" style="color: var(--green);">Real-time In-Place Updates</span>
      </div>
      <div class="card-body" id="stream-client-box">
        <div style="color: #545c7e;">Waiting for active streams...</div>
      </div>
    </div>

    <div class="card">
      <div class="card-header">
        <span>Legacy IRC Client (Stock 512, No Stream Cap)</span>
        <span class="badge" style="color: var(--yellow);">Silent During Stream -> 1 Final Msg</span>
      </div>
      <div class="card-body" id="dumb-client-box">
        <div style="color: #545c7e;">Waiting for completed streams...</div>
      </div>
    </div>

    <div class="card wire-card">
      <div class="card-header">
        <span>Raw IRC Wire Trace</span>
        <span class="badge">Live Socket Frames</span>
      </div>
      <div class="card-body" id="wire-box"></div>
    </div>
  </div>

  <script>
    let streamBuffers = {};
    let dumbMessages = [];

    async function triggerAction(action) {
      await fetch('/api/' + action, { method: 'POST' });
    }

    async function poll() {
      try {
        const res = await fetch('/api/events');
        const data = await res.json();
        render(data);
      } catch (e) {}
      setTimeout(poll, 250);
    }

    function render(events) {
      const wireBox = document.getElementById('wire-box');
      wireBox.innerHTML = '';
      
      let streamClientHtml = '';
      let dumbClientHtml = '';

      for (const ev of events) {
        if (ev.kind === 'wire_in' || ev.kind === 'wire_out') {
          const div = document.createElement('div');
          div.className = 'wire-entry';
          div.innerText = (ev.kind === 'wire_in' ? '>>> ' : '<<< ') + ev.raw;
          wireBox.appendChild(div);
        }
        if (ev.kind === 'stream_start') {
          streamBuffers[ev.msgid] = { text: ev.text, state: 'streaming', nick: ev.sender };
        } else if (ev.kind === 'stream_chunk') {
          if (streamBuffers[ev.msgid]) {
            streamBuffers[ev.msgid].text = ev.text;
          }
        } else if (ev.kind === 'stream_end') {
          if (streamBuffers[ev.msgid]) {
            streamBuffers[ev.msgid].text = ev.final_text;
            streamBuffers[ev.msgid].state = 'ended';
          }
          if (!dumbMessages.some(m => m.msgid === ev.msgid)) {
            dumbMessages.push({ msgid: ev.msgid, text: ev.final_text, nick: streamBuffers[ev.msgid]?.nick || 'streamer' });
          }
        } else if (ev.kind === 'stream_abort') {
          if (streamBuffers[ev.msgid]) {
            streamBuffers[ev.msgid].state = 'aborted';
          }
        }
      }

      // Render Stream View
      const streamKeys = Object.keys(streamBuffers);
      if (streamKeys.length === 0) {
        streamClientHtml = '<div style="color: #545c7e;">Waiting for streams...</div>';
      } else {
        for (const id of streamKeys) {
          const s = streamBuffers[id];
          const isStreaming = s.state === 'streaming';
          const isAborted = s.state === 'aborted';
          const statusText = isStreaming ? '<span style="color:var(--yellow)">[streaming...]</span>' : (isAborted ? '<span style="color:var(--red)">[aborted]</span>' : '<span style="color:var(--green)">[final]</span>');
          streamClientHtml += `<div class="bubble"><strong>&lt;${s.nick}&gt;</strong> ${statusText}<br>${s.text}${isStreaming ? '<span class="streaming-cursor"></span>' : ''}</div>`;
        }
      }
      document.getElementById('stream-client-box').innerHTML = streamClientHtml;

      // Render Dumb View
      if (dumbMessages.length === 0) {
        dumbClientHtml = '<div style="color: #545c7e;">No final messages received yet (holding intermediate chunks).</div>';
      } else {
        for (const m of dumbMessages) {
          dumbClientHtml += `<div class="bubble" style="border-left-color: var(--yellow);"><strong>&lt;${m.nick}&gt;</strong><br>${m.text}</div>`;
        }
      }
      document.getElementById('dumb-client-box').innerHTML = dumbClientHtml;

      wireBox.scrollTop = wireBox.scrollHeight;
    }

    poll();
  </script>
</body>
</html>
"""

class WebInspectorHandler(http.server.BaseHTTPRequestHandler):
    irc_daemon = None

    def log_message(self, format, *args):
        pass # Silence standard HTTP access logs

    def do_GET(self):
        if self.path == "/" or self.path == "/index.html":
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(HTML_DASHBOARD.encode("utf-8"))
        elif self.path == "/api/events":
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(GLOBAL_EVENT_HISTORY).encode("utf-8"))
        else:
            self.send_response(404)
            self.end_headers()

    def do_POST(self):
        try:
            if self.path == "/api/stream_llm":
                logger.info("POST /api/stream_llm received")
                asyncio.run_coroutine_threadsafe(simulate_llm_stream(self.irc_daemon), self.irc_daemon.loop)
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'{"status":"ok"}')
            elif self.path == "/api/stream_art":
                logger.info("POST /api/stream_art received")
                asyncio.run_coroutine_threadsafe(simulate_art_stream(self.irc_daemon), self.irc_daemon.loop)
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'{"status":"ok"}')
            elif self.path == "/api/stream_abort":
                logger.info("POST /api/stream_abort received")
                asyncio.run_coroutine_threadsafe(simulate_abort_stream(self.irc_daemon), self.irc_daemon.loop)
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'{"status":"ok"}')
            elif self.path == "/api/clear":
                GLOBAL_EVENT_HISTORY.clear()
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'{"status":"ok"}')
            else:
                self.send_response(404)
                self.end_headers()
        except Exception as e:
            logger.error(f"Error handling POST {self.path}: {e}")
            self.send_response(500)
            self.end_headers()

# --- Interactive Simulations for Web/CLI ---

import urllib.request

def _load_env_file():
    env_file = Path(__file__).resolve().parent / ".env"
    if env_file.exists():
        try:
            with open(env_file, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line and not line.startswith("#") and "=" in line:
                        k, v = line.split("=", 1)
                        os.environ.setdefault(k.strip(), v.strip().strip("'\""))
        except Exception:
            pass

_load_env_file()
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "")

# ---------------------------------------------------------------------------
# model negotiation (no hardcoded model names)
#
# standing rule: never pin a model name in code. ask the provider what
# exists (GET /v1beta/models), filter to models that can actually do this
# job, and pick deterministically. an env var may pin a model explicitly;
# that is the operator's choice, not a code default.
#
# pricing limitation, stated plainly: gemini's models-list endpoint does
# NOT advertise pricing, and no provider-advertised pricing source exists
# to consult at runtime. so "cheapest" cannot be read off the wire. the
# deterministic proxy used here is capability floor + smallest sufficient
# advertised inputTokenLimit (then model id, for stability). that is a
# proxy, not a price guarantee: if a specific tier's cost or quality
# matters, pin it via the env var.
#
# filters are capability filters, not model pins:
# - name must be in the gemini family (call sites use gemini-specific
#   features: system_instruction, inline audio, json schema) — this also
#   drops agent/music/other-family entries from the list.
# - supportedGenerationMethods must contain generateContent. note:
#   streamGenerateContent is not advertised by the list endpoint at all
#   (verified against the live list, dec 11 2026), so streaming callers
#   cannot filter on it; they keep their non-streaming fallback instead.
# - non-chat modalities are excluded by name markers (image/tts/etc.):
#   those models advertise generateContent but cannot hold a chat.
# - "-latest" aliases are excluded: they are moving duplicates of pinned
#   entries, and a negotiated pick should name what actually ran.
# - advertised input/output token limits must clear the call site's floor.
#
# a listed model is not always callable (retired-for-new-users models can
# stay listed and 404 on generateContent), so negotiation returns a ranked
# list and callers fall through it on failure rather than trusting [0].
_NON_CHAT_MARKERS = (
    "embedding", "embed", "image", "imagen", "nano-banana", "veo",
    "tts", "speech", "transcribe", "lyria", "robotics", "computer-use",
    "deep-research", "antigravity", "aqa", "omni",
)


def rank_gemini_models(models, min_input_tokens=0, min_output_tokens=0):
    """Rank advertised models for a chat/generateContent job, best first.

    ``models`` is the ``models`` array from GET /v1beta/models. Returns
    model ids (no ``models/`` prefix) that clear the capability floor,
    ordered by smallest sufficient inputTokenLimit, then model id.
    See the pricing-limitation note above: this ordering is the
    deterministic cheapest-tier proxy, not an advertised price.
    """
    ranked = []
    for entry in models or []:
        name = entry.get("name") or ""
        model_id = name[len("models/"):] if name.startswith("models/") else name
        if not model_id.startswith("gemini-"):
            continue
        if model_id.endswith("-latest"):
            continue
        if any(marker in model_id for marker in _NON_CHAT_MARKERS):
            continue
        methods = entry.get("supportedGenerationMethods") or []
        if "generateContent" not in methods:
            continue
        input_limit = entry.get("inputTokenLimit") or 0
        output_limit = entry.get("outputTokenLimit") or 0
        if input_limit < min_input_tokens or output_limit < min_output_tokens:
            continue
        ranked.append((input_limit, model_id))
    ranked.sort()
    return [model_id for _, model_id in ranked]


def fetch_gemini_models(api_key, timeout=15):
    """Fetch the provider's current model list (paginated). Raises on failure."""
    models = []
    page_token = ""
    while True:
        url = (
            "https://generativelanguage.googleapis.com/v1beta/models"
            f"?pageSize=1000&key={api_key}"
        )
        if page_token:
            url += f"&pageToken={page_token}"
        req = urllib.request.Request(url, headers={"Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        models.extend(data.get("models") or [])
        page_token = data.get("nextPageToken") or ""
        if not page_token:
            return models


_MODEL_CACHE = {"models": None, "fetched_at": 0.0}
_MODEL_CACHE_TTL = 3600  # seconds; long-lived processes re-negotiate hourly


def negotiated_models(api_key, pins=(), min_input_tokens=0,
                      min_output_tokens=0, limit=4):
    """Ordered models to try: explicit env pins first, then negotiated.

    Pins are operator choices and always win. Without pins, the ranked
    negotiated list is used (cached for an hour in long-lived processes).
    Raises if negotiation fails and no pin exists — failing clearly beats
    silently falling back to a hardcoded name that may be retired.
    """
    ordered = [p for p in pins if p]
    try:
        now = time.time()
        if (_MODEL_CACHE["models"] is None
                or now - _MODEL_CACHE["fetched_at"] > _MODEL_CACHE_TTL):
            _MODEL_CACHE["models"] = fetch_gemini_models(api_key)
            _MODEL_CACHE["fetched_at"] = now
        for model_id in rank_gemini_models(
                _MODEL_CACHE["models"], min_input_tokens, min_output_tokens):
            if model_id not in ordered:
                ordered.append(model_id)
            if len(ordered) >= max(limit, len([p for p in pins if p])):
                break
    except Exception:
        if not ordered:
            raise
    if not ordered:
        raise RuntimeError(
            "model negotiation found no advertised gemini chat model "
            f"clearing the floor (input>={min_input_tokens}, "
            f"output>={min_output_tokens}); pin one via env to override")
    return ordered


def query_gemini_stream(prompt: str):
    """
    Generator that queries a negotiated Gemini model with SSE streaming.
    Yields text chunks directly from Google AI Studio.

    The model is negotiated from the provider's current list (env
    GEMINI_MODEL pins explicitly); ranked fallbacks are tried when a
    listed model turns out not to be callable. Negotiation failure is
    yielded as an error chunk, never papered over with a hardcoded name.
    """
    try:
        model_list = negotiated_models(
            GEMINI_API_KEY,
            pins=(os.environ.get("GEMINI_MODEL", ""),),
            min_input_tokens=32768, min_output_tokens=1024)
    except Exception as e:
        logger.error(f"Gemini model negotiation failed: {e}")
        yield f" [Error negotiating a live model: {e}]"
        return
    last_err = None
    for model in model_list:
        try:
            yield from _stream_from_model(model, prompt)
            return
        except Exception as e:
            last_err = e
            logger.error(f"Gemini stream failed on {model}: {e}")
    yield f" [Error fetching live tokens: {last_err}]"


def _stream_from_model(model: str, prompt: str):
    """Yield SSE text chunks from one model; raise if it produces none."""
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:streamGenerateContent?alt=sse&key={GEMINI_API_KEY}"
    payload = json.dumps({"contents": [{"parts": [{"text": prompt}]}]}).encode("utf-8")
    req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"}, method="POST")
    produced = False
    res = urllib.request.urlopen(req, timeout=15)
    for raw_line in res:
        if raw_line.startswith(b"data: "):
            chunk_data = json.loads(raw_line[6:].decode("utf-8", errors="replace"))
            candidates = chunk_data.get("candidates", [])
            if candidates:
                parts = candidates[0].get("content", {}).get("parts", [])
                if parts and "text" in parts[0]:
                    produced = True
                    yield parts[0]["text"]
    if not produced:
        raise RuntimeError(f"stream from {model} produced no text")

async def simulate_llm_stream(daemon: StreamingIRCd, channel="#test"):
    stream_id = str(uuid.uuid4())
    msgid = f"msg_{uuid.uuid4().hex[:12]}"
    stream = ActiveStream(stream_id, msgid, "Gemini", channel, "")
    daemon.active_streams[msgid] = stream
    daemon.stream_id_to_msgid[stream_id] = msgid

    logger.info("Starting Live Gemini stream in 1.5s...")
    await asyncio.sleep(1.5)

    prompt = (
        "write a brief gritty cyberpunk / scene hacker vignette in strictly all-lowercase typography. "
        "the vibe must be authentic late-night underground terminal aesthetic with sprinkled 1337speak, "
        "centered around hacking an irc daemon, running custom ruby cinch bot scripts, hooking into weechat "
        "with raw python modifiers, and hotwiring local llm inference to stream tokens directly into the buffer. "
        "keep it under 4 punchy sentences, raw and stylish, pure scene energy, no explanations, no caps."
    )
    logger.info(f"Querying negotiated Gemini model: {prompt}")

    # Run blocking HTTP SSE stream in an executor thread
    loop = asyncio.get_event_loop()
    accumulated = ""
    seq = 1

    def fetch_chunks():
        return list(query_gemini_stream(prompt))

    raw_chunks = await loop.run_in_executor(None, fetch_chunks)
    full_text = "".join(raw_chunks).replace("\r", "").replace("\n", " ")
    if not full_text.strip():
        full_text = "acid-rain on the fire escape as we hotwire raw tokens directly into weechat at 900 bauds."

    import random

    # Open with first character
    accumulated = full_text[0] if full_text else "a"
    out_tags = {"msgid": msgid, "draft/stream": "start", "draft/stream-id": stream_id, "draft/stream-seq": "1"}
    line = f"{daemon.format_tags(out_tags)} :Gemini!ai@127.0.0.1 PRIVMSG {channel} :{accumulated}"
    record_event("stream_start", {"msgid": msgid, "stream_id": stream_id, "sender": "Gemini", "channel": channel, "text": accumulated})
    await daemon.broadcast_to_channel(channel, line, sender=None, stream_only=True)
    await asyncio.sleep(0.05)

    # Stream character-by-character with realistic human typing cadence and organic jitter
    for char in full_text[1:]:
        accumulated += char
        seq += 1
        stream.last_seq = seq
        stream.accumulated_text = accumulated
        edit_tags = {
            "msgid": f"edit_{uuid.uuid4().hex[:8]}",
            "draft/edit": msgid,
            "draft/stream": "chunk",
            "draft/stream-id": stream_id,
            "draft/stream-target": msgid,
            "draft/stream-seq": str(seq)
        }
        line = f"{daemon.format_tags(edit_tags)} :Gemini!ai@127.0.0.1 PRIVMSG {channel} :{accumulated}"
        record_event("stream_chunk", {"msgid": msgid, "seq": seq, "text": accumulated})
        await daemon.broadcast_to_channel(channel, line, sender=None, stream_only=True)

        # Human typing cadence with realistic jitter:
        # - Fast keystroke bursts: 20-45ms
        # - Spaces / word transitions: 60-110ms
        # - Punctuation pauses (periods, commas): 180-320ms
        if char in ".!?":
            jitter = random.uniform(0.18, 0.32)
        elif char == ",":
            jitter = random.uniform(0.09, 0.16)
        elif char == " ":
            jitter = random.uniform(0.045, 0.085)
        else:
            jitter = random.uniform(0.018, 0.042)

        await asyncio.sleep(jitter)

    # End
    final_tags = {
        "msgid": f"edit_{uuid.uuid4().hex[:8]}",
        "draft/edit": msgid,
        "draft/stream": "end",
        "draft/stream-id": stream_id,
        "draft/stream-target": msgid
    }
    line = f"{daemon.format_tags(final_tags)} :Gemini!ai@127.0.0.1 PRIVMSG {channel} :{accumulated}"
    await daemon.broadcast_to_channel(channel, line, sender=None, stream_only=True)

    # Dumb receiver final
    dumb_tags = {"msgid": msgid}
    dumb_line = f"{daemon.format_tags(dumb_tags)} :Gemini!ai@127.0.0.1 PRIVMSG {channel} :{accumulated}"
    await daemon.broadcast_to_channel(channel, dumb_line, sender=None, non_stream_only=True)

    record_event("stream_end", {"msgid": msgid, "stream_id": stream_id, "final_text": accumulated})
    if msgid in daemon.active_streams:
        del daemon.active_streams[msgid]
    if stream_id in daemon.stream_id_to_msgid:
        del daemon.stream_id_to_msgid[stream_id]

def get_random_art_from_db(max_lines=32):
    """
    Pulls a random ANSI/ASCII piece from extendobot's SQLite database.
    Runs fast query using LIMIT 1 without locking cursor.
    """
    possible_paths = [
        Path(__file__).resolve().parent.parent / "extendobot" / "etc" / "art.sqlite3",
        Path("/mnt/g/My Drive/RAG/The Living Wiki/agent-projects/NEWPC/extendobot/etc/art.sqlite3"),
        Path("G:/My Drive/RAG/The Living Wiki/agent-projects/NEWPC/extendobot/etc/art.sqlite3")
    ]
    db_file = None
    for p in possible_paths:
        try:
            if p.exists():
                db_file = p
                break
        except Exception:
            pass

    if not db_file:
        logger.warning("art.sqlite3 not found, using fallback procedural art.")
        return None, None

    try:
        # Use URI read-only mode to prevent any sqlite locks
        conn = sqlite3.connect(f"file:{db_file}?mode=ro", uri=True)
        cursor = conn.cursor()
        cursor.execute("SELECT max(rowid) FROM art")
        max_rowid = cursor.fetchone()[0] or 1000

        import random
        for _ in range(30):
            rand_id = random.randint(1, max_rowid)
            cursor.execute("SELECT a.name, b.content FROM art a JOIN blobs b ON a.blob_id = b.blob_id WHERE a.rowid >= ? LIMIT 1", (rand_id,))
            row = cursor.fetchone()
            if not row:
                continue
            name, compressed = row
            try:
                raw_bytes = zlib.decompress(compressed)
                text = raw_bytes.decode("utf-8", errors="replace")
                lines = [line.rstrip("\r") for line in text.split("\n")]
                while lines and not lines[-1].strip():
                    lines.pop()
                if 2 <= len(lines) <= max_lines:
                    conn.close()
                    return name, lines
            except Exception:
                continue
        conn.close()
    except Exception as e:
        logger.error(f"Error querying art.sqlite3: {e}")
    return None, None

async def simulate_art_stream(daemon: StreamingIRCd, channel="#test"):
    """
    Streams multi-line ANSI/ASCII art from extendobot/etc/art.sqlite3!
    Draws line-by-line using streaming protocol.
    """
    logger.info("Starting ANSI Art stream in 2.0s (giving you time to focus WeeChat)...")
    await asyncio.sleep(2.0)

    try:
        name, lines = get_random_art_from_db(max_lines=32)
    except Exception as e:
        logger.error(f"Error fetching art: {e}")
        name, lines = None, None

    if not lines:
        name = "builtin-spectrum"
        lines = [
            "\x0304████\x0309████\x0312████\x0308████\x0306████\x0313████\x0311████\x0300 [ Spectrum Palette ]",
            "\x0304▓▓▓▓\x0309▓▓▓▓\x0312▓▓▓▓\x0308▓▓▓▓\x0306▓▓▓▓\x0313▓▓▓▓\x0311▓▓▓▓\x0300 [ Dither Gradients ]",
            "\x0304▒▒▒▒\x0309▒▒▒▒\x0312▒▒▒▒\x0308▒▒▒▒\x0306▒▒▒▒\x0313▒▒▒▒\x0311▒▒▒▒\x0300 [ Canvas Fill     ]"
        ]

    # Canvas Batch Streaming per Spec v0.2
    batch_id = f"b_{uuid.uuid4().hex[:8]}"
    stream_id = str(uuid.uuid4())
    logger.info(f"Opening canvas batch '{batch_id}' for piece '{name}' ({len(lines)} lines)...")

    # Announce START banner to the channel
    start_banner = f":ArtBot!bot@127.0.0.1 PRIVMSG {channel} :\x0304,01 [ >>> NOW STREAMING ART: \x02{name}\x02 ({len(lines)} lines) <<< ] \x0f"
    await daemon.broadcast_to_channel(channel, start_banner, sender=None, stream_only=False)
    await asyncio.sleep(0.3)

    # 1. Open BATCH draft/stream-canvas
    batch_open = f"@draft/stream=start;draft/stream-id={stream_id} :ArtBot!bot@127.0.0.1 BATCH +{batch_id} draft/stream-canvas {channel} :{name}"
    record_event("stream_canvas_open", {"batch_id": batch_id, "stream_id": stream_id, "name": name, "rows": len(lines)})
    # Emit batch open to stream receivers; dumb receivers see NOTHING yet
    await daemon.broadcast_to_channel(channel, batch_open, sender=None, stream_only=True)
    await asyncio.sleep(0.1)

    # 2. Progressively stream each canvas row
    for row_idx, line_content in enumerate(lines, start=1):
        clean_line = line_content.rstrip("\r\n")
        if not clean_line.strip():
            clean_line = " "

        row_wire = f"@batch={batch_id};draft/stream-row={row_idx} :ArtBot!bot@127.0.0.1 PRIVMSG {channel} :{clean_line}"
        record_event("stream_canvas_row", {"batch_id": batch_id, "row": row_idx, "text": clean_line})
        # Stream receivers get row IMMEDIATELY (raster effect)
        await daemon.broadcast_to_channel(channel, row_wire, sender=None, stream_only=True)
        await asyncio.sleep(0.08) # BBS raster speed

    # 3. Close BATCH draft/stream-canvas
    batch_close = f"@draft/stream=end;draft/stream-id={stream_id} :ArtBot!bot@127.0.0.1 BATCH -{batch_id}"
    record_event("stream_canvas_close", {"batch_id": batch_id, "name": name})
    await daemon.broadcast_to_channel(channel, batch_close, sender=None, stream_only=True)

    # Announce END banner to the channel
    end_banner = f":ArtBot!bot@127.0.0.1 PRIVMSG {channel} :\x0303,01 [ >>> STREAM COMPLETE: \x02{name}\x02 ({len(lines)} lines rendered) <<< ] \x0f"
    await daemon.broadcast_to_channel(channel, end_banner, sender=None, stream_only=False)

    # 4. Clean atomic delivery to legacy/dumb receivers
    # Send a clean announcement and flush all lines atomically so chat never interleaves mid-art
    legacy_header = f":ArtBot!bot@127.0.0.1 PRIVMSG {channel} :\x0304[Art: \x02{name}\x02 ({len(lines)} lines)]\x0f"
    await daemon.broadcast_to_channel(channel, legacy_header, sender=None, non_stream_only=True)
    for line_content in lines:
        clean_line = line_content.rstrip("\r\n") or " "
        dumb_line = f":ArtBot!bot@127.0.0.1 PRIVMSG {channel} :{clean_line}"
        await daemon.broadcast_to_channel(channel, dumb_line, sender=None, non_stream_only=True)

async def simulate_abort_stream(daemon: StreamingIRCd, channel="#test"):
    stream_id = str(uuid.uuid4())
    msgid = f"msg_{uuid.uuid4().hex[:12]}"
    stream = ActiveStream(stream_id, msgid, "FailBot", channel, "Starting calculation...")
    daemon.active_streams[msgid] = stream
    daemon.stream_id_to_msgid[stream_id] = msgid

    record_event("stream_start", {"msgid": msgid, "stream_id": stream_id, "sender": "FailBot", "channel": channel, "text": "Starting calculation..."})
    await daemon.broadcast_to_channel(channel, f"@msgid={msgid};draft/stream=start;draft/stream-id={stream_id} :FailBot!bot@127.0.0.1 PRIVMSG {channel} :Starting calculation...", sender=None, stream_only=True)
    await asyncio.sleep(0.15)

    record_event("stream_chunk", {"msgid": msgid, "seq": 2, "text": "Partial computation completed, but error occurred..."})
    await daemon.broadcast_to_channel(channel, f"@draft/edit={msgid};draft/stream=chunk;draft/stream-id={stream_id};draft/stream-seq=2 :FailBot!bot@127.0.0.1 PRIVMSG {channel} :Partial computation completed, but error occurred...", sender=None, stream_only=True)
    await asyncio.sleep(0.15)

    await daemon.abort_stream(stream, reason="Computation error / Abort triggered")


class ReusableTCPServer(socketserver.TCPServer):
    allow_reuse_address = True

def start_web_server(daemon, web_port=8080):
    WebInspectorHandler.irc_daemon = daemon
    server = ReusableTCPServer(("0.0.0.0", web_port), WebInspectorHandler)
    logger.info(f"=== Web Inspector UI available at http://localhost:{web_port} ===")
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    return server

def main():
    parser = argparse.ArgumentParser(description="Streaming IRC Daemon with Live Web Inspector")
    parser.add_argument("--host", default=None, help="IRC host (default: all interfaces including IPv4 and IPv6)")
    parser.add_argument("--port", type=int, default=6667, help="IRC port (default: 6667)")
    parser.add_argument("--web-port", type=int, default=8080, help="Web Inspector port (default: 8080)")
    parser.add_argument("--maxline", type=int, default=2048, help="Max line length (default: 2048)")
    args = parser.parse_args()

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    daemon = StreamingIRCd(host=args.host, port=args.port, maxline=args.maxline)
    daemon.loop = loop

    start_web_server(daemon, web_port=args.web_port)

    try:
        loop.run_until_complete(daemon.start())
        print(f"\n==================================================================")
        print(f" STREAMING IRC REFERENCE DAEMON READY")
        print(f" - IRC Server:     irc://127.0.0.1:{args.port} (maxline={args.maxline})")
        print(f" - Web Inspector:  http://localhost:{args.web_port}")
        print(f"==================================================================\n")
        loop.run_forever()
    except KeyboardInterrupt:
        logger.info("Shutting down...")
        loop.run_until_complete(daemon.stop())

if __name__ == "__main__":
    main()
