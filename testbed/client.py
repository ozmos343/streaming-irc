"""
IRC Streaming Client Test Suite
Implements:
1. StreamReceiver (negotiates draft/stream, replaces messages in place via msgid/draft/edit)
2. DumbReceiver (no draft/stream, expects strictly 1 PRIVMSG at the end)
3. LLMStreamSender (simulates token/word streaming with throttled chunking)
4. ArtStreamSender (simulates ANSI line-by-line drawing)
"""

import asyncio
import time
import uuid
from typing import Dict, List, Optional

class TestIRCClient:
    def __init__(self, nick: str, req_caps: List[str]):
        self.nick = nick
        self.req_caps = req_caps
        self.reader: Optional[asyncio.StreamReader] = None
        self.writer: Optional[asyncio.StreamWriter] = None
        self.received_messages: List[dict] = []
        self.active_buffer: Dict[str, str] = {} # msgid -> live text
        self.stream_states: Dict[str, str] = {} # msgid -> "streaming" | "ended" | "aborted"
        self._running = False

    async def connect(self, host="127.0.0.1", port=6667):
        self.reader, self.writer = await asyncio.open_connection(host, port)
        self._running = True
        asyncio.create_task(self._listen_loop())

        # Handshake
        if self.req_caps:
            await self.send(f"CAP REQ :{' '.join(self.req_caps)}")
        await self.send(f"NICK {self.nick}")
        await self.send(f"USER {self.nick} 0 * :{self.nick}")
        if self.req_caps:
            await self.send("CAP END")

    async def send(self, line: str):
        if self.writer and not self.writer.is_closing():
            self.writer.write((line + "\r\n").encode("utf-8"))
            await self.writer.drain()

    async def join(self, channel: str):
        await self.send(f"JOIN {channel}")

    async def _listen_loop(self):
        while self._running and self.reader:
            line = await self.reader.readline()
            if not line:
                break
            raw_str = line.decode("utf-8", errors="replace").rstrip("\r\n")
            self._handle_incoming(raw_str)

    def _handle_incoming(self, raw_str: str):
        tags = {}
        line = raw_str
        if line.startswith("@"):
            tag_part, rest = line.split(" ", 1)
            for item in tag_part[1:].split(";"):
                if "=" in item:
                    k, v = item.split("=", 1)
                    tags[k] = v
                else:
                    tags[item] = "true"
            line = rest

        parts = line.split(" ", 2)
        if len(parts) >= 2 and parts[0] == "PING":
            asyncio.create_task(self.send(f"PONG {parts[1]}"))
            return

        sender = parts[0][1:] if parts[0].startswith(":") else ""
        cmd = parts[1] if len(parts) > 1 else ""
        trailing = ""
        if len(parts) > 2:
            rem = parts[2]
            if " :" in rem:
                _, trailing = rem.split(" :", 1)
            elif rem.startswith(":"):
                trailing = rem[1:]
            else:
                trailing = rem

        msg_info = {
            "raw": raw_str,
            "tags": tags,
            "sender": sender,
            "cmd": cmd,
            "text": trailing,
            "ts": time.time()
        }
        self.received_messages.append(msg_info)

        msgid = tags.get("msgid")
        target_id = tags.get("draft/stream-target") or tags.get("draft/edit") or msgid
        stream_tag = tags.get("draft/stream")

        if stream_tag == "start":
            self.active_buffer[msgid] = trailing
            self.stream_states[msgid] = "streaming"
        elif stream_tag == "chunk":
            if target_id:
                self.active_buffer[target_id] = trailing
        elif stream_tag == "end":
            if target_id:
                self.active_buffer[target_id] = trailing
                self.stream_states[target_id] = "ended"
        elif stream_tag == "abort":
            if target_id:
                self.stream_states[target_id] = "aborted"
        elif cmd == "PRIVMSG" and not stream_tag:
            # Normal or dumb-client final delivery
            if msgid:
                self.active_buffer[msgid] = trailing
                self.stream_states[msgid] = "final"

    async def close(self):
        self._running = False
        if self.writer:
            self.writer.close()
            await self.writer.wait_closed()
