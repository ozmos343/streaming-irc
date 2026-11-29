"""
Streaming IRC Reference Server (Profile A + draft/stream + draft/message-edit)
Implements:
- CAP LS / REQ / ACK for draft/stream, msgid, echo-message, draft/message-edit, draft/multiline
- Stream lifecycle:
  * start: Client sends @draft/stream=start;draft/stream-id=<uuid> PRIVMSG #chan :<chunk>
  * chunk: Client sends @draft/stream=chunk;draft/stream-seq=<N>;draft/stream-target=<msgid> PRIVMSG #chan :<accumulated>
  * end:   Client sends @draft/stream=end;draft/stream-target=<msgid> PRIVMSG #chan :<final>
  * abort: Client sends @draft/stream=abort;draft/stream-target=<msgid> TAGMSG #chan
- Server multiplexing:
  * Stream-capable receivers receive real-time edits in place.
  * Dumb (non-stream) receivers receive NOTHING during streaming, and exactly ONE final PRIVMSG at stream=end.
  * On abort: Stream receivers get an abort TAGMSG; dumb receivers get nothing.
"""

import asyncio
import logging
import time
import uuid
from typing import Dict, Set, Optional

logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(levelname)s: %(message)s")
logger = logging.getLogger("StreamingIRCd")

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

class StreamingIRCd:
    SUPPORTED_CAPS = {
        "draft/stream",
        "msgid",
        "echo-message",
        "draft/message-edit",
        "draft/multiline",
        "batch"
    }

    def __init__(self, host="127.0.0.1", port=6667, maxline=2048):
        self.host = host
        self.port = port
        self.maxline = maxline
        self.clients: Dict[str, ClientSession] = {} # nick -> session
        self.channels: Dict[str, Set[ClientSession]] = {} # chan -> sessions
        self.active_streams: Dict[str, ActiveStream] = {} # msgid -> ActiveStream
        self.stream_id_to_msgid: Dict[str, str] = {} # client-chosen stream_id -> server msgid
        self.server_name = "streaming.irc.local"
        self._server = None

    async def start(self):
        self._server = await asyncio.start_server(self.handle_client, self.host, self.port)
        logger.info(f"Streaming IRCd running on {self.host}:{self.port} (maxline={self.maxline})")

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
        logger.info(f"Incoming connection from {peer}")

        try:
            while not reader.at_eof():
                line = await reader.readline()
                if not line:
                    break
                raw_str = line.decode("utf-8", errors="replace").rstrip("\r\n")
                if not raw_str:
                    continue
                await self.dispatch_command(client, raw_str)
        except Exception as e:
            logger.error(f"Error handling client {client.nick or peer}: {e}")
        finally:
            await self.disconnect_client(client)

    async def disconnect_client(self, client: ClientSession):
        logger.info(f"Client disconnected: {client.nick or 'unregistered'}")
        # Clean up any active streams owned by this client
        for msgid, stream in list(self.active_streams.items()):
            if stream.sender_nick == client.nick and not stream.closed:
                await self.abort_stream(stream, reason="Client disconnected")

        # Part channels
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

        # Parse args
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
            # Require msgid if draft/stream requested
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

            # Emit to stream-capable clients
            out_tags = {
                "msgid": msgid,
                "draft/stream": "start",
                "draft/stream-id": effective_stream_id,
                "draft/stream-seq": "1"
            }
            tag_str = self.format_tags(out_tags)
            wire_line = f"{tag_str} :{client.prefix} PRIVMSG {target} :{text}"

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
                return # Discard out of order/stale seq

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

            await self.broadcast_to_channel(target, wire_line, sender=client, stream_only=True)
            return

        # 3. STREAM END
        if stream_state == "end":
            target_msgid = stream_target or self.stream_id_to_msgid.get(stream_id)
            if not target_msgid or target_msgid not in self.active_streams:
                # If no existing stream, treat as normal PRIVMSG
                pass
            else:
                stream = self.active_streams[target_msgid]
                stream.closed = True
                stream.accumulated_text = text

                # A. Send final edit to stream receivers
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

                # B. Send exactly ONE final PRIVMSG to non-stream (dumb) receivers
                dumb_tags = {"msgid": target_msgid}
                dumb_line = f"{self.format_tags(dumb_tags)} :{client.prefix} PRIVMSG {target} :{text}"
                await self.broadcast_to_channel(target, dumb_line, sender=client, non_stream_only=True)

                del self.active_streams[target_msgid]
                if stream.stream_id in self.stream_id_to_msgid:
                    del self.stream_id_to_msgid[stream.stream_id]
                return

        # Normal PRIVMSG
        normal_msgid = f"msg_{uuid.uuid4().hex[:12]}"
        out_tags = {"msgid": normal_msgid}
        tag_str = self.format_tags(out_tags)
        wire_line = f"{tag_str} :{client.prefix} PRIVMSG {target} :{text}"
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

        # Send abort ONLY to stream-capable receivers. Dumb receivers saw nothing, so they get nothing.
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

            member.send_raw(line)
            await member.flush()

if __name__ == "__main__":
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    server = StreamingIRCd()
    try:
        loop.run_until_complete(server.start())
        loop.run_forever()
    except KeyboardInterrupt:
        logger.info("Stopping daemon...")
        loop.run_until_complete(server.stop())
