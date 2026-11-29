# -*- coding: utf-8 -*-
#
# weechat_streaming_irc.py (v0.5.0 - Spec v0.2 dual primitive)
#
# Implements:
# 1. Inline Streaming (`draft/stream`):
#    - In-place growing text line for LLM tokens.
# 2. Canvas Raster Streaming (`draft/stream-canvas`):
#    - Intercepts `BATCH +<id> draft/stream-canvas`.
#    - Live raster scan rendering of incoming ANSI rows.
#    - Suppresses WeeChat default duplicate parsing.
#

import weechat
import time

SCRIPT_NAME = "streaming_irc"
SCRIPT_AUTHOR = "oz"
SCRIPT_VERSION = "0.5.0"
SCRIPT_LICENSE = "GPL3"
SCRIPT_DESC = "IRCv3 draft/stream & draft/stream-canvas in-place message renderer for WeeChat"

ACTIVE_STREAMS = {}
ACTIVE_CANVASES = {}

def parse_tags_str(tags_str):
    tags = {}
    if not tags_str:
        return tags
    for item in tags_str.split(";"):
        if not item:
            continue
        if "=" in item:
            k, v = item.split("=", 1)
        else:
            k, v = item, "true"
        tags[k.lstrip("+")] = v
    return tags

def irc_in_privmsg_modifier_cb(data, modifier, modifier_data, string):
    server = modifier_data
    raw = string.strip()

    tags = {}
    rest = raw
    if raw.startswith("@"):
        tag_part, rest = raw.split(" ", 1)
        tags = parse_tags_str(tag_part[1:])

    # Check for canvas batch rows
    batch_id = tags.get("batch")
    if batch_id and batch_id in ACTIVE_CANVASES:
        canvas = ACTIVE_CANVASES[batch_id]
        parts = rest.split(" ", 2)
        nick = parts[0][1:].split("!")[0] if parts[0].startswith(":") else "ArtBot"
        text = ""
        if len(parts) > 2:
            rem = parts[2]
            text = rem.split(" :", 1)[1] if " :" in rem else (rem[1:] if rem.startswith(":") else rem)

        decoded_text = weechat.hook_modifier_exec("irc_color_decode", "1", text)
        canvas["rows"] += 1
        weechat.prnt_date_tags(canvas["buffer"], 0, f"canvas_{batch_id}", f"{nick}\t{decoded_text}")
        return "" # EAT

    stream_state = tags.get("draft/stream")
    edit_target = tags.get("draft/edit")

    # If stream_state is not explicitly set, but edit_target matches an active stream, treat as chunk
    if not stream_state and edit_target and edit_target in ACTIVE_STREAMS:
        stream_state = "chunk"

    if not stream_state:
        return string

    parts = rest.split(" ", 2)
    sender = parts[0][1:] if parts[0].startswith(":") else ""
    nick = sender.split("!")[0]

    target = ""
    text = ""
    if len(parts) > 2:
        rem = parts[2]
        if " :" in rem:
            target, text = rem.split(" :", 1)
        elif rem.startswith(":"):
            text = rem[1:]
        else:
            p = rem.split(" ", 1)
            target = p[0]
            text = p[1].lstrip(":") if len(p) > 1 else ""

    channel = target.strip()
    buffer_ptr = weechat.buffer_search("irc", f"{server}.{channel}")
    if not buffer_ptr:
        buffer_ptr = weechat.current_buffer()

    msgid = tags.get("msgid")
    stream_target = tags.get("draft/stream-target") or tags.get("draft/edit") or msgid

    # Also check if stream_id matches
    stream_id = tags.get("draft/stream-id")
    if stream_id:
        for mid, s in list(ACTIVE_STREAMS.items()):
            if s.get("stream_id") == stream_id:
                stream_target = mid
                break

    # 1. STREAM START
    if stream_state == "start":
        display_text = f"{text} {weechat.color('yellow')}[streaming... ▌]{weechat.color('reset')}"
        weechat.prnt_date_tags(buffer_ptr, 0, f"tag_stream_{msgid}", f"{nick}\t{display_text}")

        lines_hdata = weechat.hdata_get("lines")
        own_lines = weechat.hdata_pointer(weechat.hdata_get("buffer"), buffer_ptr, "own_lines")
        line_data_ptr = None
        if own_lines:
            last_line = weechat.hdata_pointer(lines_hdata, own_lines, "last_line")
            if last_line:
                line_data_ptr = weechat.hdata_pointer(weechat.hdata_get("line"), last_line, "data")

        ACTIVE_STREAMS[msgid] = {
            "stream_id": stream_id,
            "buffer": buffer_ptr,
            "line_data_ptr": line_data_ptr,
            "nick": nick,
            "channel": channel,
            "text": text
        }
        return ""

    # 2. STREAM CHUNK
    elif stream_state == "chunk":
        if stream_target in ACTIVE_STREAMS:
            stream = ACTIVE_STREAMS[stream_target]
            stream["text"] = text
            update_line(stream, is_final=False)
        elif len(ACTIVE_STREAMS) == 1:
            stream = list(ACTIVE_STREAMS.values())[0]
            stream["text"] = text
            update_line(stream, is_final=False)
        return "" # ALWAYS return "" on any stream chunk! NEVER cascade!

    # 3. STREAM END
    elif stream_state == "end":
        if stream_target in ACTIVE_STREAMS:
            stream = ACTIVE_STREAMS.pop(stream_target)
            stream["text"] = text
            update_line(stream, is_final=True)
        elif len(ACTIVE_STREAMS) == 1:
            target_key = list(ACTIVE_STREAMS.keys())[0]
            stream = ACTIVE_STREAMS.pop(target_key)
            stream["text"] = text
            update_line(stream, is_final=True)
        return "" # ALWAYS return "" on stream end! NEVER cascade!

    # 4. STREAM ABORT
    elif stream_state == "abort":
        if stream_target in ACTIVE_STREAMS:
            stream = ACTIVE_STREAMS.pop(stream_target)
            reason = tags.get("reason", "stream aborted")
            stream["text"] = f"{stream['text']} {weechat.color('red')}[{reason}]{weechat.color('reset')}"
            update_line(stream, is_final=True)
        elif len(ACTIVE_STREAMS) == 1:
            target_key = list(ACTIVE_STREAMS.keys())[0]
            stream = ACTIVE_STREAMS.pop(target_key)
            stream["text"] = f"{stream['text']} {weechat.color('red')}[stream aborted]{weechat.color('reset')}"
            update_line(stream, is_final=True)
        return "" # ALWAYS return "" on abort!

    return string

def irc_in_batch_modifier_cb(data, modifier, modifier_data, string):
    """
    Hook `irc_in_batch` to handle `BATCH +<id> draft/stream-canvas`
    """
    server = modifier_data
    raw = string.strip()

    tags = {}
    rest = raw
    if raw.startswith("@"):
        tag_part, rest = raw.split(" ", 1)
        tags = parse_tags_str(tag_part[1:])

    parts = rest.split()
    cmd_idx = -1
    for i, p in enumerate(parts):
        if p.upper() == "BATCH":
            cmd_idx = i
            break
    if cmd_idx == -1:
        return string

    args = parts[cmd_idx+1:]
    if not args:
        return string

    batch_ref = args[0]
    if batch_ref.startswith("+"):
        batch_id = batch_ref[1:]
        batch_type = args[1] if len(args) > 1 else ""
        if batch_type == "draft/stream-canvas":
            channel = args[2] if len(args) > 2 else "#test"
            art_name = args[3].lstrip(":") if len(args) > 3 else "art"
            buffer_ptr = weechat.buffer_search("irc", f"{server}.{channel}")
            if not buffer_ptr:
                buffer_ptr = weechat.current_buffer()

            ACTIVE_CANVASES[batch_id] = {
                "buffer": buffer_ptr,
                "channel": channel,
                "name": art_name,
                "rows": 0,
                "start": time.time()
            }
            return "" # EAT BATCH command line

    elif batch_ref.startswith("-"):
        batch_id = batch_ref[1:]
        if batch_id in ACTIVE_CANVASES:
            del ACTIVE_CANVASES[batch_id]
            return "" # EAT BATCH close

    return string

def get_last_line_data_ptr(buffer_ptr):
    lines_hdata = weechat.hdata_get("lines")
    own_lines = weechat.hdata_pointer(weechat.hdata_get("buffer"), buffer_ptr, "own_lines")
    if own_lines:
        last_line = weechat.hdata_pointer(lines_hdata, own_lines, "last_line")
        if last_line:
            return weechat.hdata_pointer(weechat.hdata_get("line"), last_line, "data")
    return None

def update_line(stream, is_final=False, is_aborted=False):
    try:
        buffer_ptr = stream["buffer"]
        line_data_ptr = stream.get("line_data_ptr")
        if not line_data_ptr:
            line_data_ptr = get_last_line_data_ptr(buffer_ptr)
            stream["line_data_ptr"] = line_data_ptr

        nick = stream["nick"]
        text = stream["text"]

        if is_final:
            new_msg = text
        elif is_aborted:
            new_msg = f"{text} {weechat.color('red')}[stream aborted]{weechat.color('reset')}"
        else:
            new_msg = f"{text} {weechat.color('yellow')}[streaming... ▌]{weechat.color('reset')}"

        if line_data_ptr:
            line_data_hdata = weechat.hdata_get("line_data")
            weechat.hdata_update(line_data_hdata, line_data_ptr, {"message": new_msg})
    except Exception as e:
        weechat.prnt("", f"Error in update_line: {e}")

def stream_status_cb(data, buffer, args):
    weechat.prnt(buffer, f"Active inline streams: {len(ACTIVE_STREAMS)} | Active canvas batches: {len(ACTIVE_CANVASES)}")
    return weechat.WEECHAT_RC_OK

if __name__ == "__main__":
    if weechat.register(SCRIPT_NAME, SCRIPT_AUTHOR, SCRIPT_VERSION, SCRIPT_LICENSE, SCRIPT_DESC, "", ""):
        weechat.hook_modifier("irc_in_privmsg", "irc_in_privmsg_modifier_cb", "")
        weechat.hook_modifier("irc_in_tagmsg", "irc_in_privmsg_modifier_cb", "")
        weechat.hook_modifier("irc_in_batch", "irc_in_batch_modifier_cb", "")
        weechat.hook_command("stream", "Active streams and canvases", "", "", "", "stream_status_cb", "")
        weechat.prnt("", f"{weechat.color('green')}[streaming_irc v0.5.0]{weechat.color('reset')} Spec v0.2 (Inline + Canvas Batches) ready.")
