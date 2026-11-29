"""
Automated Test Verification for Streaming IRC (LLM + Art + Dumb Degradation)
"""

import asyncio
import sys
import uuid
from server import StreamingIRCd
from client import TestIRCClient

async def run_tests():
    server = StreamingIRCd(host="127.0.0.1", port=6668)
    server_task = asyncio.create_task(server.start())
    await asyncio.sleep(0.5)

    print(">>> 1. Initializing Clients...")
    # Stream-capable receiver
    stream_receiver = TestIRCClient("StreamViewer", req_caps=["draft/stream", "msgid", "draft/message-edit"])
    await stream_receiver.connect(port=6668)
    await stream_receiver.join("#test")

    # Dumb receiver (standard IRC, no draft/stream)
    dumb_receiver = TestIRCClient("DumbClient", req_caps=["msgid"])
    await dumb_receiver.connect(port=6668)
    await dumb_receiver.join("#test")

    # Sender (e.g. LLM bot)
    sender = TestIRCClient("LLMBot", req_caps=["draft/stream", "msgid", "echo-message", "draft/message-edit"])
    await sender.connect(port=6668)
    await sender.join("#test")

    await asyncio.sleep(0.5)

    print("\n>>> 2. Running LLM Streaming Test...")
    tokens = ["The ", "quick ", "brown ", "fox ", "jumps ", "over ", "the ", "lazy ", "dog."]
    stream_id = str(uuid.uuid4())
    accumulated = ""

    # Start
    accumulated += tokens[0]
    await sender.send(f"@draft/stream=start;draft/stream-id={stream_id} PRIVMSG #test :{accumulated}")
    await asyncio.sleep(0.1)

    # Chunks
    for seq, tok in enumerate(tokens[1:-1], start=2):
        accumulated += tok
        await sender.send(f"@draft/stream=chunk;draft/stream-id={stream_id};draft/stream-seq={seq} PRIVMSG #test :{accumulated}")
        await asyncio.sleep(0.08)

    # End
    accumulated += tokens[-1]
    await sender.send(f"@draft/stream=end;draft/stream-id={stream_id} PRIVMSG #test :{accumulated}")
    await asyncio.sleep(0.3)

    print("--- Verifying LLM Streaming ---")
    print(f"StreamViewer buffer: '{list(stream_receiver.active_buffer.values())[-1]}'")
    print(f"StreamViewer received chunk count: {len(stream_receiver.received_messages)}")
    print(f"DumbClient buffer: '{list(dumb_receiver.active_buffer.values())[-1]}'")
    print(f"DumbClient received message count: {len(dumb_receiver.received_messages)}")

    # Assertions
    # Stream receiver saw start + 7 chunks + end (around 9 messages)
    assert len(stream_receiver.received_messages) >= 8, "StreamViewer should have received intermediate stream chunks"
    # Dumb client saw ONLY the final message (excluding server MOTD/JOINs: filter for PRIVMSG)
    dumb_privmsgs = [m for m in dumb_receiver.received_messages if m["cmd"] == "PRIVMSG"]
    print(f"DumbClient PRIVMSG count: {len(dumb_privmsgs)}")
    assert len(dumb_privmsgs) == 1, f"Dumb client should receive EXACTLY 1 PRIVMSG, got {len(dumb_privmsgs)}"
    assert dumb_privmsgs[0]["text"] == "The quick brown fox jumps over the lazy dog.", "Dumb client received incorrect final text"
    print(">>> PASS: LLM Streaming & Dumb Client Degradation Verified!")

    print("\n>>> 3. Running Abort Stream Test...")
    abort_stream_id = str(uuid.uuid4())
    await sender.send(f"@draft/stream=start;draft/stream-id={abort_stream_id} PRIVMSG #test :Initiating stream...")
    await asyncio.sleep(0.05)
    await sender.send(f"@draft/stream=chunk;draft/stream-id={abort_stream_id};draft/stream-seq=2 PRIVMSG #test :Partial text before failure...")
    await asyncio.sleep(0.05)
    await sender.send(f"@draft/stream=abort;draft/stream-id={abort_stream_id} TAGMSG #test")
    await asyncio.sleep(0.2)

    dumb_privmsgs_after = [m for m in dumb_receiver.received_messages if m["cmd"] == "PRIVMSG"]
    print(f"DumbClient PRIVMSG count after abort: {len(dumb_privmsgs_after)}")
    assert len(dumb_privmsgs_after) == 1, "Dumb client must receive NOTHING on an aborted stream"
    print(">>> PASS: Abort Stream Handled Cleanly (Zero leakage to dumb clients)!")

    print("\n>>> 4. Running ANSI Art Line Streaming Test (Section 7/8.2)...")
    art_lines = [
        "\x04ff0000####\x0400ff00####\x0f",
        "\x04ff0000####\x0400ff00####\x0f\n\x040000ff####\x04ffff00####\x0f",
        "\x04ff0000####\x0400ff00####\x0f\n\x040000ff####\x04ffff00####\x0f\n\x04ffffff[DONE]\x0f"
    ]
    art_stream_id = str(uuid.uuid4())
    await sender.send(f"@draft/stream=start;draft/stream-id={art_stream_id} PRIVMSG #test :{art_lines[0]}")
    await asyncio.sleep(0.1)
    await sender.send(f"@draft/stream=chunk;draft/stream-id={art_stream_id};draft/stream-seq=2 PRIVMSG #test :{art_lines[1]}")
    await asyncio.sleep(0.1)
    await sender.send(f"@draft/stream=end;draft/stream-id={art_stream_id} PRIVMSG #test :{art_lines[2]}")
    await asyncio.sleep(0.2)

    dumb_privmsgs_art = [m for m in dumb_receiver.received_messages if m["cmd"] == "PRIVMSG"]
    print(f"DumbClient total PRIVMSGs after Art stream: {len(dumb_privmsgs_art)}")
    assert len(dumb_privmsgs_art) == 2, f"Dumb client should now have exactly 2 PRIVMSGs total, got {len(dumb_privmsgs_art)}"
    print(">>> PASS: ANSI Art Streaming Complete!")

    # Cleanup
    await stream_receiver.close()
    await dumb_receiver.close()
    await sender.close()
    await server.stop()
    print("\n>>> ALL TESTS PASSED SUCCESSFULLY! <<<")

if __name__ == "__main__":
    asyncio.run(run_tests())
