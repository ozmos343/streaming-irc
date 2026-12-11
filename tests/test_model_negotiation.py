#!/usr/bin/env python3
"""Tests for negotiated model selection in daemon.py (mocked list).

Run: python3 tests/test_model_negotiation.py  (or pytest)
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import daemon  # noqa: E402

FAKE_MODELS = [
    # non-chat modalities / other families / aliases: must be excluded
    {"name": "models/gemini-9-picture-image", "supportedGenerationMethods": ["generateContent"], "inputTokenLimit": 32768, "outputTokenLimit": 32768},
    {"name": "models/gemini-9-voice-tts", "supportedGenerationMethods": ["generateContent"], "inputTokenLimit": 8192, "outputTokenLimit": 16384},
    {"name": "models/gemini-9-hear-transcribe", "supportedGenerationMethods": ["generateContent"], "inputTokenLimit": 98304, "outputTokenLimit": 32768},
    {"name": "models/gemini-chat-latest", "supportedGenerationMethods": ["generateContent"], "inputTokenLimit": 1048576, "outputTokenLimit": 65536},
    {"name": "models/other-family-1", "supportedGenerationMethods": ["generateContent"], "inputTokenLimit": 1048576, "outputTokenLimit": 65536},
    {"name": "models/gemini-9-embed-only", "supportedGenerationMethods": ["embedContent"], "inputTokenLimit": 2048, "outputTokenLimit": 1},
    # real chat candidates at different context sizes
    {"name": "models/gemini-9-small", "supportedGenerationMethods": ["generateContent", "countTokens"], "inputTokenLimit": 131072, "outputTokenLimit": 8192},
    {"name": "models/gemini-9-big", "supportedGenerationMethods": ["generateContent"], "inputTokenLimit": 1048576, "outputTokenLimit": 65536},
    {"name": "models/gemini-9-tiny", "supportedGenerationMethods": ["generateContent"], "inputTokenLimit": 32768, "outputTokenLimit": 1024},
]


def test_ranking_and_filters(rank):
    # floor 131072 in / 8192 out: only small + big clear it, smallest first
    assert rank(FAKE_MODELS, 131072, 8192) == ["gemini-9-small", "gemini-9-big"]
    # no floor: all chat candidates, smallest sufficient context first
    assert rank(FAKE_MODELS) == ["gemini-9-tiny", "gemini-9-small", "gemini-9-big"]
    # impossible floor: empty, not a hardcoded fallback
    assert rank(FAKE_MODELS, 10**9, 0) == []
    assert rank([]) == [] and rank(None) == []
    print("ranking/filters ok")


def test_negotiated_models_pin_first():
    daemon.fetch_gemini_models = lambda key: FAKE_MODELS
    daemon._MODEL_CACHE.update(models=None, fetched_at=0.0)
    got = daemon.negotiated_models(
        "k", pins=("operator-pin",), min_input_tokens=32768,
        min_output_tokens=1024)
    assert got[0] == "operator-pin" and "gemini-9-tiny" in got, got
    print("pin-first ok")


def test_stream_falls_through_ranked_list():
    daemon.fetch_gemini_models = lambda key: FAKE_MODELS
    daemon._MODEL_CACHE.update(models=None, fetched_at=0.0)
    daemon.GEMINI_API_KEY = "k"
    tried = []
    def fake_stream(model, prompt):
        tried.append(model)
        if len(tried) == 1:
            raise RuntimeError("404 listed but retired")
        yield "hello"
    daemon._stream_from_model = fake_stream
    assert list(daemon.query_gemini_stream("hi")) == ["hello"]
    assert len(tried) == 2, tried
    print("ranked fallthrough ok")


if __name__ == "__main__":
    test_ranking_and_filters(daemon.rank_gemini_models)
    test_negotiated_models_pin_first()
    test_stream_falls_through_ranked_list()
    print("all tests passed")
