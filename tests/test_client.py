"""
CaptchaSonic Python SDK — unit tests (no network required).
Run with: pytest tests/
"""
import os
import pytest
from captchasonic import CaptchaSonic, AsyncCaptchaSonic, SonicError


# ── Constructor validation ────────────────────────────────────────────────────

def test_missing_api_key_raises():
    with pytest.raises(SonicError, match="required"):
        CaptchaSonic("")


def test_wrong_prefix_raises():
    with pytest.raises(SonicError, match='start with "sonic_"'):
        CaptchaSonic("bad_key_12345")


def test_key_too_short_raises():
    with pytest.raises(SonicError, match="too short"):
        CaptchaSonic("sonic_x")


def test_valid_key_accepted():
    client = CaptchaSonic("sonic_testkey9999")
    assert client._api_key == "sonic_testkey9999"


def test_env_var_fallback(monkeypatch):
    monkeypatch.setenv("CAPTCHASONIC_API_KEY", "sonic_envkey12345")
    client = CaptchaSonic("")
    assert client._api_key == "sonic_envkey12345"


def test_explicit_key_overrides_env(monkeypatch):
    monkeypatch.setenv("CAPTCHASONIC_API_KEY", "sonic_envkey12345")
    client = CaptchaSonic("sonic_explicit9999")
    assert client._api_key == "sonic_explicit9999"


# ── Constructor options ───────────────────────────────────────────────────────

def test_default_transport_is_grpc():
    client = CaptchaSonic("sonic_testkey9999")
    assert client._transport == "grpc"


def test_polling_defaults():
    client = CaptchaSonic("sonic_testkey9999")
    assert client._polling_interval == 2.0
    assert client._polling_timeout == 120.0


def test_custom_polling():
    client = CaptchaSonic("sonic_testkey9999", polling_interval=5.0, polling_timeout=180.0)
    assert client._polling_interval == 5.0
    assert client._polling_timeout == 180.0


def test_base_url_alias():
    client = CaptchaSonic("sonic_testkey9999", base_url="localhost:50052", secure=False)
    assert client._transport == "grpc"


# ── Async constructor ─────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_async_missing_key_raises():
    with pytest.raises(SonicError, match="required"):
        AsyncCaptchaSonic("")


@pytest.mark.asyncio
async def test_async_valid_key():
    client = AsyncCaptchaSonic("sonic_testkey9999")
    assert client._api_key == "sonic_testkey9999"
    await client.close()


@pytest.mark.asyncio
async def test_async_env_var_fallback(monkeypatch):
    monkeypatch.setenv("CAPTCHASONIC_API_KEY", "sonic_asyncenv9999")
    client = AsyncCaptchaSonic("")
    assert client._api_key == "sonic_asyncenv9999"
    await client.close()
