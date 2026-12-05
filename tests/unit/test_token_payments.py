"""Token rates, the pair ceiling, and a streamed completion read back as one reply."""

import json
from decimal import Decimal

import pytest
from pydantic import ValidationError

from livepeer_builder.adapters.discovery_inventory import read_inventory
from livepeer_builder.adapters.runner_price import max_price
from livepeer_builder.adapters.token_funding import (
    OUTPUT_CHUNK,
    TokenJob,
    _assemble,
    _has_pair,
    _input_estimate,
    dumps_exact,
)
from livepeer_builder.contracts import NetworkRate, PriceInfo
from livepeer_builder.contracts.payments import payable_rate, unspent_credit
from livepeer_builder.services.discovery import _rate_order


def test_a_token_inventory_keeps_both_rates_as_decimals() -> None:
    raw = """[{
        "address": "https://orch.example:8936",
        "runners": [{
            "url": "https://orch.example:8936/apps/runner/app",
            "app": "blueclaw/chat/qwen",
            "observed_at": "2026-12-04T12:00:00Z",
            "price_info": {
                "currency": "wei", "unit": "tokens", "price": 1,
                "prices": {"input_tokens": 15, "output_tokens": 60},
                "prices_usd": {"input_tokens": 0.15, "output_tokens": 0.60}
            }
        }]
    }]"""
    runner = read_inventory(raw)[0]
    rate = payable_rate(runner.price_info)
    assert rate is not None
    assert rate.amount == Decimal("60")
    assert rate.components == {"input_tokens": Decimal("15"), "output_tokens": Decimal("60")}
    assert rate.price_usd == Decimal("0.60")
    assert isinstance(rate.components["input_tokens"], Decimal)


def test_the_token_ceiling_is_a_decimal_pair() -> None:
    rate = payable_rate(
        PriceInfo(
            currency="wei",
            unit="tokens",
            prices={"input_tokens": Decimal("15"), "output_tokens": Decimal("60")},
        )
    )
    ceiling = max_price(rate)
    assert ceiling is not None
    assert ceiling["unit"] == "tokens"
    assert ceiling["prices"]["input_tokens"] == Decimal("15") * Decimal("1.012")
    assert ceiling["prices"]["output_tokens"] == Decimal("60") * Decimal("1.012")
    assert _has_pair(ceiling)
    assert b"15.18" in dumps_exact(ceiling)
    assert max_price(NetworkRate(amount=Decimal("2"), currency="wei", unit="hour")) is None


def test_token_ranges_order_by_output_then_input() -> None:
    dear_output = NetworkRate(
        amount=Decimal("9"),
        currency="wei",
        unit="tokens",
        components={"input_tokens": Decimal("1"), "output_tokens": Decimal("9")},
    )
    dear_input = NetworkRate(
        amount=Decimal("4"),
        currency="wei",
        unit="tokens",
        components={"input_tokens": Decimal("8"), "output_tokens": Decimal("4")},
    )
    assert _rate_order(dear_output) > _rate_order(dear_input)


def test_a_tokens_rate_without_the_pair_is_not_payable() -> None:
    assert payable_rate(PriceInfo(price=Decimal("1"), currency="wei", unit="tokens")) is None
    with pytest.raises(ValidationError, match="component prices"):
        NetworkRate(
            amount=Decimal("1"),
            currency="wei",
            unit="seconds",
            components={"input_tokens": Decimal("1")},
        )


def test_missing_meter_data_is_not_an_unspent_credit_of_zero() -> None:
    assert unspent_credit(None, Decimal("0")) is None
    assert unspent_credit(Decimal("10"), None) is None
    assert unspent_credit(Decimal("10"), Decimal("4")) == Decimal("6")


def test_the_first_chunk_covers_an_input_estimate_and_one_output_chunk() -> None:
    body = b'{"messages":[{"role":"user","content":"hello"}]}'
    assert _input_estimate(body, None) == max(1, (len(body) + 2) // 3)
    assert _input_estimate(body, 2) == 2
    assert OUTPUT_CHUNK == 256


def test_a_non_streaming_caller_gets_one_completion_and_the_metered_usage() -> None:
    raw = (
        b'data: {"choices":[{"delta":{"content":"hi"}}],"usage":{"prompt_tokens":3,"completion_tokens":1}}\n\n'
        b'data: {"choices":[{"delta":{"content":"!"}}],"usage":{"prompt_tokens":3,"completion_tokens":2}}\n\n'
        b"data: [DONE]\n\n"
    )
    job = TokenJob(
        caller_streams=False,
        input_tokens=3,
        output_chunk=256,
        output_cap=None,
        input_rate=Decimal("2"),
        output_rate=Decimal("5"),
    )
    content, usage = _assemble(raw, job)
    reply = json.loads(content)
    assert reply["choices"][0]["message"]["content"] == "hi!"
    assert usage.quantities == {"input_tokens": 3, "output_tokens": 2}
    assert usage.source == "engine_meter"
    assert usage.metered_wei == Decimal("16")


def test_a_stream_that_reports_no_usage_fails_closed() -> None:
    job = TokenJob(False, 1, 256, None, Decimal("1"), Decimal("1"))
    with pytest.raises(ValueError, match="did not report token usage"):
        _assemble(b'data: {"choices":[{"delta":{"content":"x"}}]}\n\n', job)
