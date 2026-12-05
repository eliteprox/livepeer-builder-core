"""Token payments the engine signs itself (D53, D88).

The SDK's payment request sends a type and a single ceiling. A tokens payment also sends the input
and output counts and a pair of ceilings, so this module posts that body, reads the orchestrator's
meter, and tops the session up one output chunk at a time. It does not follow redirects.
"""

import asyncio
import json
import re
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import aiohttp
from livepeer_gateway.errors import LivepeerHTTPError, PaymentError, SignerRefreshRequired
from livepeer_gateway.remote_signer import GetPaymentResponse

from livepeer_builder.adapters.reply_body import ReplyBody
from livepeer_builder.adapters.runner_address import origin
from livepeer_builder.contracts import MeasuredUsage

OUTPUT_CHUNK = 256
_MARK = "\u0000dec:"
_NUMBER = re.compile(r'"\u0000dec:(-?(?:0|[1-9]\d*)(?:\.\d+)?)"')
SEGMENT = "Livepeer-Segment"
PAYMENT = "Livepeer-Payment"


class TokenJob:
    """The counts one token-priced call has signed for, and whether its meter gave up."""

    def __init__(
        self,
        caller_streams: bool,
        input_tokens: int,
        output_chunk: int,
        output_cap: int | None,
        input_rate: Decimal,
        output_rate: Decimal,
    ) -> None:
        self.caller_streams = caller_streams
        self.input_tokens = input_tokens
        self.output_chunk = output_chunk
        self.output_cap = output_cap
        self.input_rate = input_rate
        self.output_rate = output_rate
        self.output_signed = 0
        self.released = False
        self.segment = ""


def dumps_exact(value: object) -> bytes:
    """JSON whose decimals are their decimal digits, never a binary float."""

    def convert(item: object) -> str:
        if isinstance(item, Decimal):
            return _MARK + format(item, "f")
        raise TypeError(type(item))

    text = json.dumps(value, default=convert, separators=(",", ":"))
    return _NUMBER.sub(r"\1", text).encode()


def context_limit(metadata: str | None) -> int | None:
    """``max_context`` from a runner's metadata, when it is a positive integer."""
    if not metadata:
        return None
    try:
        data = json.loads(metadata)
    except json.JSONDecodeError:
        return None
    value = data.get("max_context") if isinstance(data, dict) else None
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return value
    return None


def prepare_token_request(request: Any) -> None:
    """Force a streaming body for a tokens rate, and remember the first chunk the call will buy."""
    rate = request._rate
    if rate is None or rate.unit != "tokens" or rate.components is None:
        return
    try:
        body, streams, cap = _streaming_body(request._body)
    except ValueError as error:
        raise request._events.error("payment_refused", str(error)) from error
    request._body = body
    estimate = _input_estimate(body, request._max_context)
    request._tokens = TokenJob(
        caller_streams=streams,
        input_tokens=estimate,
        output_chunk=OUTPUT_CHUNK,
        output_cap=cap,
        input_rate=rate.components["input_tokens"],
        output_rate=rate.components["output_tokens"],
    )


def start_funding(payment: Any | None) -> asyncio.Task[Any] | None:
    return None if payment is None else asyncio.create_task(payment.run_payments())


def begin_funding(request: Any, payment: Any | None) -> asyncio.Task[Any] | None:
    """A live session uses the SDK loop. A tokens session tops up from the meter."""
    if payment is None:
        return None
    if request._payment_type == "tokens":
        return asyncio.create_task(_fund(request, payment))
    if request._payment_type == "live":
        return start_funding(payment)
    return None


async def stop_funding(task: asyncio.Task[Any] | None) -> None:
    """The funding's own cancellation is absorbed. A cancel of the caller still propagates."""
    if task is None:
        return
    task.cancel()
    await asyncio.wait([task])
    if not task.cancelled():
        task.exception()


async def sign_token_payment(request: Any, session: Any) -> GetPaymentResponse:
    """One signer request for the next token chunk. Nothing is posted without the pair ceiling."""
    job: TokenJob = request._tokens
    ceiling = request._max_price
    if not _has_pair(ceiling):
        raise PaymentError("token payment requires an input and output ceiling")
    counts = _next_counts(job)
    payload: dict[str, Any] = {
        "orchestrator": session._challenge.payment_params,
        "type": "tokens",
        "ManifestID": session.manifest_id,
        "tokens": counts,
        "maxPrice": ceiling,
    }
    if session._app:
        payload["app"] = session._app
    if session._state is not None:
        payload["state"] = session._state
    data = await _post_json(_signer_url(request._signer_url), payload, request._signer_headers)
    state = data.get("state")
    payment, segment = data.get("payment"), data.get("segCreds")
    if not isinstance(state, dict) or not isinstance(payment, str) or not isinstance(segment, str):
        raise PaymentError("remote signer response is missing payment state")
    session._state = state
    job.segment = segment
    if counts["input"] == 0:
        job.output_signed += counts["output"]
    else:
        job.output_signed = counts["output"]
    return GetPaymentResponse(payment=payment, seg_creds=segment)


async def finish_token_reply(request: Any, body: ReplyBody, content_type: str) -> tuple[ReplyBody, str]:
    """Read the metered usage. A caller that did not ask to stream gets one chat completion."""
    job: TokenJob | None = request._tokens
    if job is None:
        return body, content_type
    try:
        content, usage = _assemble(body.content, job)
    except ValueError as error:
        raise request._events.error("runner_error", str(error)) from error
    request.usage = usage
    if job.caller_streams:
        return body, content_type
    return ReplyBody(content), "application/json"


async def _fund(request: Any, session: Any) -> None:
    job: TokenJob = request._tokens
    half = job.output_rate * job.output_chunk / 2
    while not job.released:
        meter = await _meter(session, job)
        if meter is None:
            job.released = True
            return
        waiting, balance = meter
        if waiting <= 0 and balance >= half:
            continue
        if job.output_cap is not None and job.output_signed >= job.output_cap:
            job.released = True
            return
        await _top_up(request, session, job)


async def _top_up(request: Any, session: Any, job: TokenJob) -> None:
    try:
        await request._events.remember(session.manifest_id)
        signed = await sign_token_payment(request, session)
        await request._events.confirmed(session.manifest_id)
        await _post_payment(session._challenge.payment_url, signed)
    except SignerRefreshRequired:
        job.released = True
    except (PaymentError, LivepeerHTTPError, aiohttp.ClientError):
        job.released = True


async def _meter(session: Any, job: TokenJob) -> tuple[Decimal, Decimal] | None:
    url = _meter_url(session._challenge.payment_url)
    if url is None or not job.segment:
        return None
    try:
        status, payload = await _get_json(url, {SEGMENT: job.segment})
    except (TimeoutError, aiohttp.ClientError, ValueError):
        return None
    if status != 200 or not isinstance(payload, dict):
        return None
    try:
        waiting = Decimal(str(payload["waiting_wei"]))
        balance = Decimal(str(payload["balance_wei"]))
    except (KeyError, ArithmeticError, ValueError):
        return None
    return waiting, balance


def _has_pair(ceiling: object) -> bool:
    if not isinstance(ceiling, dict):
        return False
    prices = ceiling.get("prices")
    if not isinstance(prices, dict):
        return False
    return "input_tokens" in prices and "output_tokens" in prices


def _next_counts(job: TokenJob) -> dict[str, int]:
    if job.output_signed == 0:
        return {"input": job.input_tokens, "output": job.output_chunk}
    room = job.output_chunk
    if job.output_cap is not None:
        room = min(room, job.output_cap - job.output_signed)
    if room <= 0:
        raise PaymentError("token payment is over the job's output budget")
    return {"input": 0, "output": room}


def _streaming_body(raw: bytes) -> tuple[bytes, bool, int | None]:
    try:
        payload = json.loads(raw, parse_float=Decimal)
    except json.JSONDecodeError as error:
        raise ValueError("a token priced request must be a JSON object") from error
    if not isinstance(payload, dict):
        raise ValueError("a token priced request must be a JSON object")
    streams = payload.get("stream") is True
    payload["stream"] = True
    options = payload.get("stream_options")
    if not isinstance(options, dict):
        options = {}
    options["include_usage"] = True
    options["continuous_usage_stats"] = True
    payload["stream_options"] = options
    cap = payload.get("max_tokens")
    limit = cap if isinstance(cap, int) and not isinstance(cap, bool) and cap > 0 else None
    return dumps_exact(payload), streams, limit


def _input_estimate(body: bytes, max_context: int | None) -> int:
    estimate = max(1, (len(body) + 2) // 3)
    if max_context is not None:
        estimate = min(estimate, max_context)
    return estimate


def _assemble(raw: bytes, job: TokenJob) -> tuple[bytes, MeasuredUsage]:
    content: list[str] = []
    usage: dict[str, Any] | None = None
    for event in raw.decode().split("\n\n"):
        data = _event_data(event)
        if data is None or data == "[DONE]":
            continue
        payload = json.loads(data)
        if isinstance(payload, dict) and "error" in payload:
            message = payload["error"]
            text = message.get("message") if isinstance(message, dict) else None
            raise ValueError(text or "the orchestrator stopped the token stream")
        if not isinstance(payload, dict):
            continue
        choices = payload.get("choices")
        if isinstance(choices, list) and choices and isinstance(choices[0], dict):
            delta = choices[0].get("delta")
            if isinstance(delta, dict) and isinstance(delta.get("content"), str):
                content.append(delta["content"])
        reported = payload.get("usage")
        if isinstance(reported, dict):
            usage = reported
    if usage is None:
        raise ValueError("completion did not report token usage")
    prompt, completion = usage.get("prompt_tokens"), usage.get("completion_tokens")
    if type(prompt) is not int or type(completion) is not int or prompt < 0 or completion < 0:
        raise ValueError("completion did not report token usage")
    metered = job.input_rate * prompt + job.output_rate * completion
    measured = MeasuredUsage(
        quantities={"input_tokens": prompt, "output_tokens": completion},
        source="engine_meter",
        reported_at=datetime.now(UTC),
        metered_wei=metered,
    )
    reply = {
        "choices": [{"message": {"role": "assistant", "content": "".join(content)}}],
        "usage": {"prompt_tokens": prompt, "completion_tokens": completion},
    }
    return dumps_exact(reply), measured


def _event_data(event: str) -> str | None:
    lines = [line[5:].lstrip() for line in event.split("\n") if line.startswith("data:")]
    text = "\n".join(lines).strip()
    return text or None


def _signer_url(signer_url: str) -> str:
    base = origin(signer_url)
    if base is None:
        raise PaymentError("invalid signer URL")
    return base + "/generate-live-payment"


def _meter_url(payment_url: str) -> str | None:
    if not payment_url.endswith("/payment"):
        return None
    return payment_url[: -len("payment")] + "meter"


async def _post_json(url: str, payload: dict[str, Any], headers: dict[str, str]) -> dict[str, Any]:
    timeout = aiohttp.ClientTimeout(total=30)
    async with (
        aiohttp.ClientSession(timeout=timeout) as session,
        session.post(
            url,
            data=dumps_exact(payload),
            headers={**headers, "Content-Type": "application/json"},
            allow_redirects=False,
        ) as response,
    ):
        text = await response.text()
        if response.status == 480:
            raise SignerRefreshRequired(text)
        if response.status >= 300:
            raise LivepeerHTTPError(response.status, url, text)
        try:
            data = json.loads(text)
        except json.JSONDecodeError as error:
            raise PaymentError("remote signer response is not JSON") from error
        if not isinstance(data, dict):
            raise PaymentError("remote signer response is not an object")
        return data


async def _get_json(url: str, headers: dict[str, str]) -> tuple[int, object]:
    timeout = aiohttp.ClientTimeout(total=6)
    async with (
        aiohttp.ClientSession(timeout=timeout) as session,
        session.get(url, headers=headers, allow_redirects=False) as response,
    ):
        if response.status >= 300:
            return response.status, None
        return response.status, json.loads(await response.text())


async def _post_payment(url: str, signed: GetPaymentResponse) -> None:
    headers = {PAYMENT: signed.payment, SEGMENT: signed.seg_creds or ""}
    timeout = aiohttp.ClientTimeout(total=30)
    async with (
        aiohttp.ClientSession(timeout=timeout) as session,
        session.post(url, data=b"", headers=headers, allow_redirects=False) as response,
    ):
        if response.status >= 300:
            raise LivepeerHTTPError(response.status, url, await response.text())
