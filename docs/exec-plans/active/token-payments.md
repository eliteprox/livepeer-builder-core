# Token-priced payments

## Status

- **Owners:** Mike decides the money parameters and reviews; the engine change is on `feat/token-payments`.
- **Ticket:** extends D62 (the ceiling) and D53 (the engine-owned runner call). Recorded as D88.
- **Node fork:** `feat/token-pricing` in the livepeer/node worktree. The orchestrator is the meter.
- **Progress:** the engine can read a token rate, sign a chunk, and reassemble a streamed completion. The eliteprd4 rollout has not run.

## Goal

A single-shot chat job pays separate wei rates for input tokens and output tokens. The orchestrator
debits each SSE chunk before it releases it, and the engine tops the same payment session up in small
chunks. The network cost stays the signed ticket value. Unspent credit is what was signed and not
debited, and a missing meter figure is never reported as a cost of zero.

## Acceptance

- [x] `tokens` is a payment unit, with `input_tokens` and `output_tokens` as decimals.
- [x] The signer ceiling for that unit is the pair, and a tokens payment is not signed without it.
- [x] The engine sends `stream: true`, reads the meter's usage, and rebuilds one completion when the
  caller did not ask to stream.
- [x] A pause or a missing usage after payment is a runner error on a paid attempt, so the job ends
  `uncertain`.
- [ ] A paid smoke test on a forked orchestrator shows the meter's debits equal usage times the rates.
- [ ] Mike signs off the chunk size (256 output tokens), the 10 second pause, and the signer ceilings.

## Progress

- [x] **4 December 2026.** Node fork: token price on the wire, the registry, the HMAC-bound challenge,
  `ChargeTokens`, the SSE meter, and the signer payment type.
- [x] **4 December 2026.** Engine: discovery, the pair ceiling, chunked funding, measured usage.
- [ ] Rollout beside go-livepeer on eliteprd4. SSH to the host did not connect from this session.

## Decision log

- **4 December 2026, D88.** The orchestrator meters token usage and the engine funds one session in
  chunks. The pair is frozen on the session and bound into the ticket HMAC only when it is non-zero.
  Source: the token-priced payments plan, extending D62 and D53. The chunk size, the pause, and the
  signer ceilings still need Mike's sign-off before real funds move.
