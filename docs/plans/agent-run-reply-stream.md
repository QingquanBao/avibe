# Agent Run reply stream (`vibe agent run --stream`)

## Background

`vibe agent run --bot <bot> --sync` returns only after the Bot's whole Turn
settles. A caller that acts on the reply as soon as it starts (a voice front
end that speaks the first sentence) waits for the full Turn. Vibey already
reads each model response as text deltas (`AssistantTextDelta`), but displays
only committed rows, and the Web chat is message-level (`message.new` after
commit), so for a tool-free reply no event exists before the Turn ends.

## Goal

A CLI caller that starts a Run receives that Run's own reply text while it is
written, then the same result `--sync` prints, with these invariants:

- Text comes only from a Turn the Run's own Delivery started, and only for a
  response written while that Turn held no other input. Once any other input
  joins (steer, batch, follow-up), no further text is shown and the result
  follows the existing `--sync` privacy rules.
- Closing the stream ends only the wait, exactly as a disconnected `--sync`.
- No schema change, no new transport, nothing new reaches the Web bridge.

## Solution

- `core/reply_stream.py`: a separate `InboxEventBus` instance (not the one
  `/internal/events` bridges to the UI server). Vibey's `_on_event` publishes
  each text delta keyed by Session and Turn, plus a response boundary on
  `RunStarted` / `MessageCommitted`; nothing is published for a
  `speaks_by_send` Turn or when no follower is subscribed.
  `AssistantTextDelta.attempt` tells a retried request apart, so a follower
  can announce `reset` instead of concatenating two attempts.
- `RunReplyFollower` subscribes before admission. At the first delta of each
  response it checks, off the loop, `turn_holds_only(turn, delivery)`: two
  keyed reads (the Turn's `initial_delivery_id`, then one `LIMIT 1` over the
  `turn_id` / `current_target_turn_id` indexes). Text is shown through
  `strip_cut_controls`, so silent blocks and half-written controls never leave.
- `agent.run` with `stream_run` (which requires `sync_run`) uses the existing
  NDJSON branch of `POST /internal/control` that device voice streams use; the
  final frame is `{"event": "result", "result": <control result>}`.
- The CLI's `--stream` sends `sync_run` + `stream_run` (only when set, so an
  older controller still accepts ordinary runs) and prints compact JSON lines;
  the last line is the `--sync` payload with `"event": "result"`.
- Additive: `run.result_withheld_reason` (`person_input`, `inputs_unsettled`,
  `sent_as_message`) whenever a terminal Run's reply is not returned.

## Todo

- [x] Vibey publish hook and attempt marker
- [x] Follower, keyed ownership check, NDJSON route, CLI flag
- [x] Tests: own-Turn only, other Session/Turn ignored, shared Turn withheld,
      silent block hidden, retry reset, disconnect keeps the Run, wire flags
- [x] Docs (`COMMANDS.md`, `CLI.md`, zh)
- [ ] Follow-up candidates: an HTTP surface for non-CLI callers; deltas for
      non-Vibey backends; a structured ingress for transport-originated user
      input (out of scope here)
