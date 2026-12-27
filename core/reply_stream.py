"""A Run's reply while its Turn writes it (``vibe agent run --stream``).

Vibey publishes each model response's text deltas here as its loop reads them,
keyed by Session and Turn. The only subscriber is a streaming Agent Run waiter
on the same controller loop. This is a bus of its own: nothing here is
persisted, and nothing reaches ``/internal/events``, the Web, or another process.

A follower shows only its own Run's reply: deltas of a Turn that Run's input
started, while that Turn holds no other input. A delta is provisional; the Run's
terminal result stays the reply of record (a response can be retried, or turn
out to be narration beside tool calls).
"""

from __future__ import annotations

import asyncio
import logging
from functools import partial
from typing import Any, Awaitable, Callable

from core.inbox_events import InboxEventBus

logger = logging.getLogger(__name__)

DELTA = "reply.delta"
RESPONSE_END = "reply.response_end"
_DONE = "reply.follower_done"

bus = InboxEventBus()


def publish_delta(session_id: str, turn_id: str, text: str, *, attempt: int = 0) -> None:
    if text and bus.subscriber_count():
        bus.publish(DELTA, (session_id, turn_id, text, attempt))


def publish_response_end(session_id: str, turn_id: str) -> None:
    """A response committed, or a new run of the loop began: the next delta starts another response."""
    if bus.subscriber_count():
        bus.publish(RESPONSE_END, (session_id, turn_id, "", 0))


def _holds_only(store: Any, run_id: str, turn_id: str, known: list[str]) -> bool | None:
    from storage.message_deliveries import turn_holds_only

    backend = getattr(store, "sqlite_backend", None) or store
    with backend.engine.connect() as conn:
        if not known:
            from sqlalchemy import select

            from storage.models import agent_runs

            delivery_id = conn.execute(
                select(agent_runs.c.delivery_id).where(agent_runs.c.id == run_id).limit(1)
            ).scalar()
            if not delivery_id:
                return None
            known.append(str(delivery_id))
        return turn_holds_only(conn, turn_id, known[0])


class RunReplyFollower:
    """Subscribed before admission, so no delta of the Run's Turn can precede it."""

    def __init__(self, emit: Callable[[dict], Awaitable[None]], run_sync: Callable[[Callable[[], Any]], Awaitable[Any]]):
        self._emit = emit
        self._run_sync = run_sync
        self._sub_id, self._queue = bus.subscribe()
        self._task: asyncio.Task | None = None
        # Turn id -> whether its text is this Run's own; a shared Turn never becomes private again.
        self._turns: dict[str, bool] = {}
        self._delivery: list[str] = []
        self._open: str | None = None
        self._text = ""
        self._shown = ""
        self._attempt = 0
        self._response = 0
        self._withheld = False

    def start(self, store: Any, run_id: str, session_id: str) -> None:
        self._task = asyncio.create_task(self._follow(store, run_id, session_id))

    async def finish(self) -> None:
        """Let every delta published before the Run's result reach the caller first."""
        if self._task is None:
            return
        self._queue.put_nowait((_DONE, None))
        await self._task

    async def close(self) -> None:
        bus.unsubscribe(self._sub_id)
        if self._task is not None and not self._task.done():
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    async def _follow(self, store: Any, run_id: str, session_id: str) -> None:
        try:
            while True:
                kind, data = await self._queue.get()
                if kind == _DONE:
                    return
                if bus.dropped_count(self._sub_id):
                    # A gap: what follows would not be the reply as written.
                    await self._withhold("stream_gap")
                    continue
                event_session, turn_id, text, attempt = data
                if event_session != session_id or self._turns.get(turn_id) is False:
                    continue
                if kind == RESPONSE_END:
                    if self._open == turn_id:
                        self._open, self._text, self._shown = None, "", ""
                        self._response += 1
                    continue
                if self._open != turn_id:
                    # Recheck at each response: an input that joined before it was written is in its context.
                    own = await self._run_sync(partial(_holds_only, store, run_id, turn_id, self._delivery))
                    if own is None and not self._delivery:
                        continue  # Not admitted to a Delivery yet: not this Run's Turn.
                    self._turns[turn_id] = bool(own)
                    if not own:
                        if own is False:
                            await self._withhold("shared_turn")
                        continue
                    self._open, self._attempt = turn_id, attempt
                if attempt != self._attempt:
                    # The request was sent again: its response starts over.
                    self._attempt, self._text, shown, self._shown = attempt, "", self._shown, ""
                    if shown:
                        await self._emit({"event": "reset", "response": self._response})
                await self._show(text)
        except asyncio.CancelledError:
            raise
        except Exception:
            # The stream is an optional view; the Run's result still reaches the caller.
            logger.warning("Reply stream for Run %s stopped", run_id, exc_info=True)

    async def _withhold(self, reason: str) -> None:
        if not self._withheld:
            self._withheld = True
            await self._emit({"event": "withheld", "reason": reason})

    async def _show(self, delta: str) -> None:
        from core.reply_enhancer import strip_cut_controls

        self._text += delta
        if "<envelope" in self._text.lower():
            return  # Declarations are parsed from the whole reply; its result carries what is shown.
        # Silent blocks and a control cut mid-tag stay hidden, as on every surface.
        visible = strip_cut_controls(self._text)
        if len(visible) > len(self._shown) and visible.startswith(self._shown):
            await self._emit({"event": "delta", "response": self._response, "text": visible[len(self._shown):]})
            self._shown = visible
