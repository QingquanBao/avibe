"""``vibe agent run --stream``: a Run's own reply, as its Turn writes it.

The sync tests cover the finished result; none covers text that reaches the
caller before the Turn ends, which Turn's text a Run may show, or a stream
that closes before its result.
"""
from __future__ import annotations

import asyncio
import json
import pytest
from sqlalchemy import update

from core import reply_stream
from storage import message_deliveries as deliveries
from storage.models import agent_runs
from tests.test_delegation_safety_net import (  # noqa: F401 - the harness fixture is used by name
    _accept, _finish, _person_input, _send, _steer_turn, harness,
)


def _events(chunks: list[bytes]) -> list[dict]:
    return [json.loads(line) for line in b"".join(chunks).splitlines() if line]


async def _until(predicate, timeout=5.0):
    async def wait():
        while not predicate():
            await asyncio.sleep(0.01)
    await asyncio.wait_for(wait(), timeout)


@pytest.mark.asyncio
@pytest.mark.parametrize("ending", ["result", "steer", "disconnect"])
async def test_stream_shows_only_its_own_reply_while_the_turn_writes_it(harness, monkeypatch, ending):
    from core.control_requests import new_request
    from core.internal_server import create_app
    from vibe import cli

    h = harness
    h.service.controller.vibe_agent_store = None
    h.service.controller.scheduled_task_service = h.service
    app = create_app(h.service.controller)
    seen = {}
    enqueued = asyncio.Event()
    loop = asyncio.get_running_loop()

    def enqueue(args, *, caller_env, invocation_cwd, agent_store, request_store, run_id, hub_agent_reader=None):
        run = _send(h, run_id=run_id)
        seen["run"], seen["turn"] = run, _accept(h, run, finish=False)
        loop.call_soon_threadsafe(enqueued.set)
        return {"ok": True, "run": {"id": run_id, "session_id": "sesB"}}, None

    monkeypatch.setattr(cli, "_enqueue_agent_run", enqueue)
    payload = new_request("agent.run", {"sync_run": True, "stream_run": True, "message": "hi"}).to_payload()
    chunks: list[bytes] = []
    disconnected = asyncio.Event()
    first = True

    async def receive():
        nonlocal first
        if first:
            first = False
            return {"type": "http.request", "body": json.dumps(payload).encode(), "more_body": False}
        await disconnected.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        if message["type"] == "http.response.start":
            seen["content_type"] = dict(message["headers"]).get(b"content-type")
        elif message.get("body"):
            chunks.append(message["body"])

    scope = {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"}, "http_version": "1.1",
             "method": "POST", "scheme": "http", "path": "/internal/control", "raw_path": b"/internal/control",
             "query_string": b"", "headers": [(b"content-type", b"application/json")],
             "server": ("localhost", 80), "client": ("localhost", 123)}
    request = asyncio.create_task(app(scope, receive, send))
    await asyncio.wait_for(enqueued.wait(), 5)
    run, turn = seen["run"], seen["turn"]

    reply_stream.publish_delta("sesC", turn, "Another Session")
    reply_stream.publish_delta("sesB", "turn_earlier", "An earlier Turn of the same Session")
    reply_stream.publish_delta("sesB", turn, "Hello")
    reply_stream.publish_delta("sesB", turn, " there.<sil")
    reply_stream.publish_delta("sesB", turn, "ent>not for anyone</silent>")
    reply_stream.publish_response_end("sesB", turn)
    reply_stream.publish_delta("sesB", turn, "Draft", attempt=0)
    reply_stream.publish_delta("sesB", turn, "Second answer.", attempt=1)
    await _until(lambda: len(_events(chunks)) == 5)
    # All of it arrived while the Run's Turn is still open.
    assert h.requests.get_run(run.id)["status"] == "running"
    assert seen["content_type"] == b"application/x-ndjson"
    assert _events(chunks) == [
        {"event": "delta", "response": 0, "text": "Hello"},
        {"event": "delta", "response": 0, "text": " there."},
        {"event": "delta", "response": 1, "text": "Draft"},
        {"event": "reset", "response": 1},
        {"event": "delta", "response": 1, "text": "Second answer."},
    ]

    if ending == "disconnect":
        disconnected.set()
        await asyncio.wait_for(asyncio.gather(request, return_exceptions=True), 5)
        assert reply_stream.bus.subscriber_count() == 0
        assert not h.service.sync_waiting_run_ids
        # Closing the stream ended the wait, not the Run.
        assert h.requests.get_run(run.id)["status"] == "running"
        _finish(h, turn, [run])
        assert h.requests.get_run(run.id)["status"] == "succeeded"
        return

    if ending == "steer":
        reply_stream.publish_response_end("sesB", turn)
        with h.engine.begin() as conn:
            _steer_turn(conn, turn, [_person_input(conn, platform="avibe")])
        reply_stream.publish_delta("sesB", turn, "An answer that is also the person's")
        await _until(lambda: len(_events(chunks)) == 6)
        assert _events(chunks)[5] == {"event": "withheld", "reason": "shared_turn"}
    with h.engine.begin() as conn:
        conn.execute(update(agent_runs).where(agent_runs.c.id == run.id).values(result_text="Second answer."))
    _finish(h, turn, [run])
    await asyncio.wait_for(request, 10)
    events = _events(chunks)
    result = events[-1]
    assert result["event"] == "result" and result["result"]["exit_code"] == 0
    assert [event["event"] for event in events[:-1]].count("delta") == 4
    shown = result["result"]["payload"]["run"]
    if ending == "steer":
        assert "Second answer." not in json.dumps(shown)
        assert shown["result_withheld_reason"] == "person_input"
    else:
        assert shown["result_text"] == "Second answer."
    assert reply_stream.bus.subscriber_count() == 0


def test_turn_holds_only_names_the_turn_its_input_started(harness):
    h = harness
    mine, other = _send(h), _send(h, sender="sesC")
    own_turn = _accept(h, mine, finish=False)
    with h.engine.connect() as conn:
        assert deliveries.turn_holds_only(conn, own_turn, "msg_" + mine.id) is True
        assert deliveries.turn_holds_only(conn, own_turn, "msg_" + other.id) is None
    _accept(h, other, into_turn=own_turn)
    with h.engine.connect() as conn:
        assert deliveries.turn_holds_only(conn, own_turn, "msg_" + mine.id) is False


@pytest.mark.parametrize("argv,sent", [
    (["--stream"], {"sync_run": True, "stream_run": True}),
    (["--stream", "--sync"], {"sync_run": True, "stream_run": True}),
    (["--sync"], {"sync_run": True}),
    ([], {"sync_run": False}),
])
def test_stream_is_a_sync_wait_on_the_wire(monkeypatch, capsys, argv, sent):
    """An older controller rejects an unknown key, so only a stream sends one."""
    from vibe import cli, internal_client

    calls = []

    def stream(payload, *, timeout):
        calls.append(payload["arguments"])
        yield {"event": "delta", "response": 0, "text": "Hel"}
        yield {"event": "delta", "response": 0, "text": "lo"}
        yield {"event": "result", "result": {"version": 1, "execution": "completed", "exit_code": 0,
                                             "payload": {"ok": True, "kind": "agent_run", "run": {"id": "r1"}}}}

    def request(payload, *, timeout):
        calls.append(payload["arguments"])
        return {"version": 1, "execution": "completed", "exit_code": 0,
                "payload": {"ok": True, "kind": "agent_run", "run": {"id": "r1"}}}

    monkeypatch.setattr(internal_client, "control_stream_sync", stream)
    monkeypatch.setattr(internal_client, "control_request_sync", request)
    args = cli.build_parser().parse_args(["agent", "run", "--bot", "main", *argv, "--message", "hi"])
    assert cli.cmd_agent_run(args) == 0
    [arguments] = calls
    assert {key: arguments.get(key) for key in sent} == sent
    assert ("stream_run" in arguments) is ("stream_run" in sent)
    if "stream_run" in sent:
        lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
        assert lines == [
            {"event": "delta", "response": 0, "text": "Hel"},
            {"event": "delta", "response": 0, "text": "lo"},
            {"event": "result", "ok": True, "kind": "agent_run", "run": {"id": "r1"}},
        ]


def test_a_stream_keeps_the_sync_rules(in_process_cli_control, monkeypatch, capsys):
    from vibe import cli, internal_client

    def stream(payload, *, timeout):
        # The in-process service answers before any delta: the refusal is its only event.
        yield {"event": "result", "result": internal_client.control_request_sync(payload, timeout=timeout)}

    monkeypatch.setattr(internal_client, "control_stream_sync", stream)
    args = cli.build_parser().parse_args(
        ["agent", "run", "--session-id", "sesB", "--stream", "--no-reply", "--message", "hi"])
    assert cli.cmd_agent_run(args) == 1
    [result] = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert result["event"] == "result" and result["code"] == "invalid_no_reply_policy"
