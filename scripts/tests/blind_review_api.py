"""Verify blind review through ingestion, voting and authorized event lookup."""

import json
import urllib.request
import uuid

from comparison_api import request


def run(base, token, prefix="/v1/agent-usage", other_token=None):
    session = "blind-" + str(uuid.uuid4())
    events = []
    question = "Define a byte.\nGive an example."

    def exchange(i, entries, output, parent=None):
        for kind, content in (("request", entries), ("response", output)):
            event = {
                "event_id": f"{session}-{i}-{kind}",
                "session_id": session,
                "response_id": f"{session}-{i}",
                "event_type": kind,
                "observed_at": f"2026-01-05T12:00:0{i}Z",
                "device": {"host_name": session, "platform": "linux"},
                "agent": {"name": "test-runner"},
                "llm": {"provider": "trial-provider", "model": f"trial-model-{i}"},
                "conversation": {"completeness": "complete", "entries": content},
            }
            if kind == "request" and parent is not None:
                event["previous_response_id"] = f"{session}-{parent}"
            events.append(event)

    def message(role, text, **extra):
        return {"role": role, "text": text, **extra}

    def answer(i):
        return [message("assistant", f"Answer {i}")]

    parts = [message("user", line) for line in question.splitlines()]
    call = message("tool_call", "lookup()", call_id="lookup")
    result = message("tool_result", "8 bits", call_id="lookup")
    exchange(0, [message("user", question)], answer(0))
    exchange(1, [*parts, call, result], answer(1))
    exchange(2, [message("user", "Define a bit.")], answer(2))
    exchange(3, parts, [call])
    # An interleaved branch has its own question and tool call.
    exchange(4, [message("user", "Another question?")],
             [message("tool_call", "other()", call_id="other")])
    exchange(5, [result], answer(5), parent=3)
    exchange(6, [message("tool_result", "unknown", call_id="missing")], answer(6))
    exchange(7, [message("tool_result", "other", call_id="other")], answer(7), parent=4)
    exchange(8, [result], answer(8))  # Unique call identity, no response pointer.
    exchange(9, [message("tool_result", "cycle", call_id="cycle")], answer(9), parent=9)
    status, result = request(base, prefix + "/events", token, {"events": events})
    assert status == 200, (status, result)
    query = urllib.request.Request(
        base + prefix + "/events?session_id=" + session,
        headers={"Authorization": "Bearer " + token},
    )
    with urllib.request.urlopen(query, timeout=20) as response:
        rows = json.load(response)["events"]
    responses = sorted(
        (r for r in rows if r["session_id"] == session and r["event_type"] == "response"),
        key=lambda r: r["event_id"],
    )
    first, second, other, _, _, continuation, unknown, sibling, inferred, cycle = [r["id"] for r in responses]
    path = prefix + "/blind-reviews"

    def start(a, b, credential=token):
        return request(base, path, credential, {"responses": [a, b]})

    assert start(first, first)[0] == 400
    assert start(first, other)[0] == 400
    assert start(first, second, None)[0] == 401
    for connected in (continuation, inferred):
        status, linked = start(first, connected)
        assert status == 200 and linked["question"] == question, (status, linked)
        assert set(linked["answers"]) == {"Answer 0", "Answer 5" if connected == continuation else "Answer 8"}
    for unrelated in (unknown, sibling, cycle):
        assert start(first, unrelated)[0] == 400
    for choice in ("a", "b", "tie"):
        status, review = start(first, second)
        assert status == 200, (status, review)
        assert set(review) == {"id", "question", "answers"}
        assert set(review["answers"]) == {"Answer 0", "Answer 1"}
        assert review["question"] == "Define a byte.\nGive an example."
        vote = path + "/" + review["id"] + "/vote"
        if other_token:
            assert start(first, second, other_token)[0] == 404
            assert request(base, vote, other_token, {"choice": choice})[0] == 404
        status, decision = request(base, vote, token, {"choice": choice})
        assert status == 200 and decision["choice"] == choice, (status, decision)
        assert len(decision["sources"]) == 2
        for answer, source in zip(review["answers"], decision["sources"]):
            i = int(answer[-1])
            assert source == {
                "event_pk": responses[i]["id"],
                "session_pk": responses[i]["session_pk"],
                "provider": "trial-provider",
                "model": f"trial-model-{i}",
            }
        assert request(base, vote, token, {"choice": choice}) == (200, decision)
        changed = "b" if choice == "a" else "a"
        assert request(base, vote, token, {"choice": changed})[0] == 404
    print("Blind reviews passed for A, B and tie, source mapping and immutable retries.")
