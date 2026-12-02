"""Verify blind review through ingestion, voting and authorized event lookup."""

import json
import urllib.request
import uuid

from comparison_api import request


def run(base, token, prefix="/v1/agent-usage", other_token=None):
    session = "blind-" + str(uuid.uuid4())
    events = []
    for i, prompt in enumerate(("Define a byte.\nGive an example.", "Define a byte.", "Define a bit.")):
        exchange = f"{session}-{i}"
        for kind, role, text in [
            ("request", "user", prompt),
            ("response", "assistant", f"Answer {i}"),
        ]:
            events.append({
                "event_id": exchange + kind,
                "session_id": session,
                "response_id": exchange,
                "event_type": kind,
                "observed_at": f"2026-01-05T12:00:0{i}Z",
                "device": {"host_name": session, "platform": "linux"},
                "agent": {"name": "test-runner"},
                "llm": {"provider": "trial-provider", "model": f"trial-model-{i}"},
                "conversation": {
                    "completeness": "complete",
                    "entries": [{"role": role, "text": text}],
                },
            })
    # The second response follows a tool result, with its original question
    # still present in this exchange's complete captured input.
    events[2]["conversation"]["entries"].extend([
        {"role": "user", "text": "Give an example."},
        {"role": "tool_call", "text": "lookup()", "call_id": "lookup"},
        {"role": "tool_result", "text": "8 bits", "call_id": "lookup"},
    ])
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
    first, second, other = [r["id"] for r in responses]
    path = prefix + "/blind-reviews"

    def start(a, b, credential=token):
        return request(base, path, credential, {"responses": [a, b]})

    assert start(first, first)[0] == 400
    assert start(first, other)[0] == 400
    assert start(first, second, None)[0] == 401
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
