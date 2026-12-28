"""Check the optional runtime estimate through ingestion and the summary API."""

from datetime import datetime, timedelta, timezone
import json
from urllib.parse import urlencode
from urllib.request import Request, urlopen
import uuid


def run(base, token, prefix="/v1/agent-usage", other_token=None):
    key = "runtime-" + str(uuid.uuid4())
    origin = datetime(2026, 1, 2, tzinfo=timezone.utc)

    def at(ms):
        return (origin + timedelta(milliseconds=ms)).isoformat()

    events = []

    def add(identity, start, end, session=key, model="alpha", platform="linux"):
        for side, ms in [("request", start), ("response", end)]:
            if ms is not None:
                events.append({
                    "event_id": f"{key}-{len(events)}",
                    "session_id": session,
                    "response_id": identity,
                    "observed_at": at(ms),
                    "device": {"host_name": key, "platform": platform},
                    "agent": {"name": "codex"},
                    "llm": {"provider": "openai", "model": model},
                    "event_type": side,
                })

    # A nested call, an overlap, then gaps of exactly five seconds, just
    # over five seconds and nearly one hour. Only the first gap contributes.
    add("outer", 0, 10000)
    add("nested", 1000, 2000)
    add("overlap", 9000, 11000)
    add("bridge", 16000, 17000)
    add("split", 22001, 23001)
    add("later", 3600000, 3612000)
    add("orphan", 4000000, None)
    add("reversed", 5000000, 4900000)
    add(None, 6100000, 6200000)
    # Whitespace-only identities must not turn an idle hour into a call.
    for blank in ("\t", "\r\n", " \t\u00a0\u2002\u3000\n"):
        add(blank, 7200000, 10800000)
    add("ambiguous", 6300000, 6400000)
    add("ambiguous", 6500000, None)
    # Reusing an identity in another session does not join those sessions.
    add("outer", 0, 2345, key + "-parallel", "beta", "windows")
    events.reverse()  # Deliver the above calls out of order.
    # One native session can move to a new device. Its last device cannot
    # determine membership in an earlier time window or model scope.
    moving = key + "-moving"
    add("mac", 0, 8000, moving, key + "-mac", "macos")
    add("win", 10000, 20000, moving, key + "-win", "windows")
    def call(identity):
        return {"role": "tool_call", "call_id": identity, "name": "exec", "text": "{}"}

    def result(identity, text=""):
        return {"role": "tool_result", "call_id": identity, "text": text}

    def tool(session, at_ms, side, entries, **fields):
        add(None, at_ms if side == "request" else None, at_ms if side == "response" else None,
            key + session, platform=fields.pop("platform", "linux"))
        events[-1].update(conversation={"completeness": "complete", "entries": entries}, **fields)

    # Two parallel tools, a nested model call and a retransmission. A request
    # carrying history can contain both stale and genuinely new results.
    combined = key + "-combined"
    add("before", 0, 1000, combined)
    events[-1]["conversation"] = {"completeness": "complete", "entries": [call("x"), call("y")]}
    add("during", 8000, 9000, combined)
    add("after", 21000, 22000, combined)
    events[-2]["conversation"] = {
        "completeness": "complete",
        "entries": [call("x"), call("y"), result("x"), result("y")],
    }
    tool("-combined", 50000, "request", [result("x")])
    tool("-timed", 1000, "response", [call("x"), call("y")])
    tool("-timed", 3601000, "request", [
        result("x", "Chunk ID: a42f\nWall time: 7.125 seconds\nOutput:"),
        result("y", "Wall time: 2 seconds\nOutput:\nWall time: 3600 seconds"),
    ])
    tool("-limit", 600000, "request", [result("x")])
    tool("-limit", 0, "response", [call("x")])
    tool("-late", 0, "response", [call("x")])
    tool("-late", 600001, "request", [result("x", "Output:\nWall time: 5 seconds")])
    tool("-late", 700000, "request", [result("x", "Wall time: 7 seconds")])
    tool("-invalid", 1000, "response", [call(x) for x in ["x", "x", "old", " \t", "mixed"]])
    tool("-invalid", 21000, "request", [
        result("old"), {"role": "assistant", "text": "history"}, result("x"), result(" \t"),
    ])
    tool("-invalid", 24000, "request", [result("mixed"), {"role": "user", "text": "new turn"}])
    tool("-invalid", 1000, "response", [call("z")], turn_id="one")
    tool("-invalid", 21000, "request", [result("z")], turn_id="two")
    tool("-invalid", 1000, "response", [call("child")], subagent_id="a")
    tool("-invalid", 21000, "request", [result("child")], subagent_id="b")
    tool("-moved", 1000, "response", [call("x")])
    tool("-moved", 11000, "request", [result("x")], platform="macos")
    tool("-moved", 31000, "request", [result("x")])
    # Independent Agents overlap in wall time. One Agent also works in
    # multiple sessions, including a tool-only session.
    add("other", 0, 8500, key + "-other", platform="macos")
    for event in events[-2:]:
        event["agent"]["name"] = "claude-code"
    add("incomplete", 0, None, key + "-incomplete")
    events[-1]["agent"]["name"] = "cursor"
    headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json"}
    upload = Request(base + prefix + "/events", json.dumps({"events": events}).encode(), headers)
    with urlopen(upload, timeout=20) as reply:
        assert json.load(reply)["accepted"] == len(events)

    def get(path, credential=token, **options):
        url = base + prefix + path + "?" + urlencode(options, doseq=True)
        with urlopen(Request(url, headers={"Authorization": "Bearer " + credential}), timeout=20) as reply:
            return json.load(reply)

    def summary(**options):
        return get("/summary", **{"session_id": key, "include_runtime": "true", **options})

    field = "estimated_runtime_ms"
    chart = {"session_id": [combined, key + "-timed", key + "-other", key + "-incomplete"],
             "group_by": "agent"}
    agents = summary(**chart)
    assert agents[field] == 37625
    assert {row["agent_name"]: row.get(field) for row in agents["rows"]} == {
        "codex": 29125, "claude-code": 8500, "cursor": None,
    }
    assert summary(**chart, limit=1)[field] == 37625
    assert summary(**chart, platform="macos")["rows"][0][field] == 8500
    assert summary(**chart, agent_name="codex", to=at(22001))["rows"][0][field] == 22000
    for options in ({"group_by": "agent,model"}, {"include_runtime": "false"}):
        assert all(field not in row for row in summary(**{**chart, **options})["rows"])
    if other_token:
        assert not summary(**chart, credential=other_token)["rows"]
    assert summary(session_id=combined)[field] == 22000
    assert summary(session_id=combined, to=at(21000))[field] == 2000
    assert summary(session_id=key + "-timed")[field] == 7125
    assert summary(session_id=key + "-limit")[field] == 600000
    for suffix in ("-late", "-invalid"):
        assert field not in summary(session_id=key + suffix)
    assert summary(session_id=key + "-moved")[field] == 10000
    assert field not in summary(session_id=key + "-moved", platform="linux")
    assert field not in summary(session_id=key + "-moved", **{"from": at(1001)})
    assert field not in summary(session_id=key + "-timed", event_type="response")
    if other_token:
        assert field not in summary(session_id=combined, credential=other_token)
    print("runtime: parallel tools, explicit durations, replay, idle cutoff and scope passed")
    assert summary()[field] == 30000
    assert summary(to=at(3600000))[field] == 18000
    assert summary(session_id=[key, key + "-parallel"], group_by="model", limit=1)[field] == 32345
    assert summary(session_id=[key, key + "-parallel"], llm_model="beta")[field] == 2345
    assert field not in summary(**{"from": at(3600001)})
    assert field not in summary(event_type="request")
    assert field not in summary(fields="token_usage")
    assert field not in summary(include_runtime="false")
    # One Agent and provider running concurrently on two operating systems.
    sessions = [key, key + "-parallel"]
    scope = {"session_id": sessions, "agent_name": "codex", "llm_provider": "openai"}
    assert summary(**scope, platform="windows", to=at(3000))[field] == 2345
    assert summary(**scope, platform="linux")[field] == 30000
    assert field not in summary(**scope, platform="macos")
    grouped = summary(**scope, platform=["linux", "windows"], group_by="platform")
    assert grouped[field] == 32345
    assert {row["platform"] for row in grouped["rows"]} == {"linux", "windows"}
    assert all(not row.get("host_name") and not row.get("os_version") for row in grouped["rows"])
    page = get("/events", **scope, fields="list", platform="windows", limit=1, offset=1)
    assert [event["session_id"] for event in page["events"]] == [sessions[1]]
    assert not get("/events", **scope, platform="macos")["events"]
    picker = get("/sessions", platform="windows", agent_name="codex", llm_model="beta")
    assert sessions[1] in {item["session_id"] for item in picker["items"]}
    assert all(item["platform"] == "windows" for item in picker["items"])
    assert not get("/sessions", platform=key)["total_sessions"]
    earlier = {"platform": "macos", "llm_model": key + "-mac", "to": at(9000)}
    assert summary(session_id=moving, **earlier)[field] == 8000
    candidates = get("/sessions", **earlier)
    assert candidates["total_sessions"] == 1
    moved = candidates["items"][0]
    assert moved["platform"] == "macos" and moved["session_id"] == moving
    keys = [moved["session_pk"], str(uuid.uuid4())]
    assert get("/sessions", session_pk=keys, platform="macos", to=at(9000))["total_sessions"] == 1
    assert not get("/sessions", session_pk=keys, platform="windows", to=at(9000))["items"]
    assert not get("/sessions", session_pk=keys, platform="windows", llm_model=key + "-mac")["items"]
    later = get("/sessions", session_pk=keys, platform="windows", **{"from": at(10000)})
    assert later["total_sessions"] == 1 and later["items"][0]["platform"] == "windows"
    assert summary(session_id=moving, platform="windows")[field] == 10000
    if other_token:
        assert not get("/sessions", other_token, session_pk=keys, platform="windows")["items"]
        assert field not in summary(credential=other_token)
        assert not summary(**scope, credential=other_token, platform="windows")["rows"]
    print("runtime: overlap, gaps, operating system filters, device moves, session boundaries and projections passed")
