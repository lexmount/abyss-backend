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
