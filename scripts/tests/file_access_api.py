"""Exercise the owner-scoped file request feed through ingestion and event locations."""

import json
import urllib.error
import urllib.parse
import urllib.request
import uuid


def fixtures(key):
    scenarios = [
        ("claude-code", "macos", "Read", {"file_path": "/trial/input.txt"}, "read", "/trial/input.txt"),
        ("hermes", "linux", "write_file", {"path": "out/report.txt", "content": "draft"}, "write", "out/report.txt"),
        ("codex", "linux", "exec_command", {"cmd": "python3 'scripts/check one.py'"}, "execute", "scripts/check one.py"),
        ("deepseek-harness", "windows", "read", {"file_path": "C:\\trial\\missing.txt"}, "read", "C:\\trial\\missing.txt"),
        ("codex", "linux", "apply_patch", "*** Begin Patch\n*** Add File: src/new.rs\n+// file\n*** End Patch", "write", "src/new.rs"),
        ("codex", "linux", "exec_command", {"cmd": "python3 'check  one.py'", "workdir": "/trial/first"}, "execute", "/trial/first/check  one.py"),
        ("codex", "linux", "exec_command", {"cmd": "python3 'check  one.py'", "workdir": "/trial/second"}, "execute", "/trial/second/check  one.py"),
    ]
    events, expected = [], {}
    for index, (agent, platform, tool, args, operation, path) in enumerate(scenarios):
        session = f"{key}-{agent}-{index}"
        call = {"role": "tool_call", "name": tool, "call_id": f"call-{index}", "text": args if isinstance(args, str) else json.dumps(args)}
        entries = [
            [{"role": "user", "text": "Inspect the trial fixture."}],
            [call],
            [call, {"role": "tool_result", "call_id": call["call_id"], "text": "File not found" if index == 3 else "OK"}],
            [{"role": "assistant", "text": "Discuss /trial/ordinary-mention.txt."}],
        ]
        for step, contents in enumerate(entries):
            event = {"event_id": f"{session}-{step}", "session_id": session,
                     "response_id": f"{session}-r{step // 2}", "turn_id": f"{session}-turn",
                     "agent": {"name": agent}, "device": {"host_name": "trial", "platform": platform},
                     "llm": {"model": "fixture", "provider": "fixture"},
                     "event_type": "response" if step % 2 else "request",
                     "observed_at": f"2026-12-01T14:{index:02}:{step:02}Z",
                     "conversation": {"entries": contents, "completeness": "complete"}}
            events.append(event)
            if step == 1:
                expected[session] = (agent, platform, event["observed_at"], tool, operation, path)
    return events, expected


def run(base, token, prefix, other_token=None):
    def api(path, credential=token, body=None):
        headers = {"Content-Type": "application/json"}
        if credential:
            headers["Authorization"] = "Bearer " + credential
        req = urllib.request.Request(base + prefix + path, headers=headers,
                                     data=json.dumps(body).encode() if body else None)
        try:
            with urllib.request.urlopen(req, timeout=30) as res:
                return res.status, json.load(res)
        except urllib.error.HTTPError as err:
            return err.code, None

    key = "file-request-" + uuid.uuid4().hex
    events, expected = fixtures(key)
    # More than a scan page at a tied timestamp checks continuation through nonmatches.
    filler = events[-1]
    for index in range(33):
        events.append(dict(filler, event_id=f"{key}-f{index}", observed_at="2026-12-01T15:00:00Z"))
    assert api("/events", body={"events": events})[0] == 200
    assert api("/file-accesses", None)[0] == 401
    assert api("/file-accesses?before_id=" + str(uuid.uuid4()))[0] == 400
    seen = {}
    url = "/file-accesses"
    while url:
        code, page = api(url)
        assert code == 200, code
        for event in page["events"]:
            session = event["session_id"]
            if session not in expected:
                continue
            assert session not in seen, "replayed request history duplicated the call"
            agent, platform, time, tool, op, path = expected[session]
            assert (event["agent"], event["platform"], event["observed_at"]) == (agent, platform, time)
            assert event["requests"] == [{"operation": op, "path": path, "tool": tool}]
            code, location = api("/events/" + event["event_pk"] + "/location")
            assert code == 200 and location["session_pk"] == event["session_pk"]
            assert event["turn"] == location["turn"] == 1
            seen[session] = event["event_pk"]
        url = "/file-accesses?" + urllib.parse.urlencode(page["next"]) if page["next"] else None
    assert seen.keys() == expected.keys()
    if other_token:
        assert api("/file-accesses", other_token) == (200, {"events": [], "next": None})
    print("File access HTTP checks passed: attribution, read/write/execute, failed request, replay, scope and cursor.")
