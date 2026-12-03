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


def archive_fixtures(key):
    """Two tied multi-file responses behind several batches of newer unrelated responses."""
    events, _ = fixtures(key)
    template = events[-1]
    session = f"{key}-archive"
    common = dict(template, session_id=session, turn_id=session + "-turn", observed_at="2026-11-01T12:00:00Z")
    paths = []
    archive = []
    for batch in range(2):
        targets = [f"archive/batch-{batch}/report-{n:03}.csv" for n in range(36)]
        paths.extend(targets)
        patch = "*** Begin Patch\n" + "".join(f"*** Add File: {path}\n+trial\n" for path in targets) + "*** End Patch"
        response = f"{session}-patch-{batch}"
        archive.append(dict(common, event_id=response, response_id=response,
                            conversation={"completeness": "complete", "entries": [
                                {"role": "tool_call", "name": "apply_patch", "text": patch}]}))
    for n in range(97):
        event_id = f"{session}-unrelated-{n}"
        archive.append(dict(common, event_id=event_id, response_id=event_id,
                            observed_at="2026-11-02T12:00:00Z", conversation=template["conversation"]))
    return archive, paths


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
    archive, paths = archive_fixtures(key)
    assert api("/events", body={"events": archive})[0] == 200

    def query(params, credential=token):
        cursor, seen_cursors, results = {}, set(), []
        while True:
            status, page = api("/file-accesses?" + urllib.parse.urlencode({**params, **cursor}), credential)
            assert status == 200, status
            rows = [(e["session_id"], req["path"]) for e in page["events"] for req in e["requests"]]
            assert len(rows) <= params.get("limit", 25)
            results.extend(rows)
            cursor = page["next"]
            if not cursor:
                return results
            marker = tuple(sorted(cursor.items()))
            assert marker not in seen_cursors, "cursor did not advance"
            seen_cursors.add(marker)

    combined = {"q": "ArChIvE/BaTcH-", "operation": "write", "agent": "codex",
                "platform": "linux", "from": "2026-11-01T12:00:00Z", "to": "2026-11-03T00:00:00Z", "limit": 7}
    def current_archive(params, credential=token):
        return [path for session, path in query(params, credential) if session == key + "-archive"]

    assert sorted(current_archive(combined)) == sorted(paths)
    assert len(current_archive({**combined, "q": key.upper() + "-ARCHIVE"})) == len(paths)
    assert len(current_archive({**combined, "q": "APPLY_PATCH"})) == len(paths)
    assert not current_archive({**combined, "operation": "read"})
    assert not current_archive({**combined, "agent": "hermes"})
    assert not current_archive({**combined, "platform": "windows"})
    assert not current_archive({**combined, "from": "2026-10-01T00:00:00Z", "to": "2026-11-01T12:00:00Z"})
    assert not current_archive({**combined, "from": "2026-11-01T12:00:00.000000001Z"})
    assert len(current_archive({**combined, "to": "2026-11-01T12:00:00.000000001Z"})) == len(paths)
    assert not current_archive({**combined, "q": "%_%"})
    if other_token:
        assert not current_archive(combined, other_token)
        assert not any(session.startswith(key + "-") for session, _ in query({}, other_token))
    edge = dict(archive[0], event_id=key + "-edge", session_id=key + "-edge", response_id=key + "-edge",
                conversation={"completeness":"complete", "entries":[
                    {"role":"tool_call", "name":"apply_patch",
                     "text":"*** Begin Patch\n*** Environment ID: local\n*** Update File: ΟΣΑ  data.txt   \n@@\n-old\n\n *** Add File: context only\n+new\n*** Add File: archive/edge.rs\n+trial\n*** Delete File: cache/\n*** End Patch"},
                    {"role":"tool_call", "name":"exec_command", "text":json.dumps({"cmd":"bash sample.sh","workdir":"/project"})},
                    {"role":"tool_call", "name":"exec_command", "text":json.dumps({"cmd":"sh ./local.sh","workdir":"/project"})},
                    {"role":"tool_call", "name":"exec_command", "text":json.dumps({"cmd":"./scripts/check.sh sample.txt","workdir":"/project"})},
                    {"role":"tool_call", "name":"exec_command", "text":json.dumps({"cmd":"scripts/check.sh input.txt","workdir":"/project"})},
                    {"role":"tool_call", "name":"exec_command", "text":json.dumps({"cmd":"/usr/bin/bash bare.sh","workdir":"/project"})},
                    {"role":"tool_call", "name":"exec_command", "text":json.dumps({"cmd":"/usr/bin/node scripts/check.js","workdir":"/project"})},
                ]})
    windows = dict(events[1], event_id=key+"-windows-paths", session_id=key+"-windows", response_id=key+"-windows-paths",
                   device={"host_name":"windows-path-check", "platform":"windows"},
                   conversation={"completeness":"complete","entries":[
                       {"role":"tool_call", "name":"Read", "text":json.dumps({"file_path": path})}
                       for path in ["C:", r"\\nas\team", "C:notes.txt", r"\\nas\team\notes.txt"]]})
    posix = dict(events[1], event_id=key+"-posix-paths", session_id=key+"-posix", response_id=key+"-posix-paths",
                 conversation={"completeness":"complete","entries":[
                     {"role":"tool_call", "name":"Read", "text":json.dumps({"file_path": "/tmp/name\\"})}]})
    assert api("/events", body={"events": [edge, windows, posix]})[0] == 200
    assert [p for _, p in query({"q": key+"-posix"})] == ["/tmp/name\\"]
    assert [p for _, p in query({"q": key+"-windows"})] == ["C:notes.txt", r"\\nas\team\notes.txt"]
    assert [p for _, p in query({"q": key + "-edge", "limit": 1})] == [
        "ΟΣΑ  data.txt", "archive/edge.rs", "sample.sh", "/project/./local.sh", "/project/./scripts/check.sh",
        "/project/scripts/check.sh", "bare.sh", "/project/scripts/check.js"]
    for term in ("ΟΣ", "οσ", "ος"):
        assert [path for session, path in query({"q": term}) if session == key + "-edge"] == ["ΟΣΑ  data.txt"]
    # Wire format captured from Codex CLI 0.172.0 on macOS, with synthetic file content.
    session = key + "-code-mode"
    calls = [
        'text(await tools.exec_command({cmd:"cat input.txt"}))',
        r'text(await tools.apply_patch("*** Begin Patch\n*** Add File: output.txt\n+trial\n*** End Patch"))',
        'text(await tools.exec_command({cmd:"python3 check.py"}))',
        'if (false) text(await tools.exec_command({cmd:"cat unused.txt"}))',
    ]
    live = dict(archive[0], session_id=session, event_id=session, response_id=session,
                agent={"name": "codex"}, device={"host_name": "trial", "platform": "macos"},
                event_type="response", conversation={"completeness": "complete", "entries": [
                    {"role":"tool_call","name":"exec","text":s} for s in calls]})
    assert api("/events", body={"events":[live]})[0] == 200
    for op,path in [("read","input.txt"),("write","output.txt"),("execute","check.py")]:
        assert query({"q":session,"operation":op}) == [(session,path)]
    if other_token:
        assert not query({"q":session},other_token)
    print("File access HTTP checks passed: real Codex code-mode read, patch and execute shapes; ignored conditional branch.",flush=True)
    print("File access HTTP checks passed: contextual Unicode, observed shell names, environment headers and empty patch context.")
    for invalid in ("limit=0", "limit=101", "offset=1", "operation=unknown", "from=2026-12-01T00:00:00Z&to=2026-11-01T00:00:00Z"):
        assert api("/file-accesses?" + invalid)[0] == 400
    print("File access HTTP checks passed: 72 matching files across tied multi-file responses, 97 sparse responses, combined filters, deep search and isolation.")
    print("File access HTTP checks passed: attribution, read/write/execute, failed request, replay, scope and cursor.")
