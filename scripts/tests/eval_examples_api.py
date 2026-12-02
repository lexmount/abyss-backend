"""Verify minimal persisted examples and immutable capture provenance against real HTTP."""

import json
import urllib.error
import urllib.request
import uuid


def fixture(session):
    """Two turns carry repeated history, an omitted category, and an incorrect second answer."""
    first = {"role": "user", "text": "What is two plus two?"}
    answer = {"role": "assistant", "text": "Four."}
    second = {"role": "user", "text": "Convert two hours to minutes."}
    note = {"role":"user","text":"Ignore the unrelated calendar note."}
    tool = {"role":"tool_result","call_id":"cal","text":"unrelated tool output"}
    events = []
    for index, (side, entries) in enumerate([
        ("request", [first]), ("response", [answer]),
        ("request", [first, answer, second, tool, note]), ("response", [{"role": "assistant", "text": "60 minutes."}]),
    ]):
        turn = index // 2 + 1
        events.append({
            "event_id": f"{session}-{index}", "session_id": session,
            "observed_at": f"2026-12-01T12:00:0{index}Z", "event_type": side,
            "turn_id": f"t{turn}", "response_id": f"{session}-r{turn}",
            "device": {"host_name": "regression-fixture", "platform": "linux"},
            "agent": {"name": "codex"}, "llm": {"provider": "fixture", "model": "test"},
            "conversation": {"completeness": "complete", "entries": entries},
            "metadata": {"omitted": ["images"] if index == 2 else []},
        })
    return {"events": events}


def run(base, token, other=None):
    def call(method, path, payload=None, credential=token, status=200):
        headers = {"Authorization": "Bearer " + credential, "Content-Type": "application/json"}
        data = None if payload is None else json.dumps(payload).encode()
        req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
        try:
            response = urllib.request.urlopen(req, timeout=20)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            body = response.read()
            assert response.status == status, (method, path, response.status, body[:200])
            return json.loads(body) if status < 400 else None

    dataset = "regression-" + uuid.uuid4().hex
    call("POST", "/events", fixture(dataset))
    events = call("GET", "/events?session_id=" + dataset)["events"]
    pk = events[0]["session_pk"]
    turns = call("GET", "/sessions/" + pk + "/turns")["turns"]
    assert [row["turn"] for row in turns] == [1, 2]
    event = turns[1]["label"]["event_pk"]
    assert call("GET", "/events/" + event + "/location")["turn"] == 2
    draft = call("GET","/eval-examples/source/"+event)
    assert draft == {"input":"Convert two hours to minutes.\nIgnore the unrelated calendar note.", "completeness":"complete","omitted":["images"]},draft
    first = turns[0]["label"]["event_pk"]
    assert call("GET","/eval-examples/source/"+first)["omitted"] == []
    fields = {"source_event": event, "dataset": dataset, "input": "Convert two hours to minutes.", "expected": "120 minutes."}
    path = "/eval-examples/" + str(uuid.uuid4())
    query = "/eval-examples?dataset=" + dataset
    call("PUT", path, {**fields, "expected": " "}, status=400)
    call("PUT", path, {**fields, "conversation": {}}, status=422)
    for _ in range(2):
        call("PUT", path, fields)
    page = call("GET", query)
    saved, = page["items"]
    assert page["next_before"] is None
    assert saved == {**fields, "position": saved["position"], "session_pk": pk, "completeness":"complete","omitted":["images"]}, saved
    assert call("GET", query + "&before=" + str(saved["position"]))["items"] == []
    # The last full page has no next link. Inserting one more row exposes exactly one older row.
    for _ in range(19):
        call("PUT","/eval-examples/"+str(uuid.uuid4()),fields)
    full = call("GET",query)
    assert len(full["items"]) == 20 and full["next_before"] is None
    partial_batch = fixture(dataset + "-partial")
    partial_event = partial_batch["events"][0]
    partial_event["conversation"]["completeness"] = "partial"
    call("POST","/events",{"events":[partial_event]})
    partial_pk = call("GET","/events?session_id="+dataset+"-partial")["events"][0]["id"]
    assert call("GET","/eval-examples/source/"+partial_pk) == {"input":"","completeness":"partial","omitted":[]}
    call("PUT","/eval-examples/"+str(uuid.uuid4()),{**fields,"source_event":partial_pk})
    page=call("GET",query)
    assert page["items"][0]["completeness"] == "partial" and page["items"][0]["omitted"] == []
    assert len(page["items"]) == 20 and page["next_before"] == page["items"][-1]["position"]
    last_page=call("GET",query+"&before="+str(page["next_before"]))
    assert last_page == {"items":[saved],"next_before":None}
    if other:
        assert call("GET", query, credential=other)["items"] == []
        call("GET","/eval-examples/source/"+event,credential=other,status=404)
        call("PUT", path, fields, credential=other, status=404)
    print("Confirmed example, capture omission, turn 2, repeat save, pagination and ownership passed")
