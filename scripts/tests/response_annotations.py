"""Exercise response range persistence through the authenticated HTTP API."""
import argparse
import json
from pathlib import Path
import urllib.error
import urllib.request
import uuid


def run(base, headers, session):
    def request(path, payload=None, status=200):
        data = json.dumps(payload).encode() if payload is not None else None
        req = urllib.request.Request(base + path, data, {**headers, "Content-Type": "application/json"})
        try:
            response = urllib.request.urlopen(req, timeout=20)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            assert response.status == status, (path, response.status, status)
            return json.load(response)

    text = "📝 Check the total.\nCheck the total."
    body = {"completeness": "partial", "entries": [
        {"role": "reasoning", "text": "Working notes."},
        {"role": "assistant", "text": text},
    ]}
    event = {
        "event_id": session + "-response", "session_id": session,
        "observed_at": "2026-12-02T00:00:00Z", "event_type": "response",
        "agent": {"name": "codex", "version": "review"},
        "device": {"host_name": "annotation-review", "platform": "linux", "os_version": "test"},
        "llm": {"provider": "openai", "model": "review"},
        "response_id": session + "-answer", "conversation": body,
        "token_usage": {"output_tokens": 8}, "metadata": {},
    }
    ingest = request("/events", {"events": [event]})
    assert ingest["accepted"] + ingest["duplicates"] == 1
    sessions = request("/sessions?page_size=100")["items"]
    pk = next(item["session_pk"] for item in sessions if item["session_id"] == session)
    row = request("/events?session_pk=" + pk)["events"][0]
    event_path = "/events/" + row["id"]
    path = event_path + "/annotations"
    start = len(text[:text.rindex("Check")].encode("utf-16-le")) // 2
    note = {"entry_index": 1, "start_offset": start, "end_offset": start + len("Check the total."), "note": "Verify the second total."}
    for patch in ({"entry_index": 0}, {"start_offset": 1}, {"end_offset": 900}, {"note": " "}):
        request(path, {**note, **patch}, status=400)
    request(path, note)
    request(path, note)
    assert request(path) == [note]
    assert request(event_path)["conversation"] == body
    print("PASS: second occurrence, retry, role, surrogate, bounds, blank note, original conversation")
    return pk, row["id"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", required=True)
    parser.add_argument("--credential-file", required=True, type=Path)
    parser.add_argument("--cookie", action="store_true")
    args = parser.parse_args()
    credential = args.credential_file.read_text().strip()
    auth = {"Cookie": "abyss_session=" + credential} if args.cookie else {"Authorization": "Bearer " + credential}
    run(args.base_url, auth, "annotation-" + uuid.uuid4().hex)
