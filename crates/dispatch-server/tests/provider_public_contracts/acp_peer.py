"""Single-session ACP peer for the public contract tests. Input and output are JSON lines."""

import json
import sys


def receive(method=None):
    frame = json.loads(input())
    assert frame["jsonrpc"] == "2.0" and frame.get("method") == method, frame
    if method and method.startswith("session/"):
        assert frame["params"]["sessionId"] == "session-a", frame
    return frame


def send(**frame):
    print(json.dumps({"jsonrpc": "2.0", **frame}), flush=True)


def reply(request, **result):
    send(id=request["id"], result=result)


def chunk(text):
    send(method="session/update", params={
        "sessionId": "session-a",
        "update": {"sessionUpdate": "agent_message_chunk",
                   "content": {"type": "text", "text": text}},
    })


def prompt(expected):
    request = receive("session/prompt")
    message, = request["params"]["prompt"]
    assert message["type"] == "text" and message["text"].endswith(expected), request
    return request


def permission():
    send(id="permission-7", method="session/request_permission", params={
        "sessionId": "session-a",
        "toolCall": {"toolCallId": "edit-1", "kind": "edit", "title": "Edit README"},
        "options": [
            {"kind": "allow_always", "optionId": "persistent", "name": "Always"},
            {"kind": "allow_once", "optionId": "one-edit", "name": "Once"},
            {"kind": "reject_once", "optionId": "decline", "name": "Decline"},
        ],
    })
    response = receive()
    assert response["id"] == "permission-7", response
    outcome = response["result"]["outcome"]
    assert outcome["outcome"] == "selected", outcome
    return outcome["optionId"]


init = receive("initialize")
assert init["params"]["protocolVersion"] == 1
reply(init, protocolVersion=1, agentCapabilities={"loadSession": True})
session = json.loads(input())
if session["method"] == "session/load":
    # Sessions live only in the original process. A new child cannot load one.
    assert session["params"]["sessionId"] == "session-a"
    send(id=session["id"], error={"code": -32002, "message": "Session expired"})
    sys.exit(0)
assert session["method"] == "session/new" and session["params"]["cwd"]
reply(session, sessionId="session-a")

scenario = sys.argv[1]
current = prompt("Question 1")
if scenario == "pool":
    chunk("Hello ")
    chunk("there")
    reply(current, stopReason="end_turn")
    current = prompt("Question 2")
    chunk("Still here")
elif scenario == "permission":
    chunk(permission())
elif scenario in ("stop", "interrupt"):
    if scenario == "interrupt":
        assert permission() == "decline"
    else:
        chunk("Draft")
    receive("session/cancel")
    chunk("Stopped" if scenario == "interrupt" else " stopped")
    reply(current, stopReason="cancelled")
    sys.exit(0)
elif scenario == "steer":
    chunk("Draft")
    receive("session/cancel")
    reply(current, stopReason="cancelled")
    replacement = prompt("Revise")
    assert replacement["id"] != current["id"]
    current = replacement
    chunk("Revised")
elif scenario == "exit":
    chunk("Before exit")
    sys.exit(17)
else:
    raise AssertionError(scenario)

reply(current, stopReason="end_turn")
# Keep the session alive until its owner evicts it.
sys.stdin.read()
