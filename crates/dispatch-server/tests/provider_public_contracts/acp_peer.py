"""Single-session ACP peer for the public contract tests. Input and output are JSON lines."""

import json
import os
import sys


# Preserve the outstanding prompt ID across permission replies and cancel notifications.
request_id = None


def receive(*methods):
    global request_id
    frame = json.loads(input())
    if "method" in frame and "id" in frame:
        request_id = frame["id"]
    assert frame["jsonrpc"] == "2.0", frame
    method = frame.get("method")
    assert method in methods, (methods, frame)
    if method and method.startswith("session/") and method != "session/new":
        assert frame["params"]["sessionId"] == "session-a", frame
    return frame


def send(**frame):
    print(json.dumps({"jsonrpc": "2.0", **frame}), flush=True)


def reply(request, **result):
    send(id=request["id"], result=result)


def update(session_update, **fields):
    send(method="session/update", params={
        "sessionId": "session-a",
        "update": {"sessionUpdate": session_update, **fields},
    })


def chunk(text):
    update("agent_message_chunk", content={"type": "text", "text": text})


def prompt(expected):
    request = receive("session/prompt")
    message, = request["params"]["prompt"]
    assert message["type"] == "text" and message["text"].endswith(expected), request
    return request


def permission(allow_once=True):
    options = [
        {"kind": "allow_always", "optionId": "persistent", "name": "Always"},
        {"kind": "reject_once", "optionId": "decline", "name": "Decline"},
    ]
    if allow_once:
        options.append({"kind": "allow_once", "optionId": "one-edit", "name": "Once"})
    send(id="permission-7", method="session/request_permission", params={
        "sessionId": "session-a",
        "toolCall": {"toolCallId": "edit-1", "kind": "edit", "title": "Edit README"},
        "options": options,
    })
    response = receive(None)
    assert response["id"] == "permission-7", response
    outcome = response["result"]["outcome"]
    assert outcome["outcome"] == "selected", outcome
    return outcome["optionId"]


def handshake(cursor):
    init = receive("initialize")
    assert init["params"]["protocolVersion"] == 1, init
    capabilities = {
        "fs": {"readTextFile": False, "writeTextFile": False},
        "terminal": False,
    }
    if cursor:
        capabilities["_meta"] = {"parameterizedModelPicker": True}
    assert init["params"]["clientCapabilities"] == capabilities, init
    reply(init, protocolVersion=1, agentCapabilities={"loadSession": True},
          authMethods=[{"id": "cursor_login"}] if cursor else [])
    if cursor:
        auth = receive("authenticate")
        assert auth["params"] == {"methodId": "cursor_login"}, auth
        reply(auth)
    session = receive("session/new", "session/load")
    assert session["params"]["cwd"] == os.getcwd(), session
    assert session["params"]["mcpServers"] == [], session
    return session


def run(scenario):
    cursor = scenario in ("cursor", "invalid-model")
    session = handshake(cursor)
    loaded = session["method"] == "session/load"
    if loaded and scenario != "exit":
        # Only the crash recovery scenario supports loading in a new process.
        send(id=session["id"], error={"code": -32002, "message": "Session expired"})
        return
    if cursor:
        reply(session, sessionId="session-a", configOptions=[{"id": "model", "currentValue": "auto"}])
        model = receive("session/set_config_option")
        assert model["params"] == {
            "sessionId": "session-a", "configId": "model", "value": "gpt-5",
        }, model
        if scenario == "invalid-model":
            send(id=model["id"], error={"code": -32602, "message": "Invalid model value"})
            return
        reply(model, configOptions=[{"id": "model", "currentValue": "gpt-5"}])
    else:
        reply(session, sessionId="session-a")

    if scenario == "cwd":
        current = prompt(("Question 1", "Question 2"))
        chunk(os.getcwd())
    elif scenario == "exit":
        if not loaded:
            current = prompt("Question 1")
            chunk(os.getcwd())
            reply(current, stopReason="end_turn")
            prompt("Question 2")
            chunk("Before exit")
            sys.exit(17)
        current = prompt("Question 3")
        chunk(os.getcwd())
    else:
        current = prompt("Question 1")
        if scenario == "pool":
            chunk("Hello ")
            chunk("there")
            reply(current, stopReason="end_turn")
            current = prompt("Question 2")
            chunk("Still here")
        elif scenario == "cursor":
            update("tool_call", toolCallId="read-7", kind="read", title="Read README",
                   status="in_progress")
            update("tool_call_update", toolCallId="read-7", status="completed", summary="Read OK")
            update("usage_update", used=321, size=8192)
            chunk("Ready")
        elif scenario == "refusal":
            reply(current, stopReason="refusal")
            return
        elif scenario in ("permission", "missing-once"):
            chunk(permission(allow_once=scenario != "missing-once"))
        elif scenario in ("stop", "interrupt"):
            if scenario == "interrupt":
                assert permission() == "decline"
            else:
                chunk("Draft")
            receive("session/cancel")
            chunk("Stopped" if scenario == "interrupt" else " stopped")
            reply(current, stopReason="cancelled")
            return
        elif scenario == "steer":
            chunk("Draft")
            receive("session/cancel")
            reply(current, stopReason="cancelled")
            replacement = prompt("Revise")
            assert replacement["id"] != current["id"]
            current = replacement
            chunk("Revised")
        else:
            raise AssertionError(scenario)

    reply(current, stopReason="end_turn")
    # Stay alive for pooling until EOF. No scenario accepts another prompt here.
    unexpected = receive("session/prompt")
    raise AssertionError(f"unexpected reuse in {scenario}: {unexpected}")


try:
    run(sys.argv[1])
except EOFError:
    pass
except Exception as error:
    send(id=request_id, error={"code": -32603, "message": f"ACP peer: {error!r}"})
