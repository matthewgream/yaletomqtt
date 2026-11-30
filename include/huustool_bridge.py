# -----------------------------------------------------------------------------------------------------------------------------------------
# huustool_bridge: a bridge's requests over MQTT - the house's huustool protocol, for a bridge in Python (asyncio).
#
#   <prefix>/request    {"id":"…","op":"…",…its arguments}
#   <prefix>/response   {"id":"…","op":"…","ok":true,"result":{…},"ts":…} or {"id","op","ok":false,"error":"…","ts"}
#
# ping and describe are answered here; every other op by the bridge's own (an async function of the request, returning the result, or
# raising RequestError with the reason). The policy (requests=all|read|none, all by default) lets every op through, refuses the ops that
# write, or takes none. Each op that writes is logged, with its outcome. This file is copied, byte-identical, into each Python bridge
# (include/huustool_bridge.py); the C bridges have request_linux.h, the master of both is huusmon's.
# -----------------------------------------------------------------------------------------------------------------------------------------

import json
import os
import re
import socket
import time

PROTOCOL = 1
POLICIES = ("all", "read", "none")
# keys, secrets, tokens, passwords; and what a raw detail can carry that's personal or opens something: PINs (a keypad's codes), users,
# a push channel's id
SECRET = re.compile(r"key|secret|token|pass(word|wd)?$|credential|^pins?$|^users?$|pubsub", re.IGNORECASE)


class RequestError(Exception):
    """A request refused, with the reason (the response's error)."""


def redact(value):
    """A raw structure with anything secret-looking (keys, tokens, passwords) replaced: for an op that hands back raw data."""
    if isinstance(value, dict):
        return {k: ("(redacted)" if SECRET.search(str(k)) and v not in (None, "", [], {}) else redact(v)) for k, v in value.items()}
    if isinstance(value, list):
        return [redact(v) for v in value]
    return value


class Requests:
    """
    name     the bridge's name (ping's)
    publish  async (subtopic, payload) - the bridge's own publish, under its topic: "response" is published there
    ops      {op: {"args": "what it takes", "help": "what it does", "write": bool, "run": async (request) -> result}}
    policy   all, read (the writes refused) or none (nothing taken)
    ping     optional: () -> dict, the bridge's own for ping's answer (its connections)
    refused  optional: (op, error, request) - each refusal, for the bridge to note (an event, say)
    legacy   optional: (request) -> op, for a request without one (the bridge's older form)
    """

    def __init__(self, name, publish, ops, policy="all", ping=None, refused=None, legacy=None, log=print, debug=False):
        if policy not in POLICIES:
            raise ValueError(f"requests: one of {', '.join(POLICIES)} (not {policy!r})")
        self.name, self.publish, self.ops, self.policy = name, publish, ops, policy
        self.ping, self.refused, self.legacy, self.log, self.debug = ping, refused, legacy, log, debug
        self.started = time.time()

    @property
    def enabled(self):
        return self.policy != "none"

    def describe(self):
        builtins = {"ping": {"args": "", "help": "who and where the bridge is, how long it's been up, its connections"}, "describe": {"args": "", "help": "these"}}
        ops = []
        for op, spec in {**builtins, **self.ops}.items():
            entry = {"op": op, "args": spec.get("args", ""), "help": spec.get("help", ""), "write": bool(spec.get("write")) and self.policy == "all"}
            if spec.get("write") and self.policy != "all":
                entry["refused"] = True
            ops.append(entry)
        return {"ops": ops}

    def pinged(self):
        result = {"name": self.name, "host": socket.gethostname(), "pid": os.getpid(), "started": int(self.started), "uptime": int(time.time() - self.started), "requests": self.policy, "protocol": PROTOCOL}
        if self.ping:
            result.update(self.ping())
        return result

    async def handle(self, text):
        """A request's text, from <prefix>/request: answered on <prefix>/response."""
        if not self.enabled:
            return
        request, op, spec = None, None, None
        try:
            try:
                request = json.loads(text)
            except ValueError:
                raise RequestError("not JSON") from None
            if not isinstance(request, dict):
                raise RequestError("not a JSON object")
            op = request.get("op")
            if op is None and self.legacy:
                op = self.legacy(request)
            if not isinstance(op, str) or not op:
                raise RequestError("no op (describe lists them)")
            if op == "ping":
                result = self.pinged()
            elif op == "describe":
                result = self.describe()
            else:
                spec = self.ops.get(op)
                if spec is None:
                    raise RequestError(f"no op {op!r} (describe lists them)")
                if spec.get("write") and self.policy != "all":
                    raise RequestError(f"{op} writes, and this bridge takes no writes (requests={self.policy})")
                result = await spec["run"](request)
            response = {"ok": True, "result": result if result is not None else {}}
            if (spec and spec.get("write")) or self.debug:
                self.log(f"request: {text[:200]}: ok")
        except RequestError as e:
            response = {"ok": False, "error": str(e)}
        except Exception as e:  # noqa: BLE001 - whatever it was, it goes back as the reason
            response = {"ok": False, "error": f"{type(e).__name__}: {e}"}
        if not response["ok"]:
            self.log(f"request: {text[:200]}: refused: {response['error']}")
            if self.refused:
                self.refused(op, response["error"], request if isinstance(request, dict) else text[:200])
        head = {}
        if isinstance(request, dict) and "id" in request:
            head["id"] = request["id"]
        if op is not None:
            head["op"] = op
        await self.publish("response", {**head, **response, "ts": int(time.time())})
