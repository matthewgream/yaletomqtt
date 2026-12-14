#!/usr/bin/env python3

# -----------------------------------------------------------------------------------------------------------------------------------------
# yaletomqtt: Yale Home locks (e.g. a Yale Doorman L3 with its Connect Wi-Fi bridge) to MQTT and back, through Yale's cloud.
#
# The locks' state and activity come from Yale Home's API (api.aaecosystem.com) and its websocket push, through yalexs - the library
# Home Assistant's Yale integration is built on - used the way that integration uses it. Yale Home only accepts OAuth, for Home
# Assistant's registered app, through Nabu Casa's account-link service: this does the same, without Home Assistant or a Nabu Casa
# account. Once: --authorize, and sign in with the Yale Home account at the link it prints; the tokens are kept, and refreshed, in
# the token file.
#
# And, with bluetooth=read|all, over this machine's own Bluetooth (yale_bluetooth.py): its own reading of each lock in reach, beside
# Yale's and published on the same topics - so that a Wi-Fi bridge that's offline, or Yale itself, isn't missed.
#
#   <topic>/locks/<id>   retained, each lock: {"id","name","house_id","model","state":"locked|unlocked|locking|unlocking|jammed|unknown",
#                        "door":"open|closed|unknown|disabled","battery":0-100,"bridge":"online|offline","ts"}
#                        with Bluetooth also "bluetooth":"online|offline" and "route":"bluetooth|bridge|null" (where the state's from)
#                        - every lock at start: a subscription gets them all, then their changes; and each refresh, read afresh
#                        and published changed or not (a lock left alone says nothing for days)
#   <topic>/events       each operation: {"type":"lock","lock","id","action","state","by","method","ts"}, from Yale's log (who, how);
#                        each door change: {"type":"door","lock","id","door","action","ts"};
#                        a state the lock reported with no operation behind it in Yale's log (its bridge back, a turn while it
#                        was away): {"type":"state","lock","id","state","was","ts"} (with "route":"bluetooth", seen over that alone); the bridge: {"type":"bridge","lock","id","bridge","ts"};
#                        and {"type":"request","ok":false,"error"} for a refused request
#   <topic>/status       retained: online (connected to Yale, push running) / offline - and afresh each refresh, its beat: a
#                        status said once, at the connection, is gone from a few days' archive
#   <topic>/request      {"id":"…","op":"lock"|"unlock","lock":<id or name>} ("lock" may be left out when there's only one); the
#                        older {"lock":…,"action":"lock"|"unlock"} still works. And ping, describe, refresh (each lock's detail
#                        afresh), log (Yale's activity log), detail (a lock's raw detail, its keys redacted) - huustool's yale
#   <topic>/response     {"id","op","ok":true,"result":{…}} or {"id","op","ok":false,"error"}; a refusal is an event too
#
# Settings: a key=value config file (--config <file>, default yaletomqtt.cfg), each also a --key value flag:
#   mqtt-server=mqtt://localhost mqtt-client=yaletomqtt mqtt-topic=yale token-file=/var/lib/yaletomqtt/tokens.json debug=false
#   refresh=21600 (seconds: each lock afresh and the status, on the clock - UTC 00:00, 06:00, 12:00, 18:00 - changed or not)
#   requests=all (read: lock and unlock refused; none: no requests) mqtt-username= mqtt-password= (the broker's login, if it has one)
#   bluetooth=none (read: the locks' state over Bluetooth too; all: lock and unlock as well, Bluetooth first, then the bridge)
#   bluetooth-adapter= (hci0, say; the default one) bluetooth-poll=900 bluetooth-connected=false (true: the link kept)
#   bluetooth-file=/var/lib/yaletomqtt/bluetooth.json (the locks' addresses and keys, from Yale; root only)
# -----------------------------------------------------------------------------------------------------------------------------------------

import asyncio
import contextlib
import gc
import json
import logging
import os
import secrets
import signal
import sys
import time
from pathlib import Path
from typing import NamedTuple
from urllib.parse import urlparse

import aiohttp
import aiomqtt
from yalexs.activity import ACTIVITY_ACTION_STATES, ActivityType, LockOperationActivity
from yalexs.authenticator_common import Authentication, AuthenticationState
from yalexs.const import Brand
from yalexs.lock import LockDoorStatus, LockOperation, LockStatus
from yalexs.manager.const import CONF_BRAND
from yalexs.manager.data import YaleXSData
from yalexs.manager.gateway import Gateway
from yalexs.util import get_latest_activity, update_lock_detail_from_activity

from include.huustool_bridge import RequestError, Requests, redact

CONFIG_FILE_DEFAULT = "yaletomqtt.cfg"
ACCOUNT_LINK = "account-link.nabucasa.com"  # Nabu Casa's OAuth account linking, as Home Assistant's cloud uses it
SERVICE = "yale"
TOKEN_MARGIN = 120  # refresh this many seconds before the access token expires
CHECK_INTERVAL = 60  # look for a change nothing signalled
DETAIL_INTERVAL = 900  # re-read each lock's detail (its bridge, battery) this often - yalexs on its own does it once a day
LOOKUP_DELAY = 6  # a push that says only what state a lock is in: by then Yale's log has the operation behind it, if there was one
LOOKUP_WINDOW = 60  # an operation in the log this close to the push is the one behind it
RECONNECT_MIN, RECONNECT_MAX = 10, 600
EVENTS_QUEUED = 1000  # events kept while the broker is away
REQUEST_TIMEOUT = 60  # a lock operation with no answer by then is reported as failed

# -----------------------------------------------------------------------------------------------------------------------------------------
# -----------------------------------------------------------------------------------------------------------------------------------------


def config_load(argv):
    flags, i = {}, 1
    while i < len(argv):
        if argv[i].startswith("--"):
            key = argv[i][2:]
            if i + 1 < len(argv) and not argv[i + 1].startswith("--"):
                flags[key] = argv[i + 1]
                i += 1
            else:
                flags[key] = "true"
        i += 1
    file = flags.pop("config", CONFIG_FILE_DEFAULT)
    config = {}
    try:
        for line in Path(file).read_text().splitlines():
            text = line.strip()
            if text and not text.startswith("#") and "=" in text:
                key, value = text.split("=", 1)
                config[key.strip()] = value.strip()
    except OSError as e:
        print(f"config: could not load '{file}': {e}", file=sys.stderr)
    config.update(flags)
    secret = lambda k: any(w in k for w in ("pass", "token", "secret", "key"))  # in the startup line only as set
    print(f"config: file='{file}', " + ", ".join(f"{k}='{'(set)' if secret(k) and v else v}'" for k, v in config.items()))
    return config


config = config_load(sys.argv)
MQTT_SERVER = config.get("mqtt-server", "mqtt://localhost")
MQTT_CLIENT = config.get("mqtt-client", "yaletomqtt")
TOPIC = config.get("mqtt-topic", "yale")
TOKEN_FILE = Path(config.get("token-file", "/var/lib/yaletomqtt/tokens.json"))
DEBUG = config.get("debug", "false") in ("true", "1")
REQUESTS = config.get("requests", "all")
REFRESH = max(int(config.get("refresh", "21600")), 60)
MQTT_USERNAME = config.get("mqtt-username", "")
MQTT_PASSWORD = config.get("mqtt-password", "")
BLUETOOTH = config.get("bluetooth", "none")
if BLUETOOTH not in ("none", "read", "all"):
    raise SystemExit(f"config: bluetooth: one of none, read, all (not {BLUETOOTH!r})")
BLUETOOTH_ADAPTER = config.get("bluetooth-adapter", "")
BLUETOOTH_POLL = max(int(config.get("bluetooth-poll", "900")), 60)
BLUETOOTH_CONNECTED = config.get("bluetooth-connected", "false") in ("true", "1")
BLUETOOTH_FILE = Path(config.get("bluetooth-file", "/var/lib/yaletomqtt/bluetooth.json"))
BLUETOOTH_TIMEOUT = 20  # lock or unlock over Bluetooth: no answer by then, and the bridge is tried
LOCAL_INTERVAL = 15  # with Bluetooth: look for a lock gone out of reach
SAME_WINDOW = 30  # the same change, told by both routes within this: one event
LOG_LIMIT = 50  # a log request: at most this many activities

logging.basicConfig(level=logging.DEBUG if DEBUG else logging.WARNING, format="%(name)s: %(message)s")
logging.getLogger("yalexs.api_async").setLevel(logging.INFO)  # its debug is Yale's answers whole: a lock's offline key is in them
log = print


def now():
    return int(time.time())


# -----------------------------------------------------------------------------------------------------------------------------------------
# the tokens: from Nabu Casa's account linking, once (--authorize); then refreshed through it, and kept in the token file (root only)
# -----------------------------------------------------------------------------------------------------------------------------------------


class TokenError(Exception):
    pass


class Tokens:
    def __init__(self, path):
        self.path = path
        self.data = json.loads(path.read_text()) if path.exists() else None
        self._lock = asyncio.Lock()

    @property
    def access_token(self):
        return self.data["access_token"]

    def set(self, tokens):
        data = {**(self.data or {}), **tokens}
        if "expires_in" in tokens:
            data["expires_at"] = time.time() + float(tokens["expires_in"])
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        temporary = self.path.with_suffix(".new")
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as f:
            json.dump(data, f)
        os.replace(temporary, self.path)
        self.data = data

    async def ensure_valid(self, session):
        async with self._lock:
            if self.data is None:
                raise TokenError(f"no tokens in {self.path}: run with --authorize first")
            if self.data.get("expires_at", 0) - TOKEN_MARGIN > time.time():
                return
            if not self.data.get("refresh_token"):
                raise TokenError("the access token has expired and there's no refresh token: run with --authorize again")
            async with session.post(
                f"https://{ACCOUNT_LINK}/refresh_token/{SERVICE}",
                json={"refresh_token": self.data["refresh_token"]},
                timeout=aiohttp.ClientTimeout(total=30),
            ) as response:
                if response.status >= 400:
                    raise TokenError(f"token refresh: HTTP {response.status}: {(await response.text())[:200]}")
                tokens = await response.json()
            self.set(tokens)
            log(f"yale: access token refreshed, valid for {int(self.data['expires_at'] - time.time())}s")


async def authorize():
    async with aiohttp.ClientSession() as session:
        async with session.ws_connect(f"https://{ACCOUNT_LINK}/v1") as ws:
            await ws.send_json({"service": SERVICE})
            response = await ws.receive_json(timeout=30)
            if "error" in response:
                raise SystemExit(f"authorize: {response['error']}")
            log("authorize: open this link and sign in with the Yale Home account (waiting up to 15 minutes):")
            log(f"\n    {response['authorize_url']}\n")
            response = await ws.receive_json(timeout=900)
            if "error" in response:
                raise SystemExit(f"authorize: {response['error']}")
    Tokens(TOKEN_FILE).set(response["tokens"])
    log(f"authorize: done - the tokens are in {TOKEN_FILE}")


# Home Assistant's YaleGateway, with these tokens in place of its OAuth session
class TokenGateway(Gateway):
    def __init__(self, config_path, session, tokens):
        super().__init__(config_path, session)
        self._tokens = tokens

    async def async_get_access_token(self):
        await self._tokens.ensure_valid(self._aiohttp_session)
        return self._tokens.access_token

    async def async_refresh_access_token_if_needed(self):
        await self._tokens.ensure_valid(self._aiohttp_session)

    async def async_authenticate(self):
        await self._tokens.ensure_valid(self._aiohttp_session)
        self.authentication = Authentication(AuthenticationState.AUTHENTICATED, None, None, None)
        return self.authentication


# Home Assistant's YaleData: the offline (Bluetooth) key goes to the Bluetooth route, or is only noted - never logged
class YaleData(YaleXSData):
    learn = None  # the Bluetooth route's, if there is one: a lock's address and key

    def async_offline_key_discovered(self, detail):
        if self.learn:
            self.learn(detail)
            return
        log(f"yale: {detail.device_name}: an offline key is available (slot {detail.offline_slot}) - for a local, Bluetooth route")

    async def refresh_detail(self, lock_id):  # yalexs's own refresh, which keeps the pushed lock and door state; it runs it only daily
        await self._async_refresh_device_detail_by_id(lock_id)


# -----------------------------------------------------------------------------------------------------------------------------------------
# the locks: state as Home Assistant's lock and door sensor make it, from each lock's detail and its latest activities
# -----------------------------------------------------------------------------------------------------------------------------------------


STATES = {
    LockStatus.LOCKED: "locked",
    LockStatus.UNLOCKED: "unlocked",
    LockStatus.UNLATCHED: "unlocked",
    LockStatus.LOCKING: "locking",
    LockStatus.UNLOCKING: "unlocking",
    LockStatus.UNLATCHING: "unlocking",
    LockStatus.JAMMED: "jammed",
}


def method_of(activity):
    if not isinstance(activity, LockOperationActivity):
        return None
    for method, flag in (
        ("autolock", activity.operated_autorelock),
        ("keypad", activity.operated_keypad),
        ("tag", activity.operated_tag),
        ("remote", activity.operated_remote),
        ("manual", activity.operated_manual),
    ):
        if flag:
            return method
    return "mobile" if activity.operated_by else None  # neither who nor how: a push of the lock's state, not an operation


class Near(NamedTuple):  # a lock by its id and name, as yalexs's are asked for
    device_id: str
    device_name: str


class Bridge:
    def __init__(self):
        self.data = None
        self.states = {}  # lock id -> the last published state
        self.seen = {}  # (lock id, kind) -> the latest activity's start time
        self.online = False
        self.events = asyncio.Queue(maxsize=EVENTS_QUEUED)
        self.mqtt = None  # the connected client, if any
        self.pending = set()  # lock operations under way
        self.gateway = None
        self.detail_at = {}  # lock id -> when its detail was last read
        self.newest = {}  # lock id -> the start of the newest operation published, or there at start: older ones aren't news
        self.status_was = None  # the last published
        self.cloud = {}  # with Bluetooth: lock id -> its state from Yale, and since when
        self.told = {}  # with Bluetooth: (lock id, kind) -> the last change it told, and when: the same one from Yale isn't news
        self.tasks = set()
        self.local = None
        if BLUETOOTH != "none":
            from yale_bluetooth import LocalLocks  # only here: without it, its library needn't be installed

            self.local = LocalLocks(BLUETOOTH_FILE, self.local_changed, self.local_refused, BLUETOOTH_ADAPTER, BLUETOOTH_POLL, BLUETOOTH_CONNECTED, log)
        self.requests = Requests(
            "yaletomqtt",
            self.publish,
            {
                "refresh": {"help": "each lock's detail afresh from Yale, and published", "run": self.op_refresh},
                "lock": {"args": "lock (id or name; only one: may be left out)", "help": "lock it", "write": True, "run": lambda r: self.operate(r, "lock")},
                "unlock": {"args": "lock (id or name; only one: may be left out)", "help": "unlock it", "write": True, "run": lambda r: self.operate(r, "unlock")},
                "log": {"args": f"lock, limit (1..{LOG_LIMIT}, 10)", "help": "Yale's activity log for the lock: who did what, how", "run": self.op_log},
                "detail": {"args": "lock", "help": "the lock's raw detail from Yale (its keys redacted)", "run": self.op_detail},
            },
            REQUESTS,
            ping=self.ping,
            refused=lambda op, error, request: self.event({"type": "request", "ok": False, "error": error, "request": request}),
            legacy=lambda r: r.get("action") if r.get("action") in ("lock", "unlock") else None,
            log=log,
            debug=DEBUG,
        )

    # ---- publishing

    async def publish(self, subtopic, payload, retain=False):
        if self.mqtt is not None:
            try:
                await self.mqtt.publish(f"{TOPIC}/{subtopic}", payload if isinstance(payload, str) else json.dumps(payload), retain=retain)
            except aiomqtt.MqttError as e:
                log(f"mqtt: publish {subtopic}: {e}")

    def event(self, payload):
        payload = {**payload, "ts": payload.get("ts", now())}
        if DEBUG:
            log(f"event: {json.dumps(payload)}")
        try:
            self.events.put_nowait(payload)
        except asyncio.QueueFull:
            pass

    # online: connected to Yale - or, with Bluetooth, a lock reached without it
    async def status(self, online):
        self.online = online
        self.status_was = online or bool(self.local and self.local.online)
        await self.publish("status", "online" if self.status_was else "offline", retain=True)

    # ---- state

    def latest(self, lock_id, types):
        return self.data.activity_stream.get_latest_device_activity(lock_id, types)

    def lock_state(self, lock_id):
        if self.local is None:
            return self.cloud_state(lock_id)
        return self.merged(lock_id, self.cloud_state(lock_id) if self.data is not None else None)

    def cloud_state(self, lock_id):
        detail = self.data.get_device_detail(lock_id)
        lock_activity = self.latest(lock_id, {ActivityType.LOCK_OPERATION})
        without_operator = self.latest(lock_id, {ActivityType.LOCK_OPERATION_WITHOUT_OPERATOR})
        if latest := get_latest_activity(without_operator, lock_activity):
            update_lock_detail_from_activity(detail, latest)
        # a bridge activity has no time check of its own in yalexs: an old one would undo a fresh read of the detail
        if (bridge := self.latest(lock_id, {ActivityType.BRIDGE_OPERATION})) and bridge.activity_start_time.timestamp() > self.detail_at.get(lock_id, 0):
            update_lock_detail_from_activity(detail, bridge)
        if door := self.latest(lock_id, {ActivityType.DOOR_OPERATION}):
            update_lock_detail_from_activity(detail, door)
        state = STATES.get(detail.lock_status, "unknown")
        door = detail.door_state.value if detail.doorsense and isinstance(detail.door_state, LockDoorStatus) else "disabled"
        return {
            "id": lock_id,
            "name": detail.device_name,
            "house_id": detail.house_id,
            "model": detail.model,
            "state": state,
            "door": door,
            "battery": round(detail.battery_level) if detail.battery_level is not None else None,
            "bridge": None if detail.bridge is None else ("online" if detail.bridge_is_online else "offline"),
        }

    # Yale's state and Bluetooth's, as one. The one that can see the lock; both can and differ: the one that has the later word (and
    # Bluetooth, if that's Yale's, is asked to look again). Yale not connected: what it last said of the lock, but not its state
    def merged(self, lock_id, cloud):
        near = self.local.get(lock_id)
        reached = cloud is not None and cloud["bridge"] != "offline" and cloud["state"] != "unknown"
        if cloud is not None:
            said = (cloud["state"], cloud["door"], reached)
            if self.cloud.get(lock_id, {}).get("said") != said:
                self.cloud[lock_id] = {"said": said, "at": time.time()}
            self.cloud[lock_id]["state"] = cloud
        elif lock_id in self.cloud:
            cloud = {**self.cloud[lock_id]["state"], "state": "unknown", "bridge": "offline"}
            if cloud["door"] != "disabled":
                cloud["door"] = "unknown"
        else:
            known = near.known
            cloud = {"id": lock_id, "name": known["name"], "house_id": known["house_id"], "model": known["model"], "state": "unknown", "door": "unknown" if known["door_sensor"] else "disabled", "battery": None, "bridge": "offline"}
        online = bool(near and near.online)
        route = "bridge" if reached else None
        if online:
            door = near.door if cloud["door"] != "disabled" else "disabled"
            if not reached or (near.state, door) == (cloud["state"], cloud["door"]) or near.read_at >= self.cloud[lock_id]["at"]:
                route = "bluetooth"
                cloud = {**cloud, "state": near.state, "door": door}
            else:
                near.ask()
        if near and near.battery is not None and (cloud["battery"] is None or (online and not reached)):
            cloud = {**cloud, "battery": near.battery}  # the two reckon it differently: the bridge's, while there is one
        return {**cloud, "bluetooth": "online" if online else "offline", "route": route}

    async def update(self, lock_id, force=False):
        state = self.lock_state(lock_id)
        before = self.states.get(lock_id)
        if force or before != state:
            self.states[lock_id] = state
            await self.publish(f"locks/{lock_id}", {**state, "ts": now()}, retain=True)
            if before and DEBUG:
                log(f"state: {state['name']}: {state['state']}, door {state['door']}")
        if before and state["bridge"] is not None and before.get("bridge") != state["bridge"]:
            log(f"yale: {state['name']}: its bridge is {state['bridge']}")
            self.event({"type": "bridge", "lock": state["name"], "id": lock_id, "bridge": state["bridge"]})
        if self.local:
            if before and before.get("bluetooth") != state["bluetooth"]:
                log(f"bluetooth: {state['name']}: {'in reach, and read' if state['bluetooth'] == 'online' else 'out of reach'}")
                self.event({"type": "bluetooth", "lock": state["name"], "id": lock_id, "bluetooth": state["bluetooth"]})
            if (self.online or self.local.online) != self.status_was:
                await self.status(self.online)
        if self.data is not None:
            self.activities(lock_id, state, before)

    async def refresh(self, lock_id):
        self.detail_at[lock_id] = time.time()
        try:
            await self.data.refresh_detail(lock_id)
        except Exception as e:  # noqa: BLE001 - the next one may do
            log(f"yale: reading {lock_id}: {type(e).__name__}: {e}")

    # new activities since the last look: events (who, how) - at start just remembered, not replayed
    def activities(self, lock_id, state, before=None, replay=True):
        for kind, types in (
            ("lock", {ActivityType.LOCK_OPERATION, ActivityType.LOCK_OPERATION_WITHOUT_OPERATOR}),
            ("door", {ActivityType.DOOR_OPERATION}),
        ):
            activity = self.latest(lock_id, types)
            if activity is None:
                continue
            started = activity.activity_start_time.timestamp()
            if self.seen.get((lock_id, kind), 0) >= started:
                continue
            self.seen[(lock_id, kind)] = started
            if not replay:
                if kind == "lock":
                    self.newest[lock_id] = started
                continue
            if kind == "lock":
                if activity.was_pushed and method_of(activity) is None:  # the lock's state, pushed: who and how are in Yale's log
                    asyncio.get_running_loop().create_task(self.lookup(lock_id, started, before["state"] if before else None))
                elif started > self.newest.get(lock_id, 0):
                    self.operation(lock_id, state, activity)
            elif self.was_told(lock_id, "door", getattr(ACTIVITY_ACTION_STATES.get(activity.action), "value", None), started):
                continue
            elif not (activity.was_pushed and before and before["door"] == state["door"]):  # not the same door state again
                self.event({"type": "door", "lock": state["name"], "id": lock_id, "door": state["door"], "action": activity.action, "ts": int(started)})

    def operation(self, lock_id, state, activity):
        started = activity.activity_start_time.timestamp()
        self.newest[lock_id] = max(self.newest.get(lock_id, 0), started)
        by = activity.operated_by if isinstance(activity, LockOperationActivity) else None
        left = STATES.get(ACTIVITY_ACTION_STATES.get(activity.action), state["state"])  # the state it left, not the one now: it may have moved on
        if self.was_told(lock_id, "lock", left, started):
            return
        self.event({"type": "lock", "lock": state["name"], "id": lock_id, "action": activity.action, "state": left, "by": by, "method": method_of(activity), "ts": int(started)})

    # a pushed state, without who or how: the operation behind it from Yale's log (yalexs keeps that only if it's timed after the
    # push), or - none there - the lock reporting its state (its bridge back, say), published only if it isn't the one known
    async def lookup(self, lock_id, pushed_at, was):
        await asyncio.sleep(LOOKUP_DELAY)
        if self.data is None:
            return
        try:
            token = await self.gateway.async_get_access_token()
            found = await self.gateway.api.async_get_house_activities(token, self.data.get_device_detail(lock_id).house_id, limit=10)
        except Exception as e:  # noqa: BLE001 - then it's reported as a state
            log(f"yale: looking up the operation behind a pushed state: {type(e).__name__}: {e}")
            found = []
        operations = sorted(
            (a for a in found if isinstance(a, LockOperationActivity) and a.device_id == lock_id and abs(a.activity_start_time.timestamp() - pushed_at) <= LOOKUP_WINDOW),
            key=lambda a: a.activity_start_time,
        )
        state = self.states.get(lock_id) or self.lock_state(lock_id)
        for activity in operations:
            if activity.activity_start_time.timestamp() > self.newest.get(lock_id, 0):
                self.operation(lock_id, state, activity)
        if not operations and was is not None and was != state["state"]:
            self.event({"type": "state", "lock": state["name"], "id": lock_id, "state": state["state"], "was": was, "ts": int(pushed_at)})

    # ---- Bluetooth's changes: published as Yale's are, and their events

    def spawn(self, coroutine):
        task = asyncio.get_running_loop().create_task(coroutine)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    def tell(self, lock_id, kind, value):
        self.told[(lock_id, kind)] = value, time.time()

    def was_told(self, lock_id, kind, value, at):
        told = self.told.get((lock_id, kind))
        return told is not None and told[0] == value and abs(told[1] - at) <= SAME_WINDOW

    def learn(self, detail):
        self.local.learn({
            "id": detail.device_id,
            "name": detail.device_name,
            "house_id": detail.house_id,
            "model": detail.model,
            "door_sensor": bool(detail.doorsense),
            "address": detail.mac_address,
            "serial": detail.serial_number,
            "key": detail.offline_key,
            "slot": detail.offline_slot,
        })  # fmt: skip

    def local_refused(self, lock_id):
        if self.data is not None:
            self.spawn(self.refresh(lock_id))  # its detail, with the key as it is now: learn has it

    def local_changed(self, near, state_was, door_was):
        lock_id = near.known["id"]
        published = self.states.get(lock_id)
        self.spawn(self.update(lock_id))
        if door_was != near.door and "unknown" not in (door_was, near.door) and published and published["door"] not in ("disabled", near.door):
            self.tell(lock_id, "door", near.door)
            self.event({"type": "door", "lock": near.name, "id": lock_id, "door": near.door, "action": "dooropen" if near.door == "open" else "doorclosed"})
        if near.state in ("locked", "unlocked") and published and published["state"] not in ("unknown", near.state):
            settled = published["state"] if published["state"] in ("locked", "unlocked", "jammed") else {"locked": "unlocked", "unlocked": "locked"}[near.state]
            if self.was_told(lock_id, "lock", near.state, time.time()):
                return  # a request's own
            if self.data is not None and published["bridge"] == "online":
                self.spawn(self.lookup(lock_id, time.time(), settled))  # who and how: in Yale's log, if its bridge has passed it on
            else:
                self.event({"type": "state", "lock": near.name, "id": lock_id, "state": near.state, "was": settled, "route": "bluetooth"})

    # what nothing signals: a lock gone out of reach; and the refresh's beat, while Yale isn't connected to do it
    async def local_forever(self):
        next_refresh = (int(time.time()) // REFRESH + 1) * REFRESH
        while True:
            await asyncio.sleep(LOCAL_INTERVAL)
            clock = time.time() >= next_refresh
            if clock:
                next_refresh = (int(time.time()) // REFRESH + 1) * REFRESH
            if self.data is not None and self.online:
                clock = False  # run_yale's
            for lock_id in list(self.local.locks):
                await self.update(lock_id, force=clock)
            if clock:
                await self.status(self.online)

    def changed(self, lock_id):
        loop = asyncio.get_running_loop()
        state = self.states.get(lock_id)
        if state and state["bridge"] == "offline" and time.time() - self.detail_at.get(lock_id, 0) > CHECK_INTERVAL:
            loop.create_task(self.refresh(lock_id))  # word from a lock whose bridge reads offline: it may be back
        loop.create_task(self.update(lock_id))

    # ---- requests (huustool's protocol): lock, unlock, refresh, log, detail; ping's own part

    def ping(self):
        locks = [{"name": st["name"], "id": lock_id, "state": st["state"], "bridge": st["bridge"]} for lock_id, st in self.states.items()]
        link = {"yale": {"ok": self.online, "connected": self.data is not None, "push": None if self.data is None else bool(self.data.push_updates_connected)}, "locks": locks}
        if self.local:
            link["bluetooth"] = self.local.describe()
        return {"link": link}

    def choose(self, r, near=False):  # near: the locks known to Bluetooth will do, without Yale
        if self.data is not None:
            locks = list(self.data.locks)
        elif near and self.local and self.local.locks:
            locks = [Near(x.known["id"], x.name) for x in self.local.locks.values()]
        else:
            raise RequestError("not connected to Yale yet")
        if r.get("lock") is not None:
            want = str(r["lock"]).lower()
            matches = [x for x in locks if x.device_id.lower() == want or (x.device_name or "").lower() == want]
        else:
            matches = locks if len(locks) == 1 else []
        if len(matches) != 1:
            raise RequestError(f'no single lock {r.get("lock", "")!r} (there\'s: {", ".join(f"{x.device_name} [{x.device_id}]" for x in locks)})')
        return matches[0]

    # over Bluetooth: its result; or None, for the bridge to be asked. Refused by the lock itself (jammed): that's the answer
    async def operate_near(self, lock, action):
        near = self.local.get(lock.device_id) if self.local and BLUETOOTH == "all" else None
        if near is None:
            return None
        from yale_bluetooth import LockRefused, Unreached

        self.tell(lock.device_id, "lock", "locked" if action == "lock" else "unlocked")  # before: the lock reports it before it answers
        try:
            state = await near.operate(action, BLUETOOTH_TIMEOUT)
        except LockRefused as e:
            self.told.pop((lock.device_id, "lock"), None)
            raise RequestError(f"{action}: the lock answered that it can't: {e}") from None
        except Unreached as e:
            self.told.pop((lock.device_id, "lock"), None)
            log(f"request: {action} {lock.device_name}: not over Bluetooth: {e}")
            if self.data is None:
                raise RequestError(f"{action}: not over Bluetooth ({e}), and not connected to Yale") from None
            return None
        self.tell(lock.device_id, "lock", state)
        self.event({"type": "lock", "lock": lock.device_name, "id": lock.device_id, "action": action, "state": state, "by": None, "method": "bluetooth"})
        await self.update(lock.device_id)
        return {"lock": lock.device_name, "id": lock.device_id, "action": action, "state": state, "door": self.states[lock.device_id]["door"], "route": "bluetooth"}

    async def operate(self, r, action):
        lock = self.choose(r, near=BLUETOOTH == "all")
        begun = time.time()
        if (done := await self.operate_near(lock, action)) is not None:
            return done
        detail = self.data.get_device_detail(lock.device_id)
        hyper_bridge = bool(detail.bridge and detail.bridge.hyper_bridge)
        log(f"request: {action} {lock.device_name} [{lock.device_id}]{' (its bridge is offline)' if detail.bridge and not detail.bridge_is_online else ''}")
        operation = LockOperation.LOCK if action == "lock" else LockOperation.UNLOCK
        data = self.data

        def result(task):  # the operation's outcome, whenever it comes: on time, or after it was reported as unanswered
            self.pending.discard(task)
            if task.cancelled() or task.exception() is not None:
                return
            for activity in task.result() or []:
                update_lock_detail_from_activity(detail, activity)
            data.async_signal_device_id_update(lock.device_id)
            log(f"request: {action} {lock.device_name}: done")

        # a task, waited for with asyncio.wait: yalexs can hold out against the cancelling that asyncio.wait_for would wait on
        task = asyncio.create_task(data.async_operate_lock(lock.device_id, operation, data.push_updates_connected, hyper_bridge))
        self.pending.add(task)
        task.add_done_callback(result)
        done, _ = await asyncio.wait({task}, timeout=REQUEST_TIMEOUT - (time.time() - begun))
        if not done:
            raise RequestError(f"{action} has had no answer in {REQUEST_TIMEOUT}s (the lock or its bridge offline?) - still waiting for one")
        if (e := task.exception()) is not None:
            raise RequestError(f"{action} failed: {type(e).__name__}: {e}")
        state = self.lock_state(lock.device_id)
        return {"lock": state["name"], "id": lock.device_id, "action": action, "state": state["state"], "door": state["door"], **({"route": "bridge"} if self.local else {})}

    async def op_refresh(self, r):
        if self.data is None and not (self.local and self.local.locks):
            raise RequestError("not connected to Yale yet")
        ids = [lock.device_id for lock in self.data.locks] if self.data is not None else list(self.local.locks)
        for lock_id in ids:
            if self.data is not None:
                await self.refresh(lock_id)
            if self.local and (near := self.local.get(lock_id)):
                near.ask()  # its reading, when it comes
            await self.update(lock_id, force=True)
        return {"locks": [self.states[lock_id] for lock_id in ids if lock_id in self.states]}

    async def op_log(self, r):
        lock = self.choose(r)
        limit = r.get("limit", 10)
        if not isinstance(limit, int) or not 1 <= limit <= LOG_LIMIT:
            raise RequestError(f"limit: 1..{LOG_LIMIT}")
        detail = self.data.get_device_detail(lock.device_id)
        token = await self.gateway.async_get_access_token()
        found = await self.gateway.api.async_get_house_activities(token, detail.house_id, limit=limit)
        entries = []
        for a in sorted((a for a in found if a.device_id == lock.device_id), key=lambda a: a.activity_start_time, reverse=True):
            entries.append({
                "ts": int(a.activity_start_time.timestamp()),
                "type": a.activity_type.name.lower() if hasattr(a.activity_type, "name") else str(a.activity_type),
                "action": a.action,
                "by": a.operated_by if isinstance(a, LockOperationActivity) else None,
                "method": method_of(a),
            })  # fmt: skip
        return {"lock": lock.device_name, "id": lock.device_id, "activities": entries[:limit]}  # Yale's limit is a hint: it can send more

    async def op_detail(self, r):
        lock = self.choose(r)
        return {"lock": lock.device_name, "id": lock.device_id, "detail": redact(self.data.get_device_detail(lock.device_id).raw)}

    # ---- Yale

    async def run_yale(self, session):
        tokens = Tokens(TOKEN_FILE)
        state_dir = TOKEN_FILE.parent
        state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        gateway = TokenGateway(state_dir, session, tokens)
        await gateway.async_setup({CONF_BRAND: Brand.YALE_GLOBAL})
        await gateway.async_authenticate()
        self.gateway = gateway
        data = YaleData(gateway)
        if self.local:
            data.learn = self.learn
        try:
            await data.async_setup()
        except BaseException:
            with contextlib.suppress(Exception):
                await data.async_stop()
            raise
        self.data = data  # only now: until it has its locks, there's nothing to ask it (and Bluetooth's do)
        locks = list(self.data.locks)
        if self.local:
            self.local.keep([lock.device_id for lock in locks])
        for lock in locks:
            self.detail_at[lock.device_id] = time.time()  # the setup has just read them
        log(f"yale: connected, {len(locks)} lock(s): {', '.join(f'{x.device_name} [{x.device_id}]' for x in locks)}")
        for lock in locks:
            self.data.async_subscribe_device_id(lock.device_id, lambda lock_id=lock.device_id: self.changed(lock_id))
            self.data.activity_stream.async_subscribe_device_id(lock.device_id, lambda lock_id=lock.device_id: self.changed(lock_id))
            state = self.lock_state(lock.device_id)
            self.activities(lock.device_id, state, replay=False)
            self.states[lock.device_id] = state
            await self.publish(f"locks/{lock.device_id}", {**state, "ts": now()}, retain=True)
            log(f"yale: {state['name']}: {state['state']}, door {state['door']}, battery {state['battery']}%")
        await self.status(True)
        push_was = None
        next_refresh = (int(time.time()) // REFRESH + 1) * REFRESH
        while True:  # changes are signalled; this catches anything that isn't, and notices the push going
            await asyncio.sleep(CHECK_INTERVAL)
            await gateway.async_refresh_access_token_if_needed()
            if self.data.push_updates_connected != push_was:
                push_was = self.data.push_updates_connected
                log(f"yale: push updates {'connected' if push_was else 'not connected (polling)'}")
            clock = time.time() >= next_refresh  # on the clock: each lock read afresh, and published changed or not
            if clock:
                next_refresh = (int(time.time()) // REFRESH + 1) * REFRESH
            for lock in list(self.data.locks):
                if clock or time.time() - self.detail_at.get(lock.device_id, 0) >= DETAIL_INTERVAL:
                    await self.refresh(lock.device_id)
                await self.update(lock.device_id, force=clock)
            if clock:
                await self.status(True)  # its beat: still connected, said again - so the archive's days have it too

    async def yale_forever(self):
        delay = RECONNECT_MIN
        while True:
            async with aiohttp.ClientSession() as session:
                try:
                    await self.run_yale(session)
                except asyncio.CancelledError:
                    raise
                except TokenError as e:
                    log(f"yale: {e}")
                    delay = RECONNECT_MAX
                except Exception as e:  # noqa: BLE001 - log it, and start again
                    log(f"yale: {type(e).__name__}: {e}")
                finally:
                    if self.data is not None:
                        try:
                            await self.data.async_stop()
                        except Exception:  # noqa: BLE001
                            pass
                        self.data = None
                    if self.online:
                        await self.status(False)
                        if self.local:  # what's left of each lock: what Bluetooth has
                            for lock_id in list(self.states):
                                await self.update(lock_id)
            log(f"yale: reconnecting in {delay}s")
            await asyncio.sleep(delay)
            delay = min(delay * 2, RECONNECT_MAX)

    # ---- MQTT

    async def mqtt_forever(self):
        url = urlparse(MQTT_SERVER if "://" in MQTT_SERVER else f"mqtt://{MQTT_SERVER}")
        will = aiomqtt.Will(f"{TOPIC}/status", "offline", retain=True)
        while True:
            try:
                login = {"username": MQTT_USERNAME, "password": MQTT_PASSWORD} if MQTT_USERNAME else {}
                async with aiomqtt.Client(url.hostname or "localhost", port=url.port or 1883, identifier=f"{MQTT_CLIENT}-{secrets.token_hex(3)}", will=will, **login) as client:
                    self.mqtt = client
                    log(f"mqtt: connected to {MQTT_SERVER}, publishing {TOPIC}/#, " + (f"requests on {TOPIC}/request (requests={REQUESTS})" if self.requests.enabled else "no requests (requests=none)"))
                    if self.requests.enabled:
                        await client.subscribe(f"{TOPIC}/request")
                    await self.status(self.online)
                    for lock_id, state in self.states.items():
                        await self.publish(f"locks/{lock_id}", {**state, "ts": now()}, retain=True)
                    sender = asyncio.create_task(self.send_events())
                    try:
                        async for message in client.messages:
                            if message.topic.matches(f"{TOPIC}/request"):
                                asyncio.create_task(self.requests.handle(message.payload.decode(errors="replace")))
                    finally:
                        sender.cancel()
            except aiomqtt.MqttError as e:
                log(f"mqtt: {e}, reconnecting in 5s")
            self.mqtt = None
            await asyncio.sleep(5)

    async def send_events(self):
        while True:
            payload = await self.events.get()
            await self.publish("events", payload)


async def main():
    log(f"yaletomqtt: Yale Home, to {MQTT_SERVER} {TOPIC}/#")
    bridge = Bridge()
    tasks = [asyncio.create_task(bridge.mqtt_forever()), asyncio.create_task(bridge.yale_forever())]
    if bridge.local:
        log(f"bluetooth: {'the locks read' if BLUETOOTH == 'read' else 'the locks read, locked and unlocked'} over it too (bluetooth={BLUETOOTH}), read every {BLUETOOTH_POLL}s{', the link kept' if BLUETOOTH_CONNECTED else ''}")
        tasks += [asyncio.create_task(bridge.local.forever()), asyncio.create_task(bridge.local_forever())]
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()
    log("stopping")
    if bridge.local:
        await bridge.local.stop()
    await bridge.status(False)
    for task in list(bridge.pending):  # operations still waiting for Yale: ended first, while their connections can still close
        task.cancel()
    if bridge.pending:
        await asyncio.wait(bridge.pending, timeout=5)
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    # yalexs's websocket client (python-socketio, to websocket.aaecosystem.com) opens an HTTP session of its own and doesn't close it
    # when stopped: at exit, it's collected after the loop has gone, noisily - and harmlessly. Quiet just that, just now.
    logging.getLogger("asyncio").setLevel(logging.CRITICAL)
    sys.unraisablehook = lambda u: (
        None if isinstance(u.exc_value, RuntimeError) and "Event loop is closed" in str(u.exc_value) else sys.__unraisablehook__(u)
    )
    gc.collect()
    await asyncio.sleep(0.5)


if __name__ == "__main__":
    asyncio.run(authorize() if config.get("authorize") == "true" else main())
