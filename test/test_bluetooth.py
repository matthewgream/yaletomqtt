#!/usr/bin/env python3
# -----------------------------------------------------------------------------------------------------------------------------------------
# test_bluetooth: yaletomqtt with a lock, a Yale and a radio that aren't there - on a broker of its own (port 18899), near no real one.
# yalexs's and yalexs-ble's own code is run; what's made up is Yale's answers and, beneath yalexs-ble's PushLock, the link to the lock.
#
#   make check        (some of them: TESTS=jammed,key make check)
# -----------------------------------------------------------------------------------------------------------------------------------------

import asyncio
import contextlib
import io
import json
import os
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
PORT = 18899
DIR = Path(tempfile.mkdtemp(prefix="yaletest-"))
KEY, KEY2 = "00112233445566778899aabbccddeeff", "ffeeddccbbaa99887766554433221100"
ID, ADDRESS, SERIAL = "A1B2C3D4E5F60718293A4B5C6D7E8F90", "AA:BB:CC:DD:EE:01", "L3AB12345"
sys.path.insert(0, str(HERE))
sys.argv = ["yaletomqtt.py", "--config", "/dev/null", "--mqtt-server", f"mqtt://127.0.0.1:{PORT}", "--token-file", str(DIR / "tokens.json"), "--bluetooth-file", str(DIR / "bluetooth.json"), "--bluetooth", "all"]

import aiomqtt  # noqa: E402
import yalexs_ble.push as push  # noqa: E402
from bleak.backends.device import BLEDevice  # noqa: E402
from bleak.backends.scanner import AdvertisementData  # noqa: E402
from yalexs.activity import LockOperationActivity  # noqa: E402
from yalexs.lock import LockDetail, LockStatus as CloudStatus  # noqa: E402
from yalexs_ble.const import BatteryState  # noqa: E402
from yalexs_ble import AuthError, DoorStatus, LockInfo, LockStatus, OperationFailedError, serial_to_local_name  # noqa: E402

import yale_bluetooth  # noqa: E402
import yaletomqtt  # noqa: E402

# ---- the lock itself, and its link


class World:
    def __init__(self):
        self.state, self.door, self.key, self.battery = LockStatus.LOCKED, DoorStatus.CLOSED, KEY, 71
        self.near, self.signals, self.mute, self.jammed = True, True, False, False
        self.flag, self.links, self.operated = 0, [], []

    def turn(self, state=None, door=None):  # by hand
        self.state, self.door = state or self.state, door or self.door
        if self.signals:
            self.flag ^= 1
            for link in self.links:  # linked, it pushes its changes
                if link.is_connected:
                    link.tell([v for v in (state, door) if v])

    def leave(self):
        self.near = False
        for link in self.links:
            link.is_connected = False


class Link:  # in place of yalexs_ble's Lock
    def __init__(self, device, key, index, name, state_callback, info, disconnected, op_response_callback=None):
        self.key, self.tell, self.is_connected = key, state_callback, False
        world.links.append(self)

    async def connect(self, attempts):
        await asyncio.sleep(0.02)
        if not world.near:
            raise TimeoutError("no link")
        if self.key != world.key:
            raise AuthError("Authentication error: key or slot (key index) is incorrect")
        self.is_connected = True

    async def disconnect(self):
        self.is_connected = False

    async def _answer(self, value):
        await asyncio.sleep(0.01)
        self.tell([value])
        return value

    async def lock_info(self):
        return LockInfo("Yale", "MD-TEST", SERIAL, "1.0")

    async def battery(self):
        return await self._answer(BatteryState(5.6, world.battery))

    async def door_status(self):
        return await self._answer(world.door)

    async def lock_status(self):
        return await self._answer(world.state)

    async def auto_lock_status(self):
        pass

    async def _operate(self, moving, state, write_success_callback, result_callback):
        if world.mute:
            await asyncio.sleep(3600)
        write_success_callback()
        self.tell([moving])
        await asyncio.sleep(0.05)
        world.operated.append(state)
        if world.jammed:
            result_callback(False)
            raise OperationFailedError("force", 0x1E)
        world.state = state
        self.tell([state])
        result_callback(True)

    async def force_lock(self, write_success_callback=None, result_callback=None):
        await self._operate(LockStatus.LOCKING, LockStatus.LOCKED, write_success_callback, result_callback)

    async def force_unlock(self, write_success_callback=None, result_callback=None):
        await self._operate(LockStatus.UNLOCKING, LockStatus.UNLOCKED, write_success_callback, result_callback)


async def radio(bridge):  # its adverts, as bleak brings them
    device = BLEDevice(ADDRESS, serial_to_local_name(SERIAL), None)
    while True:
        if world.near and bridge.local:
            bridge.local.adverts._advert(device, AdvertisementData(serial_to_local_name(SERIAL), {465: bytes([world.flag])}, {}, [], None, -61, ()))
        await asyncio.sleep(0.2)


# ---- Yale


class Cloud:
    def __init__(self):
        self.up, self.bridge, self.state, self.door, self.key, self.has_lock = True, True, "locked", "closed", KEY, True
        self.log, self.operated, self.latest, self.data = [], [], {}, None

    def detail(self):
        return LockDetail({
            "LockID": ID, "LockName": "Front door", "HouseID": "house", "SerialNumber": SERIAL, "currentFirmwareVersion": "1", "Type": 17, "skuNumber": "L3", "battery": 0.55, "macAddress": ADDRESS.lower(),
            "Bridge": {"_id": "b", "mfgBridgeID": "m", "deviceModel": "c", "firmwareVersion": "1", "operative": True, "status": {"current": "online" if self.bridge else "offline"}},
            "LockStatus": {"status": self.state if self.bridge else "unknown", "doorState": self.door},
            "OfflineKeys": {"loaded": [{"key": self.key, "slot": 2}]},
        })  # fmt: skip

    def operation(self, action, who=True, pushed=False):
        data = {"dateTime": int(time.time() * 1000), "action": action, "deviceID": ID, "deviceName": "Front door", "deviceType": "lock", "house": {"houseID": "house"}, "info": {"remote": True} if who else {}}
        if who:
            data["callingUser"] = {"FirstName": "A", "LastName": "Person", "UserID": "u"}
        return LockOperationActivity("websocket" if pushed else "log", data)

    def pushes(self, state):  # what its websocket says of a change: the state, not who
        self.state = state
        activity = self.operation("lock" if state == "locked" else "unlock", who=False, pushed=True)
        self.latest[activity.activity_type] = activity
        self.data.signal()


class Stream:
    push_updates_connected = True

    def get_latest_device_activity(self, lock_id, types):
        return max((a for t, a in cloud.latest.items() if t in types), key=lambda a: a.activity_start_time, default=None)

    def async_subscribe_device_id(self, lock_id, callback):
        pass


class Data:  # in place of YaleXSData
    learn = None
    push_updates_connected = True

    def __init__(self, gateway):
        self.activity_stream, self.subscribed, self._detail = Stream(), [], None
        cloud.data = self

    async def async_setup(self):
        if not cloud.up:
            raise ConnectionError("no way to Yale")
        await self.refresh_detail(ID)

    async def async_stop(self):
        pass

    @property
    def locks(self):
        return [yaletomqtt.Near(ID, "Front door")] if cloud.has_lock and hasattr(yaletomqtt, "Near") else [Named(ID, "Front door")] if cloud.has_lock else []

    async def refresh_detail(self, lock_id):
        if not cloud.up:
            raise ConnectionError("no way to Yale")
        self._detail = cloud.detail()
        self.async_offline_key_discovered(self._detail)
        self.signal()

    def async_offline_key_discovered(self, detail):
        yaletomqtt.YaleData.async_offline_key_discovered(self, detail)

    def get_device_detail(self, lock_id):
        return self._detail

    def async_subscribe_device_id(self, lock_id, callback):
        self.subscribed.append(callback)

    def async_signal_device_id_update(self, lock_id):
        self.signal()

    def signal(self):
        for callback in self.subscribed:
            callback()

    async def async_operate_lock(self, lock_id, operation, pushed, hyper):
        cloud.operated.append(str(operation))
        if not cloud.bridge:
            await asyncio.sleep(3600)
        action = "lock" if "lock" == str(getattr(operation, "value", operation)).lower() else "unlock"
        cloud.state = action + "ed"
        world.turn(LockStatus.LOCKED if action == "lock" else LockStatus.UNLOCKED)
        return [cloud.operation(f"remote_{action}" if False else action)]


class Named:
    def __init__(self, device_id, device_name):
        self.device_id, self.device_name = device_id, device_name


class Gateway:
    def __init__(self, *args):
        self.api = self

    async def async_setup(self, config):
        pass

    async def async_authenticate(self):
        pass

    async def async_get_access_token(self):
        return "token"

    async def async_refresh_access_token_if_needed(self):
        if not cloud.up:
            raise ConnectionError("no way to Yale")

    async def async_get_house_activities(self, token, house, limit):
        return cloud.log[-limit:]


# ---- the bridge, and what it publishes

cloud, world = Cloud(), World()


async def no_device(address):
    return None


async def quiet(self):
    self.ok = True
    await asyncio.sleep(1e6)


def patch(module):
    module.YaleXSData, module.TokenGateway = Data, Gateway
    module.YaleData = type("YaleData", (Data,), {"async_offline_key_discovered": module.YaleData.async_offline_key_discovered})
    module.CHECK_INTERVAL, module.LOOKUP_DELAY, module.RECONNECT_MIN, module.RECONNECT_MAX = 0.5, 0.6, 1, 1


patch(yaletomqtt)
push.Lock, push.get_device = Link, no_device
yaletomqtt.LOCAL_INTERVAL, yaletomqtt.BLUETOOTH_POLL, yaletomqtt.BLUETOOTH_TIMEOUT, yaletomqtt.REQUEST_TIMEOUT = 0.3, 3, 3, 6
yale_bluetooth.LOST, yale_bluetooth.RETRY_MIN, yale_bluetooth.READ_TIMEOUT = 2, 0.5, 5
yale_bluetooth.Adverts.forever = quiet


class Run:
    def __init__(self, module=yaletomqtt, bluetooth="all", keep=False, cloud_up=True):
        global cloud, world
        if not keep:
            cloud, world = Cloud(), World()
            (DIR / "bluetooth.json").unlink(missing_ok=True)
        cloud.up = cloud_up
        self.module, module.BLUETOOTH = module, bluetooth
        self.messages, self.output, self.n = [], io.StringIO(), 0
        module.log = lambda *a: print(*a, file=self.output)

    async def __aenter__(self):
        await self.clear()
        self.watcher = asyncio.create_task(self.watch())
        await asyncio.sleep(0.3)
        self.bridge = self.module.Bridge()
        self.tasks = [asyncio.create_task(t) for t in (self.bridge.mqtt_forever(), self.bridge.yale_forever())]
        if getattr(self.bridge, "local", None):
            self.tasks += [asyncio.create_task(t) for t in (self.bridge.local.forever(), self.bridge.local_forever(), radio(self.bridge))]
        return self

    async def __aexit__(self, *error):
        if getattr(self.bridge, "local", None):
            await self.bridge.local.stop()
        await self.bridge.status(False)
        for task in [*self.tasks, self.watcher, *self.bridge.pending]:
            task.cancel()
        await asyncio.gather(*self.tasks, self.watcher, return_exceptions=True)
        for secret in (KEY, KEY2):
            assert secret not in self.output.getvalue(), "the key is in the log"
            assert not any(secret in json.dumps(m[1]) for m in self.messages), "the key is on MQTT"
        if error[0]:
            print(self.output.getvalue(), file=sys.stderr)
            for m in self.messages[-25:]:
                print("   ", *m, file=sys.stderr)

    async def clear(self):
        async with aiomqtt.Client("127.0.0.1", PORT) as c:
            for t in (f"yale/locks/{ID}", "yale/status"):
                await c.publish(t, "", retain=True)

    async def watch(self):
        async with aiomqtt.Client("127.0.0.1", PORT) as c:
            await c.subscribe("yale/#")
            async for m in c.messages:
                text = m.payload.decode()
                if text:
                    with contextlib.suppress(ValueError):
                        text = json.loads(text)
                    self.messages.append((str(m.topic)[5:], text))

    def last(self, topic):
        return next((p for t, p in reversed(self.messages) if t == topic), None)

    @property
    def lock(self):
        return self.last(f"locks/{ID}") or {}

    def events(self, since=0):
        return [p for t, p in self.messages[since:] if t == "events"]

    async def quiet(self, seconds=0.5):  # how many messages there are, once no more come: a state's events and status follow it
        n, since = len(self.messages), time.monotonic()
        while time.monotonic() - since < seconds:
            await asyncio.sleep(0.02)
            if len(self.messages) != n:
                n, since = len(self.messages), time.monotonic()
        return n

    async def until(self, what, seconds=8):
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            if what():
                return True
            await asyncio.sleep(0.05)
        return False

    async def request(self, op, seconds=12, **args):
        self.n += 1
        rid = f"t{self.n}-{time.time()}"
        async with aiomqtt.Client("127.0.0.1", PORT) as c:
            await c.publish("yale/request", json.dumps({"id": rid, "op": op, **args}))
        found = lambda: next((p for t, p in self.messages if t == "response" and p.get("id") == rid), None)
        assert await self.until(found, seconds), f"{op}: no answer"
        return found()


def check(ok, what):
    assert ok, what


# ---- the tests


async def test_unchanged_without_bluetooth():
    """bluetooth=none: word for word what the version before it published"""
    before = DIR / "yaletomqtt_before.py"
    text = subprocess.run(["git", "-C", str(HERE), "show", "00d5122:yaletomqtt.py"], capture_output=True, text=True, check=True).stdout
    before.write_text(text)
    sys.path.insert(0, str(DIR))
    import yaletomqtt_before

    patch(yaletomqtt_before)
    yaletomqtt_before.REQUEST_TIMEOUT = 6
    heard = []
    for module in (yaletomqtt_before, yaletomqtt):
        async with Run(module, "none") as r:
            check(await r.until(lambda: r.last("status") == "online"), "online")
            cloud.log.append(cloud.operation("unlock"))
            cloud.pushes("unlocked")
            await asyncio.sleep(1.2)
            for op in ("lock", "unlock", "refresh", "log", "detail", "describe", "nonsense"):
                await r.request(op)
            cloud.bridge = False
            await r.request("refresh")
            await asyncio.sleep(0.7)
            cloud.bridge = True
            await r.request("refresh")
            answer = await r.request("ping")
            cloud.up = False
            check(await r.until(lambda: r.last("status") == "offline"), "offline")
            check(module is yaletomqtt_before or r.bridge.local is None, "no Bluetooth")
            heard.append((sorted(answer["result"]["link"]["yale"]), [(t, scrub(p)) for t, p in r.messages]))
    check(len(heard[0][1]) > 15, "enough said to compare")
    check(heard[0] == heard[1], f"the same: {[(a, b) for a, b in zip(heard[0][1], heard[1][1]) if a != b][:2]}")


def scrub(p):
    if isinstance(p, dict):
        return {k: scrub(v) for k, v in p.items() if k not in ("ts", "id", "uptime", "started", "pid", "dateTime")}
    return [scrub(v) for v in p] if isinstance(p, list) else p


async def test_both_routes_then_the_bridge_goes():
    async with Run() as r:
        check(await r.until(lambda: r.lock.get("route") == "bluetooth"), "read over Bluetooth")
        check(r.last("status") == "online" and r.lock["state"] == "locked" and r.lock["door"] == "closed" and r.lock["battery"] == 55, "both agree, the bridge's battery")
        file = DIR / "bluetooth.json"
        check(stat.S_IMODE(file.stat().st_mode) == 0o600 and json.loads(file.read_text())[ID]["key"] == KEY, "the key kept, root only")
        cloud.bridge = False
        await r.request("refresh")
        check(await r.until(lambda: r.lock["bridge"] == "offline"), "its bridge offline")
        check(r.lock["state"] == "locked" and r.lock["route"] == "bluetooth" and r.lock["bluetooth"] == "online" and r.lock["battery"] == 71, "still known, its battery by Bluetooth")
        n = await r.quiet()
        world.turn(LockStatus.UNLOCKED)
        check(await r.until(lambda: r.lock["state"] == "unlocked"), "unlocked by hand: seen")
        world.turn(door=DoorStatus.OPENED)
        check(await r.until(lambda: r.lock["door"] == "open"), "the door opened: seen")
        await asyncio.sleep(1)
        events = [(e["type"], e.get("state") or e.get("door"), e.get("was")) for e in r.events(n)]
        check(events == [("state", "unlocked", "locked"), ("door", "open", None)], f"one event each: {events}")


async def test_lock_and_unlock_without_the_bridge():
    async with Run() as r:
        check(await r.until(lambda: r.lock.get("route") == "bluetooth"), "read")
        cloud.bridge = False
        await r.request("refresh")
        n = await r.quiet()
        for action, state in (("unlock", "unlocked"), ("lock", "locked")):
            answer = await r.request(action)
            check(answer["ok"] and answer["result"]["route"] == "bluetooth" and answer["result"]["state"] == state, f"{action}: {answer}")
            check(await r.until(lambda: r.lock["state"] == state), state)
        await asyncio.sleep(1.5)
        events = [(e["type"], e["state"], e.get("method")) for e in r.events(n) if e["type"] in ("lock", "state")]
        check(events == [("lock", "unlocked", "bluetooth"), ("lock", "locked", "bluetooth")], f"one event each: {events}")
        check(cloud.operated == [], "the bridge wasn't asked")


async def test_yale_gone_altogether():
    async with Run() as r:
        check(await r.until(lambda: r.lock.get("route") == "bluetooth"), "read")
        cloud.up = False
        check(await r.until(lambda: r.lock["bridge"] == "offline"), "Yale gone")
        await asyncio.sleep(1)
        check(r.last("status") == "online" and r.lock["state"] == "locked", "still online, still known")
        answer = await r.request("unlock")
        check(answer["ok"] and answer["result"]["state"] == "unlocked" and answer["result"]["door"] == "closed", f"unlock: {answer}")
        world.leave()
        check(await r.until(lambda: r.last("status") == "offline"), "and the lock out of reach: offline")
        check(await r.until(lambda: r.lock["state"] == "unknown" and r.lock["door"] == "unknown" and r.lock["bluetooth"] == "offline" and r.lock["route"] is None), f"not known: {r.lock}")
        answer = await r.request("lock")
        check(not answer["ok"] and "not connected to Yale" in answer["error"], f"refused: {answer}")
        cloud.up = world.near = True
        check(await r.until(lambda: r.last("status") == "online" and r.lock["route"] == "bluetooth" and r.lock["bridge"] == "online"), "all back")


async def test_started_without_yale():
    async with Run() as r:
        check(await r.until(lambda: r.lock.get("route") == "bluetooth"), "the key learnt")
    async with Run(keep=True, cloud_up=False) as r:
        check(await r.until(lambda: r.lock.get("route") == "bluetooth"), "read, from what was kept")
        check(await r.until(lambda: r.last("status") == "online"), "its status, which comes after")
        check(r.lock["name"] == "Front door" and r.lock["state"] == "locked" and r.lock["battery"] == 71, f"as it should be: {r.lock}")
        check((await r.request("unlock"))["ok"], "unlocked")
        check((await r.request("refresh"))["ok"], "refreshed")
        ping = (await r.request("ping"))["result"]["link"]
        check(not ping["yale"]["ok"] and ping["bluetooth"]["locks"][ID]["key"] == "ok", f"ping: {ping}")


async def test_the_key_changed():
    async with Run() as r:
        check(await r.until(lambda: r.lock.get("route") == "bluetooth"), "read")
        world.key = KEY2  # changed at the lock, and at Yale
        cloud.key = KEY2
        for link in world.links:
            link.is_connected = False
        check(await r.until(lambda: "another key from Yale" in r.output.getvalue(), 25), "asked for, and learnt")
        world.turn(LockStatus.UNLOCKED)
        check(await r.until(lambda: r.lock["state"] == "unlocked" and r.lock["route"] == "bluetooth"), "read with it")
        check(json.loads((DIR / "bluetooth.json").read_text())[ID]["key"] == KEY2, "and kept")


async def test_a_refused_key_leaves_the_bridge():
    async with Run() as r:
        world.key = KEY2  # Yale doesn't know
        check(await r.until(lambda: "refuses its key" in r.output.getvalue(), 25), "said so")
        check(r.lock["route"] == "bridge" and r.lock["state"] == "locked" and r.lock["bluetooth"] == "offline", f"the bridge's: {r.lock}")
        answer = await r.request("unlock")
        check(answer["ok"] and answer["result"]["route"] == "bridge", f"by the bridge: {answer}")
        n = len(world.links)
        await asyncio.sleep(2)
        check(len(world.links) == n, "the lock isn't tried over and over")


async def test_jammed():
    async with Run() as r:
        check(await r.until(lambda: r.lock.get("route") == "bluetooth"), "read")
        world.jammed = True
        answer = await r.request("lock")
        check(not answer["ok"] and "answered that it can't" in answer["error"], f"refused: {answer}")
        check(cloud.operated == [], "and not asked again through the bridge")


async def test_no_answer_over_bluetooth():
    async with Run() as r:
        check(await r.until(lambda: r.lock.get("route") == "bluetooth"), "read")
        world.mute = True
        n = await r.quiet()
        answer = await r.request("unlock")
        check(answer["ok"] and answer["result"]["route"] == "bridge" and answer["result"]["state"] == "unlocked", f"by the bridge: {answer}")
        check(len(cloud.operated) == 1 and world.operated == [], "once, and nothing left of the Bluetooth one")
        cloud.bridge = False
        begun = time.monotonic()
        answer = await r.request("lock")
        check(not answer["ok"] and time.monotonic() - begun < yaletomqtt.REQUEST_TIMEOUT + 1, f"neither: an answer still, in time: {answer}")


async def test_read_only():
    async with Run(bluetooth="read") as r:
        check(await r.until(lambda: r.lock.get("route") == "bluetooth"), "read")
        answer = await r.request("unlock")
        check(answer["ok"] and answer["result"]["route"] == "bridge" and world.operated == [], f"by the bridge alone: {answer}")


async def test_one_event_with_both():
    async with Run() as r:
        check(await r.until(lambda: r.lock.get("route") == "bluetooth"), "read")
        n = await r.quiet()
        world.turn(LockStatus.UNLOCKED)  # at the keypad: seen over Bluetooth; then Yale's push, and its log
        cloud.log.append(cloud.operation("unlock"))
        await asyncio.sleep(0.4)
        cloud.pushes("unlocked")
        await asyncio.sleep(2)
        events = [(e["type"], e.get("state"), e.get("by")) for e in r.events(n)]
        check(events == [("lock", "unlocked", "A Person")], f"one, with who: {events}")
        n = await r.quiet()
        check((await r.request("lock"))["result"]["route"] == "bluetooth", "a request over Bluetooth")
        cloud.log.append(cloud.operation("lock"))  # which the lock's log, and so Yale's, has too
        cloud.pushes("locked")
        await asyncio.sleep(2)
        events = [(e["type"], e.get("state"), e.get("method")) for e in r.events(n)]
        check(events == [("lock", "locked", "bluetooth")], f"one: {events}")


async def test_the_later_word():
    """a lock whose adverts don't say it changed: Yale's push does, and Bluetooth looks again"""
    async with Run() as r:
        yaletomqtt.BLUETOOTH_POLL, was = 60, yaletomqtt.BLUETOOTH_POLL
        try:
            r.bridge.local.poll = 60
            check(await r.until(lambda: r.lock.get("route") == "bluetooth"), "read")
            r.bridge.local.get(ID).poll = 60
            await asyncio.sleep(6)  # its link let go
            world.signals = False
            world.turn(LockStatus.UNLOCKED)
            await asyncio.sleep(1)
            check(r.lock["state"] == "locked", "Bluetooth can't know")
            cloud.pushes("unlocked")
            check(await r.until(lambda: r.lock["state"] == "unlocked", 1), "Yale's word, at once")
            check(await r.until(lambda: r.lock["route"] == "bluetooth" and r.lock["state"] == "unlocked"), "and Bluetooth's after it")
        finally:
            yaletomqtt.BLUETOOTH_POLL = was


async def test_gone_from_the_account():
    async with Run() as r:
        check(await r.until(lambda: r.lock.get("route") == "bluetooth"), "read")
    cloud.has_lock = False
    async with Run(keep=True) as r:
        check(await r.until(lambda: "its key is forgotten" in r.output.getvalue()), "forgotten")
        check(KEY not in (DIR / "bluetooth.json").read_text(), "and not kept")


async def main():
    conf = DIR / "mosquitto.conf"
    conf.write_text(f"listener {PORT} 127.0.0.1\nallow_anonymous true\npersistence false\n")
    broker = subprocess.Popen(["mosquitto", "-c", str(conf)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    failed = 0
    try:
        await asyncio.sleep(0.7)
        check(broker.poll() is None, f"a broker on {PORT}")
        for name, test in [(n, t) for n, t in globals().items() if n.startswith("test_")]:
            if len(sys_args) and not any(a in name for a in sys_args):
                continue
            begun = time.monotonic()
            try:
                await test()
                print(f"PASS  {name[5:]}  ({time.monotonic() - begun:.1f}s)", flush=True)
            except AssertionError as e:
                failed += 1
                print(f"FAIL  {name[5:]}: {e}", flush=True)
    finally:
        broker.terminate()
        broker.wait()
        subprocess.run(["rm", "-rf", str(DIR)], check=False)
    print("all passed" if not failed else f"{failed} failed")
    return failed


sys_args = [a for a in os.environ.get("TESTS", "").split(",") if a]
if __name__ == "__main__":
    sys.exit(1 if asyncio.run(main()) else 0)
