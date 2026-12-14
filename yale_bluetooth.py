# -----------------------------------------------------------------------------------------------------------------------------------------
# yale_bluetooth: the locks over this machine's own Bluetooth, for yaletomqtt - beside Yale's cloud and the lock's Wi-Fi bridge, and
# without either. Through yalexs-ble, the library Home Assistant's Yale Access Bluetooth is built on. Only loaded with bluetooth=read|all.
#
# What it takes: each lock's Bluetooth address and its offline key (with the key's slot), which come with the lock's detail from Yale
# (yaletomqtt reads that at start, and every 15 minutes). They're kept in the bluetooth file, root only, so that the locks are still
# reached when Yale isn't. The key opens the door: it's never logged, published or answered with; and yalexs-ble's own debug, which shows
# the handshake, is never turned on. Yale can change the key: when the lock refuses it, the detail is asked for again.
#
# How a lock is followed: its adverts say when something has changed (a byte that flips); then it's connected to, read, and let go after
# some seconds. And it's read every bluetooth-poll seconds whatever they say. With bluetooth-connected the link is kept, and the lock
# pushes its changes: quicker, at some cost to its battery.
#
# Not done: the lock's own log (who, how). Reading it marks its records as read, and they'd then be missing from Yale's.
# -----------------------------------------------------------------------------------------------------------------------------------------

import asyncio
import contextlib
import json
import logging
import os
import time

from yalexs_ble import AuthError, DoorStatus, LockStatus, OperationFailedError, PushLock, serial_to_local_name
from yalexs_ble.session import OperationIncompleteError

from include.bluetooth_adverts import Adverts

LOST = 180  # no advert for this long, and no connection: out of reach
RETRY_MIN, RETRY_MAX = 15, 600  # a lock that's heard but can't be read
KEY_RETRY = 3600  # a refused key is tried again this often (or at once, when Yale has another)
READ_TIMEOUT = 60
FOREVER = 10 * 365 * 86400

STATES = {
    LockStatus.LOCKED: "locked",
    LockStatus.SECUREMODE: "locked",
    LockStatus.UNLOCKED: "unlocked",
    LockStatus.UNLATCHED: "unlocked",
    LockStatus.LOCKING: "locking",
    LockStatus.UNLOCKING: "unlocking",
    LockStatus.UNLATCHING: "unlocking",
    LockStatus.JAMMED: "jammed",
}
DOORS = {DoorStatus.CLOSED: "closed", DoorStatus.AJAR: "open", DoorStatus.OPENED: "open"}

logging.getLogger("yalexs_ble").setLevel(logging.CRITICAL)  # its failures come back as exceptions, and are logged here
logging.getLogger("yalexs_ble_adv").setLevel(logging.CRITICAL)
logging.getLogger("bleak").setLevel(logging.WARNING)
logging.getLogger("bleak_retry_connector").setLevel(logging.WARNING)


class LockRefused(Exception):
    """The lock had the request, and answered that it can't (jammed, say): not to be asked again another way."""


class Unreached(Exception):
    """The lock couldn't be asked, or didn't answer: another way may do."""


class LocalLock:
    def __init__(self, known, poll, connected, changed, refused, log):
        self.known, self.poll, self.changed, self.refused, self.log = known, poll, changed, refused, log
        self.name = known["name"]
        self.heard_at = None  # time.monotonic of the last advert
        self.rssi = None
        self.state, self.door, self.battery = "unknown", "unknown", None
        self.read_at = None  # time.time of the last reading: the lock's word on its state, then
        self.key_refused_at = None
        self.error = None  # the last failed reading's
        self.push = PushLock(serial_to_local_name(known["serial"]), known["address"], None, known["key"], known["slot"], always_connected=connected)
        self.push.register_callback(self._reported)
        self._wake = asyncio.Event()
        self._stop = None
        self._first = None

    # ---- what's known

    @property
    def heard(self):
        return self.push.is_connected or (self.heard_at is not None and time.monotonic() - self.heard_at < LOST)

    @property
    def online(self):  # in reach, and its state read: not so long ago that the readings since must have failed
        return self.heard and self.key_refused_at is None and self.read_at is not None and time.time() - self.read_at < 2 * self.poll + READ_TIMEOUT

    def describe(self):
        return {
            "online": self.online,
            "heard": self.heard,
            "rssi": self.rssi,
            "connected": self.push.is_connected,
            "key": "refused" if self.key_refused_at is not None else "ok" if self.read_at else "untried",
            "read": None if self.read_at is None else int(self.read_at),
            "state": self.state,
            "door": self.door,
            "battery": self.battery,
            **({"error": self.error} if self.error else {}),
        }

    # ---- yalexs-ble's lock

    async def start(self):
        try:
            self._stop = await self.push.start()
        except Exception as e:  # noqa: BLE001 - BlueZ not there to ask for the device: the adverts will bring it
            self.log(f"bluetooth: {self.name}: {type(e).__name__}: {e}")
        self._first = asyncio.create_task(self._first_update())

    async def _first_update(self):  # PushLock has its first update waited for: until it has been, its next ones fail
        with contextlib.suppress(Exception):  # how it went: read() has that
            await self.push.wait_for_first_update(FOREVER)

    def stop(self):
        if self._first:
            self._first.cancel()
        if self._stop:
            self._stop()
            self._stop = None

    def rekey(self, known):
        self.known = known
        self.push.set_lock_key(known["key"], known["slot"])
        self.key_refused_at = None
        self.ask()

    def advert(self, device, advertisement):
        if device.address.upper() != self.known["address"] and advertisement.local_name != self.push.local_name:
            return
        first = not self.heard
        self.heard_at, self.rssi = time.monotonic(), advertisement.rssi
        if first:
            self.log(f"bluetooth: {self.name}: heard ({self.rssi} dBm)")
            self.ask()
        if self.key_refused_at is None:  # with a refused key nothing is to come of it but more refusals
            self.push.update_advertisement(device, advertisement)

    def _reported(self, lock_state, info, connection):  # from the lock: what it was asked, or what it pushed
        if lock_state.auth is not None and not lock_state.auth.successful:
            self._key_refused()
            return
        if lock_state.battery is not None:
            self.battery = lock_state.battery.percentage
        state, door = STATES.get(lock_state.lock, "unknown"), DOORS.get(lock_state.door, "unknown")
        if (state, door) == (self.state, self.door):
            return  # nothing new: perhaps just the last one again, so no reading either (a reading's own end is, in read)
        was = self.state, self.door
        self.state, self.door = state, door
        if state != "unknown":
            self.read_at = time.time()
        self.changed(self, *was)

    def _key_refused(self):
        if self.key_refused_at is None:
            self.log(f"bluetooth: {self.name}: the lock refuses its key - asking Yale for the one it has now")
            self.key_refused_at = time.time()
            self.changed(self, self.state, self.door)
            self.refused(self.known["id"])

    async def read(self):
        try:
            async with asyncio.timeout(READ_TIMEOUT):
                await self.push.validate()
        except AuthError:
            self._key_refused()
            raise Unreached("the lock refuses its key") from None
        except Exception as e:  # noqa: BLE001 - whatever it was: not read
            raise Unreached(f"{type(e).__name__}: {e}" if str(e) else type(e).__name__) from None
        before = self.online
        if self.state != "unknown":
            self.read_at = time.time()
        if self.error:
            self.log(f"bluetooth: {self.name}: read again")
        self.error = None
        if self.online != before:
            self.changed(self, self.state, self.door)

    def ask(self):
        """Read it now, rather than when next due."""
        self._wake.set()

    async def forever(self):
        await self.start()
        delay = RETRY_MIN
        while True:
            if self.key_refused_at is not None and time.time() - self.key_refused_at >= KEY_RETRY:
                self.key_refused_at = None
            wait = self.poll if self.key_refused_at is None else KEY_RETRY
            if self.heard and self.key_refused_at is None and self.push.ble_device is not None:
                try:
                    await self.read()
                    delay = RETRY_MIN
                except Unreached as e:
                    if str(e) != self.error:
                        self.log(f"bluetooth: {self.name}: not read: {e}")
                    self.error = str(e)
                    wait, delay = min(delay, wait), min(delay * 2, RETRY_MAX)
            try:
                await asyncio.wait_for(self._wake.wait(), wait)
                await asyncio.sleep(0.2)  # the advert that woke it has its turn
            except TimeoutError:
                pass
            self._wake.clear()

    # ---- lock, unlock

    async def operate(self, action, timeout):
        if not self.heard or self.key_refused_at is not None or self.push.ble_device is None:
            raise Unreached("out of reach" if not self.heard else "the lock refuses its key" if self.key_refused_at is not None else "not heard yet")
        wanted, begun = "locked" if action == "lock" else "unlocked", time.time()
        try:
            async with asyncio.timeout(timeout):  # cancelled then, and over: nothing of it is left to happen later
                await (self.push.lock() if action == "lock" else self.push.unlock())
        except (OperationFailedError, OperationIncompleteError) as e:
            self.ask()
            raise LockRefused(str(e)) from None
        except AuthError:
            self._key_refused()
            raise Unreached("the lock refuses its key") from None
        except Exception as e:  # noqa: BLE001
            self.ask()
            if not (self.state == wanted and (self.read_at or 0) > begun):  # done, if the lock has said so since
                raise Unreached(f"no answer in {timeout}s" if isinstance(e, TimeoutError) else f"{type(e).__name__}: {e}") from None
        self.read_at = time.time()
        return self.state


class LocalLocks:
    """
    changed  (lock, state before, door before) - a lock's state, door, or being reached
    refused  (lock id) - its key was refused: a fresh detail from Yale is wanted, and then learn()
    """

    def __init__(self, path, changed, refused, adapter="", poll=900, connected=False, log=print):
        self.path, self.changed, self.refused, self.poll, self.connected, self.log = path, changed, refused, poll, connected, log
        self.locks = {}
        self.tasks = {}
        self.only = None  # the locks Yale's account has, once that's known
        self.adverts = Adverts(self._heard, adapter, log)

    def _heard(self, device, advertisement):
        for lock in self.locks.values():
            lock.advert(device, advertisement)

    def get(self, lock_id):
        return self.locks.get(lock_id)

    @property
    def online(self):
        return any(lock.online for lock in self.locks.values())

    def describe(self):
        return {**self.adverts.describe(), "locks": {lock_id: lock.describe() for lock_id, lock in self.locks.items()}}

    # ---- the locks' addresses and keys: from Yale, and kept

    def load(self):
        try:
            return json.loads(self.path.read_text())
        except FileNotFoundError:
            return {}
        except (OSError, ValueError) as e:
            self.log(f"bluetooth: {self.path}: {type(e).__name__}: {e}")  # never its text
            return {}

    def save(self):
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        temporary = self.path.with_suffix(".new")
        with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
            json.dump({lock_id: lock.known for lock_id, lock in self.locks.items()}, f)
        os.replace(temporary, self.path)

    def learn(self, known):
        """A lock as Yale has it: {"id","name","house_id","model","door_sensor","address","serial","key","slot"}."""
        if not (known.get("address") and known.get("serial") and known.get("key") and known.get("slot") is not None):
            return
        known = {**known, "address": known["address"].upper()}
        lock = self.locks.get(known["id"])
        if lock and lock.known == known:
            return
        if lock and all(lock.known.get(k) == known[k] for k in ("address", "serial")):
            if any(lock.known.get(k) != known[k] for k in ("key", "slot")):
                self.log(f"bluetooth: {lock.name}: another key from Yale (slot {known['slot']})")
                lock.rekey(known)
            lock.known, lock.name = known, known["name"]
        else:
            if lock:
                self.forget(known["id"])
            self.add(known)
            self.log(f"bluetooth: {known['name']}: its address and key are known (slot {known['slot']})")
        self.save()

    def add(self, known):
        lock = self.locks[known["id"]] = LocalLock(known, self.poll, self.connected, self.changed, self.refused, self.log)
        self.tasks[known["id"]] = asyncio.create_task(lock.forever())

    def keep(self, lock_ids):
        """The locks Yale's account has: any other's key has no business here."""
        self.only = set(lock_ids)
        gone = [lock_id for lock_id in self.locks if lock_id not in lock_ids]
        for lock_id in gone:
            self.log(f"bluetooth: {self.locks[lock_id].name}: no longer Yale's: its key is forgotten")
            self.forget(lock_id)
        if gone:
            self.save()

    def forget(self, lock_id):
        self.tasks.pop(lock_id).cancel()
        self.locks.pop(lock_id).stop()

    # ----

    async def forever(self):
        for known in self.load().values():
            if known["id"] not in self.locks:
                self.add(known)
        if self.only is not None:  # Yale was the quicker
            self.keep(self.only)
        if self.locks:
            self.log(f"bluetooth: {len(self.locks)} lock(s) known: {', '.join(lock.name for lock in self.locks.values())}")
        await self.adverts.forever()

    async def stop(self):
        for lock_id in list(self.locks):
            self.forget(lock_id)
        await asyncio.sleep(0.3)  # their links closed
