# -----------------------------------------------------------------------------------------------------------------------------------------
# bluetooth_adverts: the Bluetooth adverts this machine hears, to a bridge in Python (asyncio, bleak on BlueZ) - listened for without
# end: begun again when the adapter goes (unplugged, powered off, bluetoothd restarted), and when it has gone quiet.
#
# Only a listener: it connects to nothing. Two bridges can each have one, on the same adapter: BlueZ shares the one scan between them.
# This file is copied, byte-identical, into each bridge that uses it (include/bluetooth_adverts.py: yaletomqtt, fjaraskupantomqtt).
# -----------------------------------------------------------------------------------------------------------------------------------------

import asyncio
import time

from bleak import BleakScanner

SILENCE = 300  # nothing at all heard for this long, and the scan is begun again: an adapter can stop hearing without saying so
LOOK = 5  # how often that's looked at
RETRY_MIN, RETRY_MAX = 5, 60


class Adverts:
    """
    heard    (device, advertisement) - each advert, in the event loop: to be quick
    adapter  "hci0", say; empty: BlueZ's first
    """

    def __init__(self, heard, adapter="", log=print):
        self.heard, self.adapter, self.log = heard, adapter, log
        self.ok = False  # listening
        self.error = None  # why not
        self.count = 0  # adverts heard since the start
        self.last = None  # when the last one was (time.monotonic)

    def describe(self):
        return {"ok": self.ok, "adapter": self.adapter or "default", "heard": self.count, "last_s": None if self.last is None else int(time.monotonic() - self.last), **({"error": self.error} if self.error else {})}

    def _advert(self, device, advertisement):
        self.count += 1
        self.last = time.monotonic()
        try:
            self.heard(device, advertisement)
        except Exception as e:  # noqa: BLE001 - radio input: one that can't be read mustn't stop the rest
            self.log(f"bluetooth: an advert: {type(e).__name__}: {e}")

    async def _listen(self):
        bluez = {"adapter": self.adapter} if self.adapter else {}
        async with BleakScanner(detection_callback=self._advert, bluez=bluez):
            begun = time.monotonic()
            while True:
                await asyncio.sleep(LOOK)
                if not self.ok and self.last is not None and self.last >= begun:
                    self.ok, self.error = True, None
                    self.log(f"bluetooth: listening ({self.adapter or 'the default adapter'})")
                if time.monotonic() - max(begun, self.last or 0) > SILENCE:
                    raise TimeoutError(f"nothing heard for {SILENCE}s")

    async def forever(self):
        delay = RETRY_MIN
        while True:
            try:
                await self._listen()
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 - said once for each reason, and tried again
                if self.ok:
                    delay = RETRY_MIN
                self.ok = False
                error = f"{type(e).__name__}: {e}"
                if error != self.error:
                    self.log(f"bluetooth: not listening: {error} - trying again every {RETRY_MIN}-{RETRY_MAX}s")
                self.error = error
            await asyncio.sleep(delay)
            delay = min(delay * 2, RETRY_MAX)
