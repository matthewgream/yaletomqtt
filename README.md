# yaletomqtt

> **Untested functionality at the head, for now (2026-12-14):** the Bluetooth route to the lock (`bluetooth=read|all`) has only been
> tried against a made-up lock, not a real one. It's off by default (`bluetooth=none`), and then this works as before. The last
> version without it, proven against the lock: `00d5122`.

Yale Home locks to MQTT and back, through Yale's cloud: each lock's state (locked, door open or closed, battery), retained, so a
subscription gets them all at once and then their changes; every operation and door change, with who and how; and requests to lock
and unlock. Written for a Yale Doorman L3 with its Yale Connect Wi-Fi bridge.

**Status:** proven against the lock (2026-11-28): the login, its state, battery and bridge, lock and unlock - from the app
and as requests here - and their events (who, how).

One of a small family of single-purpose *tomqtt bridges (plejdtomqtt, p1metertomqtt, evoaira100sg3tomqtt, ...) that share a
config convention.

## How it works

The locks come from Yale Home's API (`api.aaecosystem.com`) and its websocket push, through
[yalexs](https://github.com/bdraco/yalexs) — the library [Home Assistant's Yale integration](https://www.home-assistant.io/integrations/yale)
is built on — used the way that integration uses it: its state for a lock and its door sensor, from the lock's detail and its
latest activities.

Yale Home only accepts OAuth, for Home Assistant's registered app, through Nabu Casa's account-link service
(`account-link.nabucasa.com`). This does the same, without Home Assistant or a Nabu Casa account: `--authorize` once, and sign in
with the Yale Home account at the link it prints; the tokens come back to it, go in the token file (root only), and it refreshes
them, through the same service, as they expire. It borrows Home Assistant's app: should Yale or Nabu Casa change that, this (and
Home Assistant's integration) breaks.

## Bluetooth

Yale's Wi-Fi bridge can be offline for days, and the lock's state is then unknown and it can't be worked. With `bluetooth=read` or
`all`, on a machine with Bluetooth in the lock's reach, this has a second route to the lock, through
[yalexs-ble](https://github.com/bdraco/yalexs-ble) (the library of Home Assistant's
[Yale Access Bluetooth](https://www.home-assistant.io/integrations/yalexs_ble)). Off by default: without it nothing here changes,
and its library isn't installed.

**Status:** written 2026-12-13, away from the lock: tested against a made-up one (`make check`) and the adapter's listening for real,
but **not yet against a Doorman L3**. Nothing official says yalexs-ble works with the L3; others' Doormans are said to speak the
same protocol.

- **One state from two routes.** The route that can see the lock. When both can and they differ, the later word - and if that's the
  bridge's, Bluetooth is asked to look again. `route` says which it was; `bridge` and `bluetooth` say how each is.
- **Without Yale.** The lock's state, lock and unlock go on with Yale or the Internet away, also after a restart. `yale/status` is
  then still `online`: it means that a route works. Who and how come only from Yale's log, so an event then says what changed
  (`"type":"state"`), not who did it.
- **Lock, unlock** (`bluetooth=all`): over Bluetooth first. No answer within 20 s: through the bridge, within the request's 60 s. But
  if the lock itself answers that it can't (jammed), that's the answer, and the bridge isn't asked.
- **The key.** The lock's offline key comes with its detail from Yale, and is kept with its address in `bluetooth-file` (root only).
  It opens the door: it's never logged, published or answered with. When the lock refuses it, Yale is asked for the one it has now;
  the same again, and it's tried once an hour. A lock no longer in the account has its key deleted.
- **How it follows the lock.** The lock's adverts say when something changed; then it's connected to, read, and let go after some
  seconds. It's also read every `bluetooth-poll` seconds. `bluetooth-connected=true` keeps the link, if its adverts turn out not to
  say: quicker, at some cost to its battery.
- **Not done:** reading the lock's own log over Bluetooth, for who and how without Yale. It marks the records as read, and they might
  then be missing from Yale's.

At the lock, in this order: is it heard, and how strongly (`yale ping`: `rssi`); is its key taken (`key`: `ok`); does a turn by hand
show within seconds (if not: `bluetooth-connected`); the door; its battery beside the app's; then `bluetooth=all`, lock, and unlock
with someone at the door; and all of it again with the bridge unplugged.

### Moving it

To the house's console (huuscon), which is next to the lock; still publishing to workshop's broker, where everything reads it.

1. On trial beside the other, on the console's own broker (`yaletomqtt.huuscon.cfg` as it is): `make`, `make authorize` (a login of its
   own: don't copy the other's tokens, as each refresh replaces them), `make install`.
2. Good for some days: on workshop `systemctl disable --now yaletomqtt`. Never two on the same topics: both would do each request.
3. Here: `mqtt-server=mqtt://workshop.local:1883`, `bluetooth=all`, `make install`.
4. `yale.js`'s `host`, and whatever checks that yaletomqtt runs on workshop.

Not affiliated with Yale.

## MQTT

| topic | retained | |
|---|---|---|
| `yale/locks/<id>` | yes | `{"id","name","house_id","model","state":"locked"\|"unlocked"\|"locking"\|"unlocking"\|"jammed"\|"unknown","door":"open"\|"closed"\|"unknown"\|"disabled","battery":70,"bridge":"online"\|"offline","ts"}`; with Bluetooth also `"bluetooth":"online"\|"offline"`, `"route":"bluetooth"\|"bridge"\|null` |
| `yale/events` | no | each operation and door change — see below |
| `yale/status` | yes | `online` (connected to Yale; or, with Bluetooth, a lock in its reach) or `offline`; again each `refresh` |
| `yale/request` | — | `{"id":"…","op":"lock","lock":"Front door"}`, `{"op":"unlock"}`; the older `{"action":"lock"}` too — see below |
| `yale/response` | no | each request's answer: `{"id","op","ok":true,"result":{…}}` or `{"id","op","ok":false,"error"}` |

`state` is `unknown` while the lock can't be reached (its bridge offline); `door` is `disabled` without its door sensor.

Events:

```
{"type":"lock","lock":"FRONT DOOR","id":"…","action":"remote_lock","state":"locked","by":"…","method":"remote","ts":…}
{"type":"door","lock":"FRONT DOOR","id":"…","door":"open","action":"dooropen","ts":…}
{"type":"state","lock":"FRONT DOOR","id":"…","state":"locked","was":"unknown","ts":…}   the lock reported a new state, no operation behind it ("route":"bluetooth": seen over that, without Yale)
{"type":"bridge","lock":"FRONT DOOR","id":"…","bridge":"online","ts":…}                its Wi-Fi bridge came or went
{"type":"bluetooth","lock":"FRONT DOOR","id":"…","bluetooth":"online","ts":…}          the lock came into Bluetooth's reach, or went
{"type":"request","ok":false,"error":"…","request":"…","ts":…}                         a request refused or failed
```

An operation's `state` is the one it left the lock in (an unlock's is `unlocked`, though the lock may be locked again by the
time it's published). `method` is `keypad`, `tag`, `remote` (the app from afar, or a request here), `manual`, `autolock` or `mobile` (the app, by
Bluetooth); `by` is who, when Yale knows. A request done over Bluetooth has `bluetooth`, at once, and no `by`.

The push from Yale says what state the lock is in, not who or how: an operation comes from Yale's log a few seconds after
(so its event is that late). A push with no operation in the log behind it - the bridge back after a while, reporting the state
it's in - is a `state` event, and only if the state isn't the one already known. The lock's detail (its bridge, battery) is
read every 15 minutes, and at once when a lock whose bridge reads offline is heard from.

A lock left alone says nothing for days. So every `refresh` seconds, on the clock (by default 00:00, 06:00, 12:00 and 18:00 UTC), each lock's
detail is read afresh and published, changed or not, and `yale/status` said again (its beat): its topics are then never more
than 6 hours old while Yale answers, and an absence means something.

Requests — the house's huustool protocol (`include/huustool_bridge.py`): `{"id","op",…}` on `yale/request`, the
answer on `yale/response`, carrying the request's `id`. The lock by id or name, or left out when there's only one:

| op | takes | |
|---|---|---|
| `ping` | | name, host, uptime, and Yale's connection, its push, each lock (`link`) |
| `describe` | | the ops, their arguments, which write |
| `refresh` | | each lock's detail afresh from Yale, published |
| `lock`, `unlock` | `lock` | the operation, waited for (60 s): `{"lock","id","action","state","door"}`. Logged |
| `log` | `lock`, `limit` (1..50, 10) | Yale's activity log for the lock: `{"ts","type","action","by","method"}` each |
| `detail` | `lock` | the lock's raw detail from Yale — its keys, PINs, users and push channel redacted |

```
mosquitto_pub -t yale/request -m '{"id":"1","op":"lock"}'
mosquitto_pub -t yale/request -m '{"lock":"FRONT DOOR","action":"unlock"}'     the older form: still works
```

The result shows on `yale/locks/…` and `yale/events` as the lock reports it; a refused request is an event too
(`{"type":"request","ok":false,…}`). `requests=read` refuses lock and unlock, `requests=none` takes no requests;
`all` by default.

### The tool: `yale`

`yale.js` - `huustool yale <command>`, or on its own, `./yale.js <command>` (after `npm install`):

    yale [status]              the daemon, Yale's connection and push, each lock (its bridge, battery, state)
    yale state                 each lock: locked or not, its door, battery, bridge
    yale lock [lock]           lock it (with only one lock, its name left out)
    yale unlock [lock]         unlock it
    yale log [lock] [-n N]     Yale's activity log: who did what, how
    yale detail [lock]         the lock's raw detail (redacted)
    yale events                follow what happens, live
    yale ping | describe | refresh | request <op> key=value… | watch

`make install` links it into `/usr/local/lib/huustool/`, where `huustool` finds it.

## Build and install

Python 3.10 or newer (3.11 for Bluetooth, and BlueZ), and python3-venv; the dependencies (`requirements.txt`) go in `.venv`.

    make                    # the venv
    make authorize          # once: sign in with the Yale Home account at the link it prints
    make test               # run against the local .cfg, with debug
    make lint
    make check              # the Bluetooth route's tests: nothing real is touched (needs mosquitto, and bluetooth=read|all in the .cfg)

**Host-specific config convention:** the Makefile installs `yaletomqtt.<hostname>.cfg` if it exists, otherwise the generic
`yaletomqtt.cfg`. The config holds no secrets: the tokens are in the token file.

    make install            # config  -> /etc/default/yaletomqtt
                            # unit    -> yaletomqtt.service (enabled, restarted), running from this directory
                            # tool    -> /usr/local/lib/huustool/yale.js (a link)
    make restart

## Configuration

A `key=value` config file (`--config <file>`, default `yaletomqtt.cfg`); each key is also a `--key value` flag.

| key | default | |
|---|---|---|
| `mqtt-server` | `mqtt://localhost` | broker URL |
| `mqtt-client` | `yaletomqtt` | client id (prefix) |
| `mqtt-topic` | `yale` | the topics' prefix |
| `token-file` | `/var/lib/yaletomqtt/tokens.json` | the OAuth tokens (root only), written by `--authorize` |
| `refresh` | `21600` | seconds between fresh reads of each lock, published changed or not, and the status (on the clock; min 60) |
| `requests` | `all` | `all`, `read` (lock and unlock refused), `none` (no requests) |
| `bluetooth` | `none` | `none`, `read` (the locks' state over Bluetooth too), `all` (lock and unlock as well) |
| `bluetooth-adapter` | (none) | `hci0`, say; BlueZ's default one |
| `bluetooth-poll` | `900` | seconds between readings of each lock, whatever its adverts say (min 60) |
| `bluetooth-connected` | `false` | keep the link to the lock |
| `bluetooth-file` | `/var/lib/yaletomqtt/bluetooth.json` | the locks' addresses and keys (root only), from Yale |
| `mqtt-username` | (none) | the broker's login, if it has one |
| `mqtt-password` | (none) | its password (in the startup line only as `(set)`) |
| `debug` | `false` | log every event and change, and yalexs's own debug |

## License

CC BY-NC-SA 4.0 — see [LICENSE](LICENSE).
