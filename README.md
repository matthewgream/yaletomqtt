# yaletomqtt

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

The lock's offline (Bluetooth) key comes with it, and is noted in the log — never shown — for a local route to the lock later.

Not affiliated with Yale.

## MQTT

| topic | retained | |
|---|---|---|
| `yale/locks/<id>` | yes | `{"id","name","house_id","model","state":"locked"\|"unlocked"\|"locking"\|"unlocking"\|"jammed"\|"unknown","door":"open"\|"closed"\|"unknown"\|"disabled","battery":70,"bridge":"online"\|"offline","ts"}` |
| `yale/events` | no | each operation and door change — see below |
| `yale/status` | yes | `online` (connected to Yale) or `offline`; again each `refresh` |
| `yale/request` | — | `{"id":"…","op":"lock","lock":"Front door"}`, `{"op":"unlock"}`; the older `{"action":"lock"}` too — see below |
| `yale/response` | no | each request's answer: `{"id","op","ok":true,"result":{…}}` or `{"id","op","ok":false,"error"}` |

`state` is `unknown` while the lock can't be reached (its bridge offline); `door` is `disabled` without its door sensor.

Events:

```
{"type":"lock","lock":"FRONT DOOR","id":"…","action":"remote_lock","state":"locked","by":"…","method":"remote","ts":…}
{"type":"door","lock":"FRONT DOOR","id":"…","door":"open","action":"dooropen","ts":…}
{"type":"state","lock":"FRONT DOOR","id":"…","state":"locked","was":"unknown","ts":…}   the lock reported a new state, no operation behind it
{"type":"bridge","lock":"FRONT DOOR","id":"…","bridge":"online","ts":…}                its Wi-Fi bridge came or went
{"type":"request","ok":false,"error":"…","request":"…","ts":…}                         a request refused or failed
```

An operation's `state` is the one it left the lock in (an unlock's is `unlocked`, though the lock may be locked again by the
time it's published). `method` is `keypad`, `tag`, `remote` (the app from afar, or a request here), `manual`, `autolock` or `mobile` (the app, by
Bluetooth); `by` is who, when Yale knows.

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

Python 3.10 or newer, and python3-venv; the dependencies (`requirements.txt`) go in `.venv`.

    make                    # the venv
    make authorize          # once: sign in with the Yale Home account at the link it prints
    make test               # run against the local .cfg, with debug
    make lint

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
| `mqtt-username` | (none) | the broker's login, if it has one |
| `mqtt-password` | (none) | its password (in the startup line only as `(set)`) |
| `debug` | `false` | log every event and change, and yalexs's own debug |

## License

CC BY-NC-SA 4.0 — see [LICENSE](LICENSE).
