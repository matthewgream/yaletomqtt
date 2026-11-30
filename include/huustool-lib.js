// -----------------------------------------------------------------------------------------------------------------------------------------
// huustool-lib: the shared part of the house's command line tools (huustool, and each bridge's own <tool>.js) - all of it over MQTT.
//
// A tool is a module: { name, title, bridge, topics, status, commands }. It runs on its own (`./evoair.js status`, through
// standalone()) or inside huustool (`huustool evoair status`, through run()), which loads every tool and shares one connection
// between them. A tool never talks to its device itself: it reads the bridge's retained topics, and asks the bridge, which owns the
// device's connection, through the bridge's request topic:
//
//   <prefix>/status     retained: online / offline (the bridge's will)
//   <prefix>/request    {"id":"…","op":"…",…its arguments}
//   <prefix>/response   {"id":"…","op":"…","ok":true,"result":…} or {"id","op","ok":false,"error":"…"}
//
// Every bridge with requests answers ping (who and where it is, how long it's been up, how its connections are), describe (its ops,
// their arguments, which of them write) and refresh (read the device afresh, and publish). Its own ops follow; `<tool> request <op>
// key=value …` sends any of them, so every op can be reached even without a command for it. A command that asks for one op is named
// as the op is (modbus-read; typed as two words, it's found too), so that help and describe say the same.
//
// A command: { help, usage, flags, aliases, write, run, show } - write is true for one that changes the device (--confirm asks first),
// or a function of its words (winter on writes, winter alone doesn't).
//
// This file is copied, byte-identical, into each repo that has a tool (include/huustool-lib.js); the master is huusmon's.
// -----------------------------------------------------------------------------------------------------------------------------------------

'use strict';

const crypto = require('crypto');
const os = require('os');
const readline = require('readline');

const LIB_VERSION = 1;

// -----------------------------------------------------------------------------------------------------------------------------------------
// output: colours (when it's a terminal), widths that ignore them, and the formats the tools share
// -----------------------------------------------------------------------------------------------------------------------------------------

const COLOURS = { reset: '\x1b[0m', dim: '\x1b[2m', bold: '\x1b[1m', red: '\x1b[31m', green: '\x1b[32m', yellow: '\x1b[33m', blue: '\x1b[34m', cyan: '\x1b[36m' };
const NO_COLOURS = Object.fromEntries(Object.keys(COLOURS).map((k) => [k, '']));

const stripAnsi = (s) => String(s).replace(/\x1b\[[0-9;]*m/g, '');
const visibleLength = (s) => [...stripAnsi(s)].length;

function pad(s, n, right = false) {
    s = String(s ?? '');
    const length = visibleLength(s);
    if (length > n) return [...stripAnsi(s)].slice(0, Math.max(n - 1, 0)).join('') + '…';
    const fill = ' '.repeat(n - length);
    return right ? fill + s : s + fill;
}

function ago(seconds) {
    if (seconds == null || !Number.isFinite(seconds)) return '-';
    seconds = Math.max(0, Math.round(seconds));
    const d = Math.floor(seconds / 86400),
        h = Math.floor((seconds % 86400) / 3600),
        m = Math.floor((seconds % 3600) / 60),
        s = seconds % 60;
    if (d > 0) return `${d}d ${h}h`;
    if (h > 0) return `${h}h ${m}m`;
    if (m > 0) return `${m}m`;
    return `${s}s`;
}

// a payload's own time: "ts" (unix seconds, the house bridges), "timestamp" (ISO, or unix seconds), else none
function stamp(value) {
    if (value == null || typeof value !== 'object') return null;
    for (const key of ['ts', 'timestamp', 'time']) {
        const v = value[key];
        if (typeof v === 'number') return v > 1e12 ? v / 1000 : v;
        if (typeof v === 'string') {
            const t = Date.parse(v);
            if (!Number.isNaN(t)) return t / 1000;
            if (/^\d{14}$/.test(v)) return Date.parse(`${v.slice(0, 4)}-${v.slice(4, 6)}-${v.slice(6, 8)}T${v.slice(8, 10)}:${v.slice(10, 12)}:${v.slice(12, 14)}`) / 1000;
        }
    }
    return null;
}

const now = () => Date.now() / 1000;

function clock(t) {
    if (t == null) return '-';
    const d = new Date(t * 1000),
        today = new Date();
    const hm = d.toTimeString().slice(0, 8);
    return d.toDateString() === today.toDateString() ? hm : `${d.toISOString().slice(0, 10)} ${hm}`;
}

const FORMAT = {
    ago,
    clock,
    stamp,
    since: (t) => (t == null ? '-' : `${clock(t)} (${ago(now() - t)} ago)`),
    bytes: (b) => (b == null ? '-' : b >= 1e9 ? (b / 1e9).toFixed(1) + 'G' : b >= 1e6 ? (b / 1e6).toFixed(1) + 'M' : b >= 1e3 ? (b / 1e3).toFixed(1) + 'K' : String(b)),
    kb: (kb) => (kb == null ? '-' : kb >= 1048576 ? (kb / 1048576).toFixed(1) + 'G' : kb >= 1024 ? (kb / 1024).toFixed(0) + 'M' : kb + 'K'),
    pct: (v) => (v == null ? '-' : Number(v).toFixed(1) + '%'),
    temp: (v) => (v == null ? '-' : Number(v).toFixed(1) + '°C'),
    num: (v, digits = 1) => (v == null || !Number.isFinite(Number(v)) ? '-' : Number(v).toFixed(digits)),
};

// -----------------------------------------------------------------------------------------------------------------------------------------
// MQTT: one connection, its subscriptions shared by whoever listens
// -----------------------------------------------------------------------------------------------------------------------------------------

function topicMatches(pattern, topic) {
    const p = pattern.split('/'),
        t = topic.split('/');
    for (let i = 0; i < p.length; i++) {
        if (p[i] === '#') return true;
        if (i >= t.length) return false;
        if (p[i] !== '+' && p[i] !== t[i]) return false;
    }
    return p.length === t.length;
}

function decode(payload) {
    const text = payload.toString();
    try {
        return { text, value: JSON.parse(text) };
    } catch {
        return { text, value: text };
    }
}

class Connection {
    constructor(options) {
        this.options = options;
        this.client = null;
        this.connecting = null;
        this.listeners = new Set(); // { patterns, handler }
        this.subscribed = new Map(); // pattern -> count
    }

    async open() {
        if (this.client) return this.client;
        if (this.connecting) return this.connecting;
        let mqtt;
        try {
            mqtt = require('mqtt');
        } catch {
            throw new Error("the 'mqtt' package isn't installed here: npm install (in this tool's directory)");
        }
        const { server, username, password, timeout } = this.options;
        this.connecting = new Promise((resolve, reject) => {
            const client = mqtt.connect(server, {
                clientId: `huustool-${os.hostname()}-${crypto.randomBytes(3).toString('hex')}`,
                connectTimeout: Math.max(timeout, 3000),
                reconnectPeriod: 0,
                ...(username ? { username, password } : {}),
            });
            const fail = (e) => {
                client.end(true);
                reject(new Error(`mqtt: can't connect to ${server}: ${e?.message || e}`));
            };
            client.once('error', fail);
            client.once('close', () => fail('closed'));
            client.once('connect', () => {
                client.removeAllListeners('error');
                client.removeAllListeners('close');
                client.on('error', (e) => process.stderr.write(`mqtt: ${e.message}\n`));
                client.on('message', (topic, payload, packet) => {
                    const message = { topic, ...decode(payload), retained: Boolean(packet.retain), t: now() };
                    message.ts = stamp(message.value);
                    for (const l of this.listeners) if (l.patterns.some((p) => topicMatches(p, topic))) l.handler(message);
                });
                this.client = client;
                resolve(client);
            });
        });
        return this.connecting;
    }

    async subscribe(patterns) {
        const client = await this.open();
        const fresh = patterns.filter((p) => !this.subscribed.get(p));
        for (const p of patterns) this.subscribed.set(p, (this.subscribed.get(p) || 0) + 1);
        if (fresh.length) await client.subscribeAsync(fresh, { qos: 0 });
    }

    async unsubscribe(patterns) {
        const stale = [];
        for (const p of patterns) {
            const n = (this.subscribed.get(p) || 1) - 1;
            if (n <= 0) (this.subscribed.delete(p), stale.push(p));
            else this.subscribed.set(p, n);
        }
        if (stale.length && this.client) await this.client.unsubscribeAsync(stale).catch(() => {});
    }

    listen(patterns, handler) {
        const listener = { patterns, handler };
        this.listeners.add(listener);
        return () => this.listeners.delete(listener);
    }

    async publish(topic, payload, { retain = false, qos = 1 } = {}) {
        const client = await this.open();
        await client.publishAsync(topic, typeof payload === 'string' ? payload : JSON.stringify(payload), { retain, qos });
    }

    async close() {
        if (this.client) await this.client.endAsync().catch(() => {});
        this.client = null;
    }
}

// -----------------------------------------------------------------------------------------------------------------------------------------
// the context a command runs in: the connection, the options, and the helpers
// -----------------------------------------------------------------------------------------------------------------------------------------

class Context {
    constructor(options, connection) {
        this.options = options;
        this.connection = connection || new Connection(options);
        this.json = options.json;
        this.verbose = options.verbose;
        this.C = options.colour ? COLOURS : NO_COLOURS;
        this.fmt = FORMAT;
        this.pad = pad;
        this.now = now;
    }

    // the retained (and any arriving) messages on these topics: subscribed, collected until they stop coming, a Map topic -> message
    async snapshot(patterns, { wait = this.options.timeout, quiet = 250 } = {}) {
        patterns = [].concat(patterns);
        const messages = new Map();
        let last = Date.now();
        const stop = this.connection.listen(patterns, (m) => {
            messages.set(m.topic, m);
            last = Date.now();
        });
        try {
            await this.connection.subscribe(patterns);
            const started = Date.now();
            last = Math.max(last, started);
            while (Date.now() - started < wait && Date.now() - last < quiet) await sleep(25);
        } finally {
            stop();
            await this.connection.unsubscribe(patterns);
        }
        return new Map([...messages.entries()].sort(([a], [b]) => a.localeCompare(b)));
    }

    // one retained message's value (or undefined)
    async retained(topic, options) {
        return (await this.snapshot([topic], options)).get(topic)?.value;
    }

    // ask a bridge: publish to <prefix>/request, wait for its answer on <prefix>/response; its result, or an Error with its reason
    async request(prefix, op, args = {}, { timeout = this.options.timeout } = {}) {
        const id = crypto.randomBytes(4).toString('hex');
        const responses = `${prefix}/response`;
        let resolve;
        const answered = new Promise((r) => (resolve = r));
        const stop = this.connection.listen([responses], (m) => {
            if (m.value && typeof m.value === 'object' && m.value.id === id) resolve(m.value);
        });
        try {
            await this.connection.subscribe([responses]);
            const request = { id, op, ...args };
            if (this.verbose) process.stderr.write(`> ${prefix}/request ${JSON.stringify(request)}\n`);
            await this.connection.publish(`${prefix}/request`, request);
            const response = await Promise.race([answered, sleep(timeout).then(() => null)]);
            if (this.verbose && response) process.stderr.write(`< ${responses} ${JSON.stringify(response)}\n`);
            if (!response) throw Object.assign(new Error(`${prefix}: no answer to '${op}' in ${ago(timeout / 1000)} (is its bridge running, with requests on?)`), { timedOut: true });
            if (!response.ok) throw Object.assign(new Error(`${op}: ${response.error || 'refused'}`), { response });
            return response.result;
        } finally {
            stop();
            await this.connection.unsubscribe([responses]);
        }
    }

    // follow these topics until interrupted (or for --for seconds): each message to handler(message)
    async watch(patterns, handler, { seconds = this.options.for } = {}) {
        patterns = [].concat(patterns);
        const stop = this.connection.listen(patterns, handler);
        await this.connection.subscribe(patterns);
        await new Promise((resolve) => {
            const done = () => (process.off('SIGINT', done), resolve());
            process.once('SIGINT', done);
            if (seconds) setTimeout(done, seconds * 1000);
        });
        stop();
        await this.connection.unsubscribe(patterns);
    }

    async publish(topic, payload, options) {
        return this.connection.publish(topic, payload, options);
    }

    // before a write: asked only with --confirm (or HUUSTOOL_CONFIRM=1), else it just goes
    async confirm(what) {
        if (!this.options.confirm) return true;
        if (!process.stdin.isTTY) throw new Error(`${what}: --confirm, but there's no terminal to ask on`);
        const rl = readline.createInterface({ input: process.stdin, output: process.stderr });
        const answer = await new Promise((r) => rl.question(`${what} - go ahead? [y/N] `, r));
        rl.close();
        if (!/^y(es)?$/i.test(answer.trim())) throw new Error('not confirmed');
        return true;
    }

    print(...lines) {
        for (const line of lines) process.stdout.write(`${line}\n`);
    }

    // columns: [{ title, align: 'right', width }] (width: the widest, by default); rows: arrays of strings (colours allowed)
    table(columns, rows, { indent = '' } = {}) {
        const widths = columns.map((c, i) => c.width ?? Math.max(visibleLength(c.title), ...rows.map((r) => visibleLength(r[i] ?? ''))));
        const line = (cells) =>
            indent +
            cells
                .map((cell, i) => (i === cells.length - 1 && columns[i].align !== 'right' ? String(cell ?? '') : pad(cell, widths[i], columns[i].align === 'right')))
                .join('  ')
                .replace(/\s+$/, '');
        this.print(`${this.C.bold}${line(columns.map((c) => c.title))}${this.C.reset}`);
        for (const r of rows) this.print(line(r));
    }

    // an object as "key: value" lines, nested objects indented; for a state nobody wrote a view for
    fields(value, indent = '  ') {
        const C = this.C;
        const width = Math.max(0, ...Object.keys(value || {}).map((k) => k.length));
        for (const [k, v] of Object.entries(value || {})) {
            if (v && typeof v === 'object' && !Array.isArray(v) && Object.keys(v).length > 0 && JSON.stringify(v).length > 80) {
                this.print(`${indent}${C.dim}${k}:${C.reset}`);
                this.fields(v, indent + '  ');
            } else this.print(`${indent}${C.dim}${pad(k + ':', width + 1)}${C.reset} ${typeof v === 'string' ? v : JSON.stringify(v)}`);
        }
    }

    // the status helpers, for a tool's own status(): its bridge's checks ({ checks, ping }), and a topic's freshness (a check)
    bridgeStatus(tool) {
        return bridgeStatus(this, tool);
    }

    freshness(what, message, every, options) {
        return freshness(this, what, message, every, options);
    }

    level(level, text = level) {
        const C = this.C;
        return `${{ ok: C.green, warn: C.yellow, bad: C.red, off: C.red }[level] || ''}${text}${C.reset}`;
    }
}

// -----------------------------------------------------------------------------------------------------------------------------------------
// status: each tool's checks - { what, level: ok|warn|bad|off, text } - the first ones about its bridge, from these helpers
// -----------------------------------------------------------------------------------------------------------------------------------------

const LEVELS = ['ok', 'warn', 'bad', 'off'];
const worst = (checks) => checks.reduce((w, c) => (LEVELS.indexOf(c.level) > LEVELS.indexOf(w) ? c.level : w), 'ok');

// the bridge: its retained status, and (if it takes requests) its answer to ping; { checks, ping }
async function bridgeStatus(ctx, tool) {
    const bridge = tool.bridge || {};
    const prefix = bridge.prefix || tool.name;
    const checks = [];
    let ping = null;
    const [status, answer] = await Promise.all([
        bridge.status === false ? undefined : ctx.retained(`${prefix}/status`, { wait: Math.min(ctx.options.timeout, 1500) }),
        bridge.requests ? ctx.request(prefix, 'ping', {}, { timeout: Math.min(ctx.options.timeout, 3000) }).catch((e) => e) : null,
    ]);
    if (answer && !(answer instanceof Error)) ping = answer;
    const name = bridge.name || tool.name;
    if (ping) {
        const who = [`${ping.name || name}${ping.host ? ` on ${ping.host}` : ''}`, ping.uptime != null ? `up ${ago(ping.uptime)}` : null, ping.requests && ping.requests !== 'all' ? `requests ${ping.requests}` : null];
        checks.push({ what: 'bridge', level: status === 'offline' ? 'warn' : 'ok', text: `${status === 'offline' ? 'says offline, but answers' : 'online'}: ${who.filter(Boolean).join(', ')}` });
    } else if (status === 'online') checks.push({ what: 'bridge', level: bridge.requests ? 'warn' : 'ok', text: `online (${name})${bridge.requests ? `, but no answer to ping: ${answer?.message || 'none'}` : ''}` });
    else if (status === 'offline') checks.push({ what: 'bridge', level: 'off', text: `offline: ${name} has gone (its will), or stopped` });
    else if (bridge.status !== false) checks.push({ what: 'bridge', level: bridge.requests ? 'off' : 'warn', text: `no ${prefix}/status${bridge.requests ? `, and no answer: ${answer?.message}` : ''}` });
    return { checks, ping };
}

// a topic's freshness: ok within every*late (default 3 intervals), else late; none at all: off
function freshness(ctx, what, message, every, { late = 3, describe } = {}) {
    if (!message) return { what, level: 'off', text: 'nothing (no retained message)' };
    const t = message.ts ?? null;
    const age = t != null ? now() - t : null;
    const text = `${t != null ? FORMAT.since(t) : 'retained, no time in it'}${describe ? `: ${describe(message.value)}` : ''}`;
    if (age != null && every && age > every * late) return { what, level: 'bad', text: `late: last ${text} (every ${ago(every)})` };
    return { what, level: 'ok', text };
}

function showStatus(ctx, tool, checks) {
    const C = ctx.C;
    ctx.print(`${C.bold}${tool.name}${C.reset}  ${C.dim}${tool.title || ''}${C.reset}`);
    const width = Math.max(6, ...checks.map((c) => c.what.length));
    for (const c of checks) ctx.print(`  ${ctx.level(c.level, pad(c.level, 4))}  ${pad(c.what, width)}  ${c.text}`);
}

// -----------------------------------------------------------------------------------------------------------------------------------------
// the commands every tool has: status, state, watch, help; and for a bridge with requests: ping, describe, refresh, request
// -----------------------------------------------------------------------------------------------------------------------------------------

function parseValue(text) {
    if (text === 'true') return true;
    if (text === 'false') return false;
    if (text === 'null') return null;
    if (/^-?\d+(\.\d+)?$/.test(text)) return Number(text);
    if (/^0x[0-9a-f]+$/i.test(text)) return parseInt(text, 16);
    if (/^[[{]/.test(text))
        try {
            return JSON.parse(text);
        } catch {}
    return text;
}

function builtins(tool) {
    const prefix = tool.bridge?.prefix || tool.name;
    const topics = [].concat(tool.topics || [`${prefix}/#`]);
    const commands = {
        status: {
            help: 'its bridge, the connections, the device',
            run: async (ctx) => (tool.status ? tool.status(ctx) : (await bridgeStatus(ctx, tool)).checks),
            show: (ctx, checks) => showStatus(ctx, tool, checks),
            exit: (checks) => (['bad', 'off'].includes(worst(checks)) ? 2 : 0),
        },
        state: {
            help: 'a snapshot: every retained topic',
            run: async (ctx) => Object.fromEntries([...(await ctx.snapshot(topics))].map(([t, m]) => [t, m.value])),
            show: (ctx, state) => {
                for (const [topic, value] of Object.entries(state)) {
                    const t = stamp(value);
                    ctx.print(`${ctx.C.bold}${topic}${ctx.C.reset}${t != null ? `  ${ctx.C.dim}${FORMAT.since(t)}${ctx.C.reset}` : ''}`);
                    if (value && typeof value === 'object') ctx.fields(value);
                    else ctx.print(`  ${value}`);
                }
            },
        },
        watch: {
            help: 'follow its topics, live (--for <seconds>; Ctrl-C ends it)',
            usage: '[topic-filter]',
            run: async (ctx, [filter]) => {
                const C = ctx.C;
                await ctx.watch(filter ? [filter] : topics, (m) => {
                    if (ctx.json) ctx.print(JSON.stringify({ topic: m.topic, t: m.t, value: m.value }));
                    else ctx.print(`${C.dim}${clock(m.t)}${C.reset} ${C.bold}${m.topic}${C.reset} ${m.retained ? `${C.dim}(retained)${C.reset} ` : ''}${m.text.length > 400 ? m.text.slice(0, 400) + '…' : m.text}`);
                });
                return undefined;
            },
        },
    };
    if (tool.bridge?.requests) {
        Object.assign(commands, {
            ping: { help: 'ask the bridge who and how it is', run: (ctx) => ctx.request(prefix, 'ping') },
            describe: {
                help: "the bridge's ops: what each takes, and which of them write",
                run: (ctx) => ctx.request(prefix, 'describe'),
                show: (ctx, result) =>
                    ctx.table(
                        [{ title: 'op' }, { title: 'arguments' }, { title: '' }, { title: '' }],
                        (result.ops || []).map((o) => [o.op, o.args || '', o.write ? ctx.level('warn', 'write') : '', o.help || ''])
                    ),
            },
            refresh: { help: 'have the bridge read the device afresh, and publish', run: (ctx) => ctx.request(prefix, 'refresh', {}, { timeout: Math.max(ctx.options.timeout, 15000) }) },
            request: {
                help: 'any op of the bridge, with its arguments (key=value; values as JSON where they parse)',
                usage: '<op> [key=value …]',
                run: async (ctx, [op, ...pairs]) => {
                    if (!op) throw new Error('request: which op? (describe lists them)');
                    const args = Object.fromEntries(
                        pairs.map((p) => {
                            const i = p.indexOf('=');
                            if (i < 1) throw new Error(`request: '${p}' isn't key=value`);
                            return [p.slice(0, i), parseValue(p.slice(i + 1))];
                        })
                    );
                    return ctx.request(prefix, op, args, { timeout: Math.max(ctx.options.timeout, 30000) });
                },
            },
        });
    }
    return commands;
}

function commandsOf(tool) {
    return { ...builtins(tool), ...(tool.commands || {}) };
}

function showHelp(ctx, tool, invoked) {
    const C = ctx.C;
    const rows = [];
    const walk = (commands, path) => {
        for (const [name, c] of Object.entries(commands)) {
            if (c.commands) walk(c.commands, [...path, name]);
            else rows.push([[...path, [name, ...(c.aliases || [])].join('|'), c.usage || ''].join(' ').trim(), c.write ? ctx.level('warn', 'write') : '', c.help || '']);
        }
    };
    walk(commandsOf(tool), []);
    const bridge = tool.bridge ? ` - ${tool.bridge.name || ''}${tool.bridge.host ? ` @ ${tool.bridge.host}` : ''}` : '';
    ctx.print(`${C.bold}${invoked} <command>${C.reset}  ${tool.title || ''}${C.dim}${bridge}${C.reset}`, '');
    ctx.table([{ title: 'command' }, { title: '' }, { title: '' }], rows, { indent: '  ' });
    ctx.print('', `${C.dim}  options: --json, --server <url>, --timeout <ms>, --confirm (ask before writes), --for <seconds> (watch), -v${C.reset}`);
}

// -----------------------------------------------------------------------------------------------------------------------------------------
// the command line: options anywhere (--json, --server, ...), then the words: <tool> <command> [<subcommand>] [args]
// -----------------------------------------------------------------------------------------------------------------------------------------

const OPTIONS = {
    'server': 'string',
    'username': 'string',
    'password': 'string',
    'timeout': 'number',
    'for': 'number',
    'json': 'boolean',
    'confirm': 'boolean',
    'verbose': 'boolean',
    'no-colour': 'boolean',
    'no-color': 'boolean',
    'help': 'boolean',
};
const SHORT = { v: 'verbose', h: 'help', j: 'json' };

function parseArgs(argv) {
    const env = process.env;
    const options = {
        server: env.HUUSTOOL_SERVER || env.MQTT_SERVER || 'mqtt://localhost',
        username: env.HUUSTOOL_USERNAME || '',
        password: env.HUUSTOOL_PASSWORD || '',
        timeout: Number(env.HUUSTOOL_TIMEOUT) || 3000,
        for: 0,
        json: false,
        confirm: env.HUUSTOOL_CONFIRM === '1',
        verbose: false,
        colour: process.stdout.isTTY && !env.NO_COLOR,
        help: false,
    };
    const words = [];
    for (let i = 0; i < argv.length; i++) {
        const a = argv[i];
        if (a === '--') {
            words.push(...argv.slice(i + 1));
            break;
        }
        const long = a.match(/^--([a-z][a-z0-9-]*)(?:=(.*))?$/i);
        const short = a.match(/^-([a-z])$/i);
        const name = long ? long[1] : short ? SHORT[short[1]] : null;
        if (name && OPTIONS[name]) {
            if (name === 'no-colour' || name === 'no-color') options.colour = false;
            else if (OPTIONS[name] === 'boolean') options[name] = true;
            else {
                const value = long?.[2] ?? argv[++i];
                if (value === undefined) throw new Error(`--${name}: needs a value`);
                options[name] = OPTIONS[name] === 'number' ? Number(value) : value;
            }
        } else words.push(a); // a word, or a command's own flag (read once the command is known: commandFlags)
    }
    return { options, words };
}

// a command's own flags, out of its words: flags: { n: 'number', all: 'boolean', … } - a value flag takes the next word; one not
// declared is a boolean. -x and --x alike; --x=value too
function commandFlags(command, words) {
    const declared = command.flags || {};
    const rest = [],
        flags = {};
    for (let i = 0; i < words.length; i++) {
        const a = words[i];
        const m = a.match(/^--?([a-z][a-z0-9-]*)(?:=(.*))?$/i);
        if (!m || /^-\d/.test(a)) {
            rest.push(a);
            continue;
        }
        const [, name, inline] = m;
        if (declared[name] && declared[name] !== 'boolean') {
            const value = inline ?? words[++i];
            if (value === undefined) throw new Error(`-${name.length > 1 ? '-' : ''}${name}: needs a value`);
            flags[name] = declared[name] === 'number' ? Number(value) : value;
            if (declared[name] === 'number' && !Number.isFinite(flags[name])) throw new Error(`-${name.length > 1 ? '-' : ''}${name}: a number`);
        } else flags[name] = inline !== undefined ? parseValue(inline) : true;
    }
    return { rest, flags };
}

// a command by its name, or one of its aliases; and a command named for its bridge's op (modbus-read) typed as two words (modbus read)
function findCommand(level, rest) {
    const byName = (word) => (Object.hasOwn(level, word) ? level[word] : Object.values(level).find((c) => c.aliases?.includes(word)));
    let c = byName(rest[0]);
    if (!c && rest.length > 1 && (c = byName(`${rest[0]}-${rest[1]}`))) rest.splice(0, 2, `${rest[0]}-${rest[1]}`);
    return c;
}

// run one command of a tool: words after the tool's name; its exit code
async function runTool(ctx, tool, words, invoked) {
    const commands = commandsOf(tool);
    if (ctx.options.help || words[0] === 'help') return (showHelp(ctx, tool, invoked), 0);
    let command = null,
        path = [],
        level = commands,
        rest = [...words];
    if (rest.length === 0) rest = [tool.default || 'status'];
    while (rest.length) {
        const c = findCommand(level, rest);
        if (!c) break;
        path.push(rest.shift());
        if (c.commands) level = c.commands;
        else {
            command = c;
            break;
        }
    }
    if (!command) {
        if (path.length && level !== commands) {
            const group = path.join(' ');
            throw new Error(`${invoked} ${group}: one of ${Object.keys(level).join(', ')}${rest[0] ? ` (not '${rest[0]}')` : ''}`);
        }
        throw new Error(`${invoked}: no command '${rest[0]}' (${invoked} help)`);
    }
    const parsed = commandFlags(command, rest);
    const flags = parsed.flags;
    rest = parsed.rest;
    const writes = typeof command.write === 'function' ? command.write(rest, flags) : command.write; // a function: whether these words write
    if (writes) await ctx.confirm(`${invoked} ${path.join(' ')} ${rest.join(' ')}`.trim());
    const result = await command.run(ctx, rest, flags);
    if (result !== undefined) {
        if (ctx.json) ctx.print(JSON.stringify(result, null, 2));
        else if (command.show) command.show(ctx, result, rest, flags);
        else if (result && typeof result === 'object') ctx.fields(result, '');
        else ctx.print(String(result));
    }
    return command.exit ? command.exit(result) : 0;
}

// all of them: a line each - the worst of its checks, and what it says
async function statusAll(ctx, tools) {
    const results = await Promise.all(
        tools.map(async (tool) => {
            try {
                const checks = await commandsOf(tool).status.run(ctx, [], {});
                return { tool, checks };
            } catch (e) {
                return { tool, checks: [{ what: 'status', level: 'bad', text: e.message }] };
            }
        })
    );
    if (ctx.json) {
        ctx.print(JSON.stringify(Object.fromEntries(results.map(({ tool, checks }) => [tool.name, { level: worst(checks), checks }])), null, 2));
    } else if (ctx.verbose) {
        for (const { tool, checks } of results) (showStatus(ctx, tool, checks), ctx.print(''));
    } else {
        const rows = results.map(({ tool, checks }) => {
            const level = worst(checks);
            const telling = checks.find((c) => c.level === level && level !== 'ok') || checks[checks.length - 1] || { what: '', text: '' };
            return [ctx.level(level), tool.name, tool.title || '', `${telling.what ? telling.what + ': ' : ''}${telling.text}`];
        });
        ctx.table([{ title: '' }, { title: 'tool' }, { title: '' }, { title: '' }], rows);
    }
    return results.some(({ checks }) => ['bad', 'off'].includes(worst(checks))) ? 2 : 0;
}

function showTools(ctx, tools, invoked) {
    const C = ctx.C;
    ctx.print(`${C.bold}${invoked} <tool> <command>${C.reset}  the house's tools, over MQTT`, '');
    ctx.table(
        [{ title: 'tool' }, { title: '' }, { title: '' }],
        tools.map((t) => [t.name, t.title || '', `${C.dim}${t.bridge ? `${t.bridge.name || ''}${t.bridge.host ? ` @ ${t.bridge.host}` : ''}` : ''}${C.reset}`]),
        { indent: '  ' }
    );
    ctx.print(
        '',
        `  ${invoked}                    every tool's status, a line each (-v: every check)`,
        `  ${invoked} <tool>             its status`,
        `  ${invoked} <tool> help        its commands`,
        `  ${invoked} watch <tool…>      follow them, live`,
        '',
        `${C.dim}  options: --json, --server <url>, --timeout <ms>, --confirm (ask before writes), --for <seconds> (watch), -v${C.reset}`
    );
}

// huustool: <tool> <command> …, or across them all
async function run(tools, argv, { invoked = 'huustool' } = {}) {
    let ctx;
    try {
        const { options, words } = parseArgs(argv);
        ctx = new Context(options);
        const byName = new Map(tools.map((t) => [t.name, t]));
        for (const t of tools) for (const a of t.aliases || []) byName.set(a, t);
        const [first, ...rest] = words;
        let code;
        if (!first || first === 'status') {
            if (options.help) code = (showTools(ctx, tools, invoked), 0);
            else {
                const chosen = rest.length ? rest.map((n) => byName.get(n) || fail(`no tool '${n}'`)) : tools;
                code = chosen.length === 1 && rest.length ? await runTool(ctx, chosen[0], ['status'], `${invoked} ${chosen[0].name}`) : await statusAll(ctx, chosen);
            }
        } else if (first === 'help' || first === 'list') code = (showTools(ctx, tools, invoked), 0);
        else if (first === 'watch' && rest.length && rest.every((n) => byName.has(n))) {
            const C = ctx.C;
            const chosen = rest.map((n) => byName.get(n));
            const patterns = chosen.flatMap((t) => [].concat(t.topics || [`${t.bridge?.prefix || t.name}/#`]));
            await ctx.watch(patterns, (m) => {
                if (ctx.json) ctx.print(JSON.stringify({ topic: m.topic, t: m.t, value: m.value }));
                else ctx.print(`${C.dim}${clock(m.t)}${C.reset} ${C.bold}${m.topic}${C.reset} ${m.retained ? `${C.dim}(retained)${C.reset} ` : ''}${m.text.length > 400 ? m.text.slice(0, 400) + '…' : m.text}`);
            });
            code = 0;
        } else {
            const tool = byName.get(first);
            if (!tool) throw new Error(`no tool '${first}' (${invoked} list)`);
            code = await runTool(ctx, tool, rest, invoked === tool.name ? invoked : `${invoked} ${tool.name}`);
        }
        await ctx.connection.close();
        return code;
    } catch (e) {
        process.stderr.write(`${invoked}: ${e.message}\n`);
        if (ctx) await ctx.connection.close();
        return 1;
    }
}

// a tool on its own: `./evoair.js status` is `huustool evoair status`
function standalone(tool) {
    run([tool], [tool.name, ...process.argv.slice(2)], { invoked: tool.name }).then((code) => process.exit(code));
}

function fail(message) {
    throw new Error(message);
}

function sleep(ms) {
    return new Promise((r) => setTimeout(r, ms));
}

module.exports = { LIB_VERSION, run, standalone, Context, Connection, bridgeStatus, freshness, worst, topicMatches, parseValue, FORMAT, pad };
