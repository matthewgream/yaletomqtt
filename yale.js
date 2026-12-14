#!/usr/bin/env node

// -----------------------------------------------------------------------------------------------------------------------------------------
// yale: the Yale locks, through yaletomqtt - a huustool tool, and on its own: ./yale.js <command>.
//
//   yale [status]             the bridge, Yale's cloud and its push, each lock (its bridge, battery, state); Bluetooth, if used
//   yale state                each lock: locked or not, its door, battery, bridge, Bluetooth
//   yale lock [lock]          lock it (the lock by name or id; with only one, left out)
//   yale unlock [lock]        unlock it
//   yale log [lock] [-n N]    Yale's activity log: who did what, and how
//   yale detail [lock]        the lock's raw detail from Yale (its keys redacted)
//   yale events               follow what happens, live (yale/events)
// -----------------------------------------------------------------------------------------------------------------------------------------

'use strict';

const PREFIX = 'yale';
const LOCK_TIMEOUT = 75000; // the bridge waits 60 s for the lock

async function locks(ctx) {
    return [...(await ctx.snapshot([`${PREFIX}/locks/+`])).values()].map((m) => m.value).filter((v) => v && typeof v === 'object');
}

function lockArgs(words) {
    const lock = words.join(' ').trim();
    return lock ? { lock } : {};
}

async function status(ctx) {
    const [{ checks, ping }, all] = await Promise.all([ctx.bridgeStatus(module.exports), locks(ctx)]);
    const yale = ping?.link?.yale;
    if (yale) checks.push({ what: 'yale', level: yale.ok ? (yale.push ? 'ok' : 'warn') : 'bad', text: yale.ok ? `connected, ${yale.push ? 'push updates live' : 'push not connected: polling'}` : 'not connected to Yale' });
    const near = ping?.link?.bluetooth;
    if (near) {
        const refused = Object.values(near.locks || {}).some((l) => l.key === 'refused');
        const text = !near.ok ? `not listening${near.error ? `: ${near.error}` : ''}` : refused ? 'listening; a lock refuses its key' : 'listening';
        checks.push({ what: 'bluetooth', level: !near.ok ? 'bad' : refused ? 'warn' : 'ok', text });
    }
    if (!all.length) checks.push({ what: 'locks', level: 'off', text: `nothing on ${PREFIX}/locks/+` });
    for (const l of all) {
        const problems = [];
        if (l.bridge === 'offline') problems.push(l.bluetooth === 'online' ? ['warn', 'its bridge is offline (Bluetooth has it)'] : ['bad', 'its bridge is offline']);
        if (l.battery != null && l.battery < 25) problems.push(['warn', `battery ${l.battery} %`]);
        if (l.state === 'jammed') problems.push(['bad', 'jammed']);
        const level = problems.some(([lv]) => lv === 'bad') ? 'bad' : problems.length ? 'warn' : 'ok';
        checks.push({
            what: l.name || l.id,
            level,
            text: `${l.state}, door ${l.door}, battery ${l.battery ?? '-'} %, bridge ${l.bridge ?? '-'}${l.bluetooth ? `, bluetooth ${l.bluetooth}` : ''}${problems.length ? ` - ${problems.map(([, t]) => t).join(', ')}` : ''} (${ctx.fmt.since(l.ts)})`,
        });
    }
    return checks;
}

function operate(action) {
    return {
        help: `${action} it (by name or id; with only one lock, left out)`,
        usage: '[lock]',
        write: true,
        run: (ctx, words) => ctx.request(PREFIX, action, lockArgs(words), { timeout: LOCK_TIMEOUT }),
        show: (ctx, r) => ctx.print(`${r.lock}: ${r.action} done${r.route ? ` (${r.route})` : ''} - ${r.state}, door ${r.door}`),
    };
}

module.exports = {
    name: 'yale',
    title: 'the Yale locks',
    order: 60,
    bridge: { prefix: PREFIX, name: 'yaletomqtt', host: 'workshop', requests: true },
    topics: [`${PREFIX}/#`],
    status,
    commands: {
        state: {
            help: 'each lock: locked or not, its door, battery, bridge',
            run: locks,
            show: (ctx, all) =>
                ctx.table(
                    [{ title: 'lock' }, { title: 'state' }, { title: 'door' }, { title: 'battery', align: 'right' }, { title: 'bridge' }, { title: 'bluetooth' }, { title: 'as of' }],
                    all.map((l) => [
                        l.name || l.id,
                        l.state === 'locked' ? ctx.level('ok', l.state) : ctx.level('warn', l.state),
                        l.door,
                        l.battery != null ? `${l.battery} %` : '-',
                        l.bridge === 'offline' ? ctx.level('bad', 'offline') : l.bridge || '-',
                        l.bluetooth === 'offline' ? ctx.level('warn', 'offline') : l.bluetooth || '-',
                        ctx.fmt.since(l.ts),
                    ])
                ),
        },
        lock: operate('lock'),
        unlock: operate('unlock'),
        log: {
            help: "Yale's activity log for the lock: who did what, and how (-n: how many, up to 50)",
            usage: '[lock] [-n N]',
            flags: { n: 'number', limit: 'number' },
            run: (ctx, words, flags) => ctx.request(PREFIX, 'log', { ...lockArgs(words), limit: Number(flags.n || flags.limit || 10) }, { timeout: 20000 }),
            show: (ctx, r) => {
                ctx.print(`${ctx.C.bold}${r.lock}${ctx.C.reset}`);
                ctx.table(
                    [{ title: 'when' }, { title: 'what' }, { title: 'by' }, { title: 'how' }],
                    r.activities.map((a) => [ctx.fmt.clock(a.ts), a.action || a.type, a.by || '', a.method || '']),
                    { indent: '  ' }
                );
            },
        },
        detail: {
            help: "the lock's raw detail from Yale (its keys redacted)",
            usage: '[lock]',
            run: (ctx, words) => ctx.request(PREFIX, 'detail', lockArgs(words), { timeout: 15000 }),
        },
        events: {
            help: 'follow what happens, live (--for <seconds>)',
            run: async (ctx) => {
                await ctx.watch([`${PREFIX}/events`], (m) => {
                    const e = m.value || {};
                    if (ctx.json) return ctx.print(JSON.stringify(e));
                    const what =
                        e.type === 'lock'
                            ? `${e.action}${e.by ? ` by ${e.by}` : ''}${e.method ? ` (${e.method})` : ''}`
                            : e.type === 'door'
                              ? `door ${e.door}`
                              : e.type === 'request'
                                ? `request ${e.ok ? 'done' : `refused: ${e.error}`}`
                                : `${e.type} ${e.state || e.bridge || e.bluetooth || ''}`;
                    ctx.print(`${ctx.fmt.clock(e.ts || m.t)}  ${e.lock || ''}  ${what}`);
                });
            },
        },
    },
};

if (require.main === module) require('./include/huustool-lib.js').standalone(module.exports);
