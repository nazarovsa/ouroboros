"""Temporary QA #5513: a real Project, its real history API and trusted browser input.

Run only on the disposable Ubuntu QA runner, using the same driver on each
verified tree. Do not run against an installed application or an owner profile.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import statistics
import subprocess
import time
from contextlib import suppress
from pathlib import Path

import pytest

from tests._store_shared import seed_result
from tests.test_ui_smoke_playwright import direct_server_with_data as direct_server_with_data

ROOM, TARGET, CLEAN = 'qa5513-dense', 'qa5513-target', 'qa5513-clean'
ROOT, CHILD = 'qa5513-root', 'qa5513-burst'
MESSAGES, EVENTS, CLEAN_ROWS = 219, 6532, 121
# With twenty per page, 0..18 land last. Keep room to scroll to the
# departing line from both sides, including on a cold one-page return.
QUOTE_ROW = 8
AT = '2026-09-12T10:00:00Z'  # identical timestamps: the persisted identity/order must do the work
FRAMES = '() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done)))'
BEGINNING = 'Beginning of saved history'
GAP = 'Some saved history is not loaded. Shown messages may have gaps.'
RECENT_PAD = 'x' * 28000  # stored byte window, omitted by the history response projector
SPEECH_RUN = 'run-qa5513-speech'
SPEECH = ('QA I ', 'would', ' not', ' merge.')


def speech_fixture(path):
    from ouroboros.artifacts import store_actor_source_bytes
    from ouroboros.delegate_activity import SOURCE_CATEGORY, _source_id
    from tests.test_delegated_activity_speech import K1, _stream

    events = _stream(1, SPEECH, K1, complete=False)
    originals = {}
    refs = []
    # The later recovery source contains the whole read but its two projected
    # rows name only 1–2 and 4. The original middle observation stays its own.
    for indices in ((3,), (1, 2, 3, 4)):
        data = ''.join(json.dumps({**events[i - 1], 'task_id': CHILD, 'run_id': SPEECH_RUN}, ensure_ascii=False) + '\n'
                       for i in indices).encode()
        ref = store_actor_source_bytes(path, CHILD, category=SOURCE_CATEGORY,
                                       source_id=_source_id(SPEECH_RUN, indices[0], indices[-1]), data=data, extension='jsonl')
        originals[ref['sha256']] = list(indices)
        refs.append({key: ref[key] for key in ('kind', 'root', 'path', 'size', 'sha256')})
    middle, recovery = refs
    records = {}
    for position, first, last, ref in ((5600, 3, 3, middle), (3200, 1, 2, recovery), (900, 4, 4, recovery)):
        text = ''.join(SPEECH[first - 1:last])
        part = {'kind':'message', 'actor':'claude/a01', 'text':text, 'seq':first, 'last_seq':last,
                'speech':{'key':K1, 'op':'fragment'}, 'delta':True, 'fragments':last - first + 1}
        if last > first:
            part['cuts'] = [[last, len(SPEECH[first - 1])]]
        records[position] = {'v':1, 'task_id':CHILD, 'run_id':SPEECH_RUN,
                             'after_seq':first-1, 'through_seq':last, 'parts':[part],
                             'source':{'kind':'run_events', 'read_through':last,
                                       'events':last-first+1, 'ref':ref}}
    return records, originals


def seed(path):
    from ouroboros.chat_chain import format_address, row_address
    from ouroboros.chat_references import reference_from_row
    from ouroboros.dialogue_store import append
    from ouroboros.projects_registry import create_project

    room = create_project(path, ROOM, name='Dense history QA', origin='owner_ui')['chat_id']
    dest = create_project(path, TARGET, name='Quoted destination QA', origin='owner_ui')['chat_id']
    clean = create_project(path, CLEAN, name='Clean history edge QA', origin='owner_ui')['chat_id']
    target = {'ts': AT, 'chat_id': dest, 'direction': 'in', 'text': 'QA exact destination',
              'client_message_id': 'qa5513-target'}
    append(path, 'chat', target, feed=True, emit_live=False)
    for n in range(CLEAN_ROWS):
        pad = {'_qa_stored_padding': RECENT_PAD} if n >= CLEAN_ROWS-20 else {}
        append(path, 'chat', {'ts': AT, 'chat_id': clean, 'direction': 'in',
                              'client_message_id': f'qa5513-clean-{n:03d}',
                              'text': f'Clean edge row {n:03d}\n\n' + 'A synthetic reading passage. ' * 8, **pad},
               feed=True, emit_live=False)

    raw = {'chat': [], 'progress': []}

    def store(stream, group, n, **body):
        row = {'ts': AT, 'chat_id': room, **body}
        receipt = append(path, stream, row, feed=(stream == 'chat'), emit_live=False)
        raw[stream].append({'seq': receipt.seq, 'bytes': receipt.length, 'group': group, 'n': n})

    for n in range(MESSAGES):
        quote = {'reply_to': reference_from_row(target)} if n == QUOTE_ROW else {}
        pad = {'_qa_stored_padding': RECENT_PAD} if n >= MESSAGES-20 else {}
        store('chat', 'message', n, direction='in', client_message_id=f'qa5513-h-{n:03d}',
              text=f'qa-human-{n:03d}\n\n' + 'A synthetic reading passage. ' * 8, **quote, **pad)

    lineage = {'parent_task_id': ROOT, 'root_task_id': ROOT, 'subagent_task_id': CHILD,
               'delegation_role': 'subagent', 'subagent_role': 'Synthetic child'}
    for task, fields in ((ROOT, {}), (CHILD, lineage)):
        seed_result(path, task, {'task_id': task, 'chat_id': room, 'project_id': ROOM,
                                 'status': 'completed', 'task_attempt': 1, 'title': 'Dense fixture work', **fields})
    for n in range(20):
        store('progress', 'before', n, task_id=ROOT, narration=True, content=f'QA root before the burst {n:02d}')
    speech, originals = speech_fixture(path)
    for n in range(EVENTS):
        store('progress', 'child', n, task_id=CHILD, task_attempt=1, subagent_event='progress',
              narration=True, content=f'qa-child-{n:04d} ' + 'Synthetic work. ' * 145, **lineage)
        if n in speech:
            store('progress', 'speech', n, task_id=CHILD, task_attempt=1, subagent_event='progress',
                  narration=False, content='QA synthetic delegated speech', delegated_activity=speech[n], **lineage)
    # The uncapped newest reader scans 1000 rows or 512 KiB even after meeting
    # its count quota. Put that work in 20 newer counted root rows: now the
    # contiguous 6532 uncounted child rows really belong to the OLDER journey.
    for n in range(20):
        store('progress', 'tail', n, task_id=ROOT, narration=True,
              content=f'QA recent root narration {n:02d}', _qa_stored_padding=RECENT_PAD)
    store('progress', 'end', 0, task_id=CHILD, task_attempt=1, subagent_event='completed',
          narration=True, content='QA helper finished', status='completed',
          result='QA exact child result', **lineage)
    return room, clean, format_address(row_address(target)), raw, originals


# Quotas enter only when starting a new cursor chain. Do not mock the endpoint,
# replace the cursor, delay the renderer, or switch off focus/selection restore.
OBSERVE = r'''({rooms, childIds}) => {
    const originalFetch = window.fetch.bind(window), send = WebSocket.prototype.send;
    const q = window.qa5513 = {reads: [], gesture: 0, phase: null, errors: [], inputs: {}, sends: 0};
    const burst = /^qa-child-(\d{4})\b/;
    const lateQuarter = Object.keys(childIds).length / 4;
    const denseFeed = '#pchat-qa5513-dense-messages', childTimeline = 'chat-live-timeline-qa5513-burst';
    let watched = null, nextKey = 0;
    performance.setResourceTimingBufferSize(1024);
    const historyId = n => n?.dataset?.historyId || n?.dataset?.sourceHistoryId;
    const mark = n => n?.matches?.('.chat-live-line:not([hidden])')
        && burst.exec(n.querySelector(':scope > .chat-live-line-body')?.textContent || '');
    const childExpanded = n => {
        const card = n?.parentElement;
        return card?.dataset.expanded === '1' && card.dataset.mapPlace === 'plate'
            && card.closest(denseFeed) && !card.closest('[hidden]');
    };
    // The production keyed renderer mounts new lines with insertBefore or
    // appendChild. Stamp BEFORE the native write, not in a later observer
    // microtask (which can make a key issued after replay look concurrent).
    for (const method of ['insertBefore', 'appendChild']) {
        const write = Node.prototype[method];
        Node.prototype[method] = function(node, ...args) {
            const r = watched;
            if (!r || this.id !== childTimeline || node.parentNode === this || !childExpanded(this)) {
                return write.call(this, node, ...args);
            }
            const match = mark(node), id = historyId(node);
            const at = performance.now(), result = write.call(this, node, ...args);
            if (match && node.parentNode === this && node.isConnected) {
                const n = Number(match[1]);
                r.drawn.push([n, id, historyId(node.previousElementSibling), historyId(node.nextElementSibling)]);
                if (r.burstIds.get(id) === n) r.rowsChangedAt = at;
            }
            return result;
        };
    }
    // The same HTML path counted by chat_history_perf.test.js. The wrapper is
    // detached; count just synthetic child row parses, including rebuilds of
    // previously read rows. No injected sleeps or retained HTML in this hook.
    const html = Object.getOwnPropertyDescriptor(Element.prototype, 'innerHTML');
    Object.defineProperty(Element.prototype, 'innerHTML', {...html, set(value) {
        if (watched && typeof value === 'string' && value.startsWith('<div') && value.slice(0, 500).includes('data-live-line-key')) {
            const id = /data-(?:source-)?history-id="(progress:\d+)"/.exec(value.slice(0, 1000))?.[1];
            if (id && Object.hasOwn(childIds, id)) watched.childParses++;
        }
        html.set.call(this, value);
    }});
    const signal = info => {
        if (q.key) return null; // Never attribute a queued key to the wrong response.
        const token = String(++nextKey);
        q.key = token;
        return window.qa5513Key({...info, token}).catch(e => q.errors.push(String(e)))
            .finally(() => { q.key = null; });
    };
    const Socket = window.WebSocket;
    window.WebSocket = class extends Socket {
        constructor(...args) {
            super(...args);
            if (this.url.startsWith(`ws://${location.host}/`) || this.url.startsWith(`wss://${location.host}/`)) {
                this.addEventListener('open', () => { q.socketReady = true; });
            }
        }
    };
    Socket.prototype.send = function(data) {
        try { if (JSON.parse(data).type === 'chat') q.sends++; } catch (_) {}
        return send.call(this, data);
    };
    window.fetch = async (input, init) => {
        const url = new URL(typeof input === 'string' ? input : input.url, location.href);
        const room = rooms[url.searchParams.get('chat_id')];
        if (url.pathname !== '/api/chat/history' || !room) return originalFetch(input, init);
        const p = url.searchParams, cursor = p.get('cursor'), around = p.get('around');
        if (!cursor && !around) { p.set('n_human', '20'); p.set('n_progress', '20'); input = url.href; }
        const row = {room, cursor, around, mode:p.get('mode'), url:url.href, g:q.gesture,
                     index:q.reads.length, at:performance.now(), quotas:[p.get('n_human'), p.get('n_progress')]};
        q.reads.push(row);
        const phase = room === 'dense' && row.mode === 'older' && q.phase?.g === row.g ? q.phase : null;
        const resp = await originalFetch(input, init);
        row.status = resp.status;
        // A separate between-portions proof. Only one continuation is held,
        // before response.json(), after a burst was painted in this gesture.
        // No renderer or timed application is delayed by the key probe.
        if (phase?.previous?.continues && phase.previous.next === row.cursor && !q.didBetween && resp.ok) {
            q.didBetween = true;
            await phase.previous.frame;
            await phase.previous.command;
            row.betweenHold = performance.now();
            await signal({kind:'between', index:row.index, first:phase.previous.index, g:row.g});
            row.betweenRelease = performance.now();
        }
        const json = resp.json.bind(resp);
        resp.json = async () => {
            row.parseStart = performance.now();
            const body = await json();
            const messages = body?.messages || [];
            if (phase) {
                // Progress stays in stored order within this fixed-time burst.
                const rows = messages.flatMap(m => {
                    const match = burst.exec(m.text || '');
                    return match ? [[m.history_id, Number(match[1])]] : [];
                });
                if (rows.length) {
                    row.burstIds = new Map(rows);
                    row.burstLow = rows[0][1];
                    row.burstHigh = rows.at(-1)[1];
                    const target = row.burstHigh < lateQuarter
                        || [6531, 4899, 3266, 1633, 0].some(n => n >= row.burstLow && n <= row.burstHigh);
                    const ordinal = q.burstPortions = (q.burstPortions || 0) + 1;
                    row.sampled = target || ordinal % 4 === 0;
                    row.expandedAtParse = Boolean(childExpanded(document.getElementById(childTimeline) || {}));
                    row.drawn = [];
                    row.childParses = 0;
                    watched = row;
                }
            }
            row.parsed = performance.now();
            let afterFrame;
            const frame = new Promise(resolve => { afterFrame = resolve; });
            if (phase && row.burstLow != null) {
                const command = row.sampled ? signal({kind:'burst', index:row.index, g:row.g}) : null;
                row.dispatched = Boolean(command);
                phase.previous = {index:row.index, frame, command, next:body.next_cursor, continues:body.continues_page === true};
            }
            requestAnimationFrame(() => {
                row.firstFrame = performance.now();
                if (watched === row) watched = null;
                afterFrame();
            });
            row.body = body;
            return body;
        };
        return resp;
    };
    document.addEventListener('input', e => {
        if (!q.key || !e.isTrusted) return;
        const k = q.key;
        if (q.inputs[k]) { q.errors.push('more than one input event for key ' + k); return; }
        const n = e.target;
        const input = q.inputs[k] = {at:performance.now(), data:e.data, id:n.id, value:n.value,
            focused:n===document.activeElement, start:n.selectionStart, end:n.selectionEnd};
        requestAnimationFrame(() => { input.frame = performance.now(); });
    }, true);
    q.summarize = () => q.reads.map(({body, url, burstIds, ...r}) => {
        const timing = performance.getEntriesByName(url).find(t => t.startTime >= r.at - 1);
        return {...r, decodedBytes:timing?.decodedBodySize ?? null, hasMore:body?.has_more,
            continues:body?.continues_page, handle:body?.page_cursor, next:body?.next_cursor,
            coverage:body?.coverage, gaps:body?.window?.truncated_by, rowCount:body?.messages?.length,
            speech:(body?.messages || []).flatMap(m => m.delegated_activity?.run_id === 'run-qa5513-speech'
                ? m.delegated_activity.parts.map(p => p.seq) : []),
            recentTail:(body?.messages || []).flatMap(m => {
                const mark = /^QA recent root narration (\d+)/.exec(m.text || '');
                return mark ? [Number(mark[1])] : [];
            }),
            fixture:(body?.messages || []).flatMap(m => {
                const child = burst.exec(m.text || '');
                const chat = /^qa5513-h-(\d+)$/.exec(m.client_message_id || '');
                return child || chat ? [[child ? 'progress' : 'chat', Number((child || chat)[1]), m.history_id,
                         m.history_position?.source, m.history_position?.offset, m.task_id, m.parent_task_id]] : [];
            })};
    });
    q.childLines = timeline => {
        if (!childExpanded(timeline) || !timeline.getClientRects().length) return null;
        return Array.from(timeline.children).flatMap(node => {
            const match = mark(node);
            return match ? [[Number(match[1]), historyId(node), node.dataset.liveLineKey]] : [];
        });
    };
    q.childStamps = feed => Array.from(feed.querySelectorAll('[data-history-id], [data-source-history-id]'))
        .filter(node => Object.hasOwn(childIds, historyId(node))).length;
    q.passage = (row, band) => {
        const body = row.querySelector(':scope > .message');
        const words = (body?.innerText || '').trim().replace(/\s+/g, ' ');
        const tree = body && document.createTreeWalker(body, NodeFilter.SHOW_TEXT);
        for (let text = tree?.nextNode(); text; text = tree.nextNode()) {
            const token = /^qa-human-\d{3}\b/.exec(text.data);
            if (!token) continue;
            const range = document.createRange();
            range.setStart(text, 0); range.setEnd(text, token[0].length);
            const mark = range.getBoundingClientRect();
            return {words, visible:mark.width > 0 && mark.height > 0 && mark.top >= band.top && mark.bottom <= band.bottom};
        }
        return {words, visible:false};
    };
}'''


def feed(room):
    return f'#pchat-{room}-messages'


def row(room, client):
    return f'{feed(room)} .chat-bubble[data-client-message-id="{client}"]'


async def settled(page, room):
    await page.wait_for_function('''s => {
        const root = document.querySelector(s);
        return root?.querySelector('.chat-load-older') && !root.querySelector('.chat-load-older button')?.disabled;
    }''', arg=feed(room))
    await page.evaluate(FRAMES)


class InputProbe:
    """Calibrate an independent monotonic clock; use neither JS event.timeStamp nor a wall-clock SLA."""

    def __init__(self, page, facts, check):
        self.page, self.facts, self.check = page, facts, check
        self.commands = facts['keys'] = []
        self.prefix, self.suffix = 'Start', ' end of draft'
        self.typed = ''
        self.lock = asyncio.Lock()
        self.offsets = {}

    @property
    def expected(self):
        return self.prefix + self.typed + self.suffix

    async def attach(self):
        # Callbacks have to run while the page might be synchronously applying
        # history; the driver and browser renderer are separate processes.
        await self.page.expose_binding('qa5513Key', self.drive)

    async def start(self):
        editor = self.page.locator(f'#pchat-{ROOM}-input')
        await editor.focus()
        await self.page.keyboard.type(self.expected)
        await editor.evaluate('(n, at) => n.setSelectionRange(at, at)', len(self.prefix))

    async def calibrate(self, gesture):
        # Use the tightest bracket of several measurements, then conservatively
        # require the whole mapped interval to be inside the overlap window.
        brackets = []
        for _ in range(3):
            a = time.perf_counter() * 1000
            now = await self.page.evaluate('() => performance.now()')
            b = time.perf_counter() * 1000
            brackets.append((b-a, now-b, now-a))
        width, lo, hi = min(brackets)
        self.offsets[gesture] = (lo, hi)
        self.facts.setdefault('clock_bracket_width_ms', {})[gesture] = width

    async def drive(self, _source, signal):
        async with self.lock:
            command = {**signal, 'key': 'q'}
            self.commands.append(command)
            lo, hi = self.offsets[signal['g']]
            # Bracket the actual request written toward Playwright's driver,
            # rather than the Python intention before an awaited API call.
            impl = self.page._impl_obj
            transport = impl._connection._transport
            send = transport.send

            def timed_send(message):
                if message.get('guid') != impl._guid or message.get('method') != 'keyboardPress' or message.get('params', {}).get('key') != 'q':
                    return send(message)
                before = time.perf_counter() * 1000
                result = send(message)
                command['issued_ms'] = [before + lo, time.perf_counter() * 1000 + hi]
                return result

            transport.send = timed_send
            try:
                await self.page.keyboard.press('q')
            finally:
                transport.send = send
            self.typed += 'q'
            expected = [self.expected, len(self.prefix + self.typed)]
            from playwright.async_api import TimeoutError

            with suppress(TimeoutError):
                await self.page.wait_for_function('token => qa5513.inputs[token]?.frame != null',
                                                  arg=command['token'], timeout=15000)
            data = await self.page.evaluate('token => qa5513.inputs[token] || null', command['token'])
            command['input'] = data
            self.check(bool(data and data['id'] == f'pchat-{ROOM}-input' and data['data'] == 'q'
                            and data['focused'] and [data['value'], data['start']] == expected
                            and data['end'] == expected[1] and 'frame' in data),
                       f'exact trusted {signal["kind"]} input and frame #{command["token"]}')

    async def settled_editor(self, editor, gesture):
        state = await editor.evaluate('n => [n === document.activeElement, n.value, n.selectionStart, n.selectionEnd]')
        at = len(self.prefix + self.typed)
        self.facts.setdefault('settled_editor', {})[gesture] = state
        self.check(state == [True, self.expected, at, at], f'gesture {gesture}: exact settled editor focus, draft and caret')

    def record(self, reads, chunked):
        by_index = {r['index']: r for r in reads}
        for sample in self.commands:
            r = by_index[sample['index']]
            d = sample.get('input') or {}
            if sample['kind'] == 'burst':
                sample['range'] = [r['burstLow'], r['burstHigh']]
            if 'issued_ms' not in sample:
                self.check(False, f'key #{sample["token"]}: no outbound keyboardPress witness')
                continue
            lo, hi = sample['issued_ms']
            for field, name in (('at', 'key_to_input_ms'), ('frame', 'key_to_frame_ms')):
                if field in d:
                    sample[name] = [d[field] - hi, d[field] - lo]
            if sample['kind'] == 'burst':
                sample['witness'] = bool(r['expandedAtParse'] and 'firstFrame' in r and 'rowsChangedAt' in r
                                         and 'frame' in d and r['parsed'] <= lo <= hi < r['rowsChangedAt'] <= r['firstFrame']
                                         and r['rowsChangedAt'] <= d['at'] <= d['frame'])
            else:
                first = by_index[sample['first']]
                sample['witness'] = bool(first['g'] == r['g'] and first.get('next') == r.get('cursor')
                                         and 'rowsChangedAt' in first and first['rowsChangedAt'] <= first['firstFrame']
                                         and 'frame' in d and first['firstFrame'] <= r['betweenHold'] <= lo
                                         and hi <= d['at'] <= d['frame'] < r['parseStart'])
        for kind in ('burst', 'between'):
            samples = [k for k in self.commands if k['kind'] == kind and k.get('witness')]
            self.facts[kind] = len(samples)
            if kind == 'burst' or chunked:
                self.check(bool(samples), f'independent {kind} input witness (absence is not a latency pass)')
            for field in ('key_to_input_ms', 'key_to_frame_ms'):
                bounds = [k[field] for k in samples]
                self.facts[f'{kind}_{field}_median_upper'] = statistics.median(v[1] for v in bounds) if bounds else None
                self.facts[f'{kind}_{field}_max_upper'] = max((v[1] for v in bounds), default=None)
        attempted = [k['range'] for k in self.commands if k['kind'] == 'burst']
        self.facts['burst_attempted_child_ranges'] = attempted
        if chunked:
            self.check(any(k.get('witness') and k['range'][1] < EVENTS // 4
                           for k in self.commands if k['kind'] == 'burst'),
                       'independent trusted key overlapped a late (older quarter) burst application')


SNAPSHOT = r'''root => {
    const band = qa5513.band(root), note = root.querySelector('.chat-load-older-note');
    const gap = root.querySelector('.chat-history-gap'), button = root.querySelector('.chat-load-older-btn');
    const selector = '.chat-bubble[data-client-message-id^="qa5513-h-"]';
    const human = Array.from(root.querySelectorAll(selector), n => {
        const {words, visible} = qa5513.passage(n, band);
        return [Number(n.dataset.clientMessageId.slice(-3)), n.dataset.historyId, visible, words];
    });
    const cards = [...root.querySelectorAll('.chat-live-card[data-task-id^="qa5513-"]')];
    const lineDuplicates = cards.flatMap(c => {
        const keys = [...c.querySelectorAll(':scope > [data-live-timeline] [data-live-line-key]')]
            .map(n => n.dataset.liveLineKey).filter(Boolean);
        const unique = new Set();
        return keys.filter(k => unique.has(k) || (unique.add(k), false));
    });
    return {human, note:[note,gap].filter(n => n && !n.hidden).map(n => n.textContent).join(' '),
        older:Boolean(button && !button.hidden && !button.disabled),
        cards:cards.map(n => n.dataset.taskId), lineDuplicates};
}'''


async def sweep(page, seen, check):
    """Visit the newly mounted lines in viewport before another user gesture can evict them."""
    loc = page.locator(feed(ROOM))
    state = await loc.evaluate(SNAPSHOT)
    ordered = [p[0] for p in state['human']]
    check(ordered == sorted(set(ordered)), 'mounted conversation order and uniqueness')
    check(len(state['cards']) == len(set(state['cards'])), 'task card identity occurs once')
    check(not state['lineDuplicates'], 'mixed task card timeline does not repeat a displayed line key')
    check(not (state['older'] and BEGINNING in state['note']), 'Beginning is never beside active Load more')
    def credit(snapshot):
        for n, ident, in_view, words in snapshot['human']:
            expected = f'qa-human-{n:03d} ' + ('A synthetic reading passage. ' * 8).strip()
            if in_view and words == expected:
                seen.setdefault(n, set()).add(ident)
            elif in_view:
                check(False, f'visible row {n} did not show its own seeded words: {words[:100]}')

    credit(state)
    pending = [n for n in ordered if n not in seen]
    if pending:
        top = await loc.evaluate('n => n.scrollTop')
        for n in pending:
            if n in seen:
                continue
            selector = row(ROOM, f'qa5513-h-{n:03d}')
            present = page.locator(selector)
            if not await present.count():
                continue  # loss remains absent from the aggregate viewport witness
            await move_to(page, ROOM, present)
            credit(await loc.evaluate(SNAPSHOT))
        await loc.evaluate('(n, v) => { n.scrollTop=v; }', top)
        await page.evaluate(FRAMES)
    return await loc.evaluate(SNAPSHOT)


async def move_to(page, room, target):
    await target.evaluate('''(n, s) => {const f=document.querySelector(s), r=f.getBoundingClientRect();
        f.scrollTop += n.getBoundingClientRect().top - r.top - Math.min(145, r.height/3); }''', feed(room))
    await page.evaluate(FRAMES)


def chain_facts(reads, raw, check, chunked):
    dense = [r for r in reads if r['room'] == 'dense' and r.get('status') == 200 and r.get('handle')]
    by_cursor = {r['cursor']: r for r in reversed(dense) if r['mode'] == 'older'}
    # Anchor to the initial browser request whose continuation was actually used.
    start = next((r for r in dense if r['cursor'] is None and r['around'] is None and r.get('next') in by_cursor), None)
    assert start is not None, 'no canonical newest-to-older trajectory'
    assert start['quotas'] == ['20', '20']
    chain, cursors = [start], set()
    while chain[-1].get('hasMore'):
        token = chain[-1].get('next')
        if token in cursors or token not in by_cursor:
            break
        cursors.add(token)
        chain.append(by_cursor[token])
    check(chain[-1].get('hasMore') is False, 'ordinary older trajectory reached the end of its cursor chain')
    identities = {'chat': {}, 'progress': {}}
    expected = {stream: {r['n']: r for r in stream_rows if r['group'] in {'message', 'child'}}
                for stream, stream_rows in raw.items()}
    facts = {'reads': len(chain)-1, 'newest_rows': start['rowCount'], 'newest_child': 0, 'older': []}
    for r in chain:
        local = {'chat': [], 'progress': []}
        summary = {}
        for stream, n, identity, source, seq, task, parent in r['fixture']:
            stored = expected[stream].get(n)
            check(bool(stored and seq == stored['seq'] and source == stream and identity == f'{source}:{seq}'),
                  f'{stream} row {n}: exact persisted identity on wire')
            if stream == 'progress':
                check(task == CHILD and parent == ROOT, f'child #{n} kept lineage on wire')
            local[stream].append(n)
            identities[stream][n] = identity
        for stream, nums in local.items():
            # The streams are separately ordered with equal timestamps. A
            # lawful replay of the same identity across requests isn't a new row.
            check(nums == sorted(set(nums)), f'{stream}: within-portion duplicate/reorder {r["index"]}')
            span = (r.get('coverage') or {}).get('spans', {}).get(stream)
            if not span or not isinstance(span.get('from'), int) or not isinstance(span.get('to'), int):
                check(r is start or not chunked, f'older #{r["index"]} missing {stream} physical span')
                continue
            # Count only seeded rows of the relevant room in the delivered
            # pre-projection coordinate range; physical gaps/other rooms are
            # not bytes selected for this room. Receipts include newline bytes.
            selected = [s for s in raw[stream] if span['from'] <= s['seq'] < span['to']]
            total = sum(s['bytes'] for s in selected)
            whole_crossing = selected[0]['bytes'] if selected else 0  # reverse traversal
            summary[stream] = {'rows': len(selected), 'bytes': total, 'whole_crossing_bytes': whole_crossing,
                               'from': span['from'], 'to': span['to'], 'gaps': span['gaps']}
            if r is not start and chunked:
                check(len(selected) <= 200 and (total <= 524288 or total-whole_crossing < 524288),
                      f'{stream}: older portion {r["index"]} outside stored-row/soft-byte cap')
        if r is start:
            facts['newest_child'] = len(local['progress'])
            facts['newest_seeded_rows'] = {'chat':local['chat'], 'child':local['progress'], 'tail':r['recentTail']}
            check(not local['progress'], '6532-row burst must be older, not included in recent replay')
            check(local['chat'] == list(range(MESSAGES-20, MESSAGES)), 'byte-padded newest room started with exactly 20 chat rows')
        else:
            facts['older'].append({'g':r['g'], 'child_rows':len(local['progress']), 'chat_rows':len(local['chat']),
                                   'decoded_http_bytes':r['decodedBytes'], 'spans':summary})
    max_child = max((r['child_rows'] for r in facts['older']), default=0)
    facts['max_older_child'] = max_child
    if not chunked:
        check(max_child == EVENTS, 'uncapped control exercised the entire burst in one older HTTP response')
    for stream, witnesses in identities.items():
        missing = set(expected[stream]) - set(witnesses)
        facts[stream] = {'unique':len(witnesses), 'missing':len(missing), 'first_missing':sorted(missing)[:20]}
        check(not missing and witnesses.keys() == expected[stream].keys(), f'{stream}: incomplete wire census')
    facts['speech_by_portion'] = [r['speech'] for r in chain if r['speech']]
    if chunked:
        check(facts['speech_by_portion'] == [[3], [1], [4]], 'speech landed as middle, prefix and suffix in distinct older portions')
    return facts, identities['chat']


async def position(page, target, room=ROOM, *, quote=False):
    if not await target.count():
        return None
    return await target.evaluate('''(n,[s, quote]) => {
        const root = document.querySelector(s), band = qa5513.band(root);
        const {words, visible} = qa5513.passage(n, band);
        const out = {id:n.dataset.historyId, address:n.dataset.rowAddress,
            offset:n.getBoundingClientRect().top-root.getBoundingClientRect().top, words, visible};
        if (quote) {
            const door = n.querySelector('.chat-quote-main'), b = door?.getBoundingClientRect();
            if (b && b.width && b.height) {
                const x = b.left + b.width/2, y = b.top + b.height/2;
                if (y >= band.top && y <= band.bottom && door.contains(document.elementFromPoint(x,y))) out.click = [x,y];
            }
        }
        return out;
    }''', [feed(room), quote])


def same_place(a, b):
    return bool(a and b and a['visible'] and b['visible'] and a.get('id') and a.get('address')
                and a['id'] == b.get('id') and a['address'] == b.get('address') and a['words'] == b['words']
                and abs(a['offset']-b['offset']) <= 8)


async def opening(page, room):
    item = page.locator(f'.nav-project-row[data-project-id="{room}"]')
    await item.wait_for(state='attached')
    menu = page.locator('#page-chat [data-mobile-nav-toggle]')
    if await menu.is_visible() and not await page.locator('#primary-sidebar').evaluate("n => n.classList.contains('open')"):
        await menu.click()
    await item.click()
    await page.locator(feed(room)).wait_for()
    await settled(page, room)


async def open_child(page):
    # Use the same painted map/list and its own Details doors as
    # tests/_task_map_shared.py (its helper is synchronous).
    scope = page.locator(feed(ROOM))
    root = scope.locator(f'.chat-live-card[data-task-id="{ROOT}"]')
    child = scope.locator(f'.chat-live-card.subagent[data-task-id="{CHILD}"][data-map-place="plate"]')
    if await root.get_attribute('data-expanded') != '1':
        await root.locator(':scope > [data-live-summary-button] [data-live-disclosure]').click()
    await page.evaluate(FRAMES)
    if not await child.is_visible():
        tree = scope.locator(f'.task-map[data-map-for="{ROOT}"]')
        row = tree.locator(f'.task-map-row[data-member="{CHILD}"]:visible')
        if await row.count():
            await row.click()
        else:
            team = scope.locator(f'[data-team="{ROOT}"]:visible')
            if await team.get_attribute('aria-expanded') != 'true':
                await team.click()
            listbox = tree.locator('.task-map-roster:visible')
            await listbox.wait_for()
            wide = listbox.locator('[data-all]:visible')
            if await wide.count():
                await wide.click()
            await listbox.locator(f'.task-map-member[data-member="{CHILD}"]').click()
    await child.wait_for()
    if await child.get_attribute('data-expanded') != '1':
        await child.locator(':scope > [data-live-summary-button] [data-live-disclosure]').click()
    await child.locator(':scope > [data-live-timeline]').wait_for()
    return child


def read_child_lines(lines, expected, check, at):
    order = [n for n, _, _ in lines]
    keys = [key for _, _, key in lines]
    check(order == sorted(set(order)) and None not in keys and len(set(keys)) == len(keys),
          f'{at}: visible child timeline order/unique marker and live line key')
    wrong = [(n, ident) for n, ident, _ in lines if expected.get(n) != ident]
    check(not wrong, f'{at}: visible child markers carry their own persisted IDs: {wrong[:3]}')
    return order


async def wait_place(page, target, before):
    from playwright.async_api import TimeoutError

    with suppress(TimeoutError):
        await page.wait_for_function('''([s,id,y]) => {
            const root=document.querySelector(s), n=root?.querySelector(`[data-history-id="${id}"]`);
            return n && Math.abs(n.getBoundingClientRect().top-root.getBoundingClientRect().top-y) <= 8;
        }''', arg=[feed(ROOM), before['id'], before['offset']], timeout=5500)
    return await position(page, target)


async def dense_journey(page, target_address, raw, originals, out, facts, check):
    target = page.locator(row(ROOM, f'qa5513-h-{QUOTE_ROW:03d}'))
    edit = page.locator(f'#pchat-{ROOM}-input')
    loc = page.locator(feed(ROOM))
    older = loc.locator('.chat-load-older-btn')
    chunked = facts['composition'] in {'server', 'both'}
    probe = InputProbe(page, facts, check)
    await probe.attach()
    await opening(page, ROOM)
    await page.locator(row(ROOM, f'qa5513-h-{MESSAGES-1:03d}')).wait_for()
    child = await open_child(page)
    child_timeline = child.locator(':scope > [data-live-timeline]')
    await probe.start()

    seen, delivered = {}, set()
    presses = facts['presses'] = []
    child_dom = facts['child_dom'] = {'complete':None, 'retired':None}
    speech_checked = False
    child_ids = {r['n']: f"progress:{r['seq']}" for r in raw['progress'] if r['group'] == 'child'}
    before = await sweep(page, seen, check)
    for g in range(1, 81):
        if not await older.is_visible():
            break
        assert await older.is_enabled() and await older.inner_text() == 'Load more history', before['note']
        offscreen = False
        if child_dom['complete'] and child_dom['retired'] is None:
            # Leave the dense card to read newly loaded older conversation;
            # use a subsequent ordinary older page (not ↓) to exercise pruning.
            anchor = min(p[0] for p in before['human'])
            await move_to(page, ROOM, page.locator(row(ROOM, f'qa5513-h-{anchor:03d}')))
            offscreen = await loc.evaluate('''f => {
                const card = f.querySelector('.chat-live-card[data-task-id="qa5513-root"]');
                if (!card) return true;
                const view = f.getBoundingClientRect(), box = card.getBoundingClientRect();
                return box.bottom <= view.top || box.top >= view.bottom;
            }''')
        await probe.calibrate(g)
        # Real control and handler, deliberately no pointer focus transfer to the
        # button for simultaneous typing. No refocus or caret resets after setup.
        await older.evaluate('''(b, g) => {
            const q=qa5513; q.gesture=g; q.phase={g}; b.click();
        }''', g)
        await page.wait_for_function('g => qa5513.reads.some(r => r.g === g && r.mode === "older" && r.body)', arg=g)
        await settled(page, ROOM)
        await page.wait_for_function('''g => qa5513.reads.filter(r => r.g === g && r.mode === 'older')
            .every(r => r.firstFrame != null)''', arg=g)
        await page.wait_for_function('() => !qa5513.key')
        delivered.update(await page.evaluate('g => qa5513.reads.filter(r => r.g === g && r.burstIds).flatMap(r => [...r.burstIds.values()])', g))
        lines = await child_timeline.evaluate('tl => qa5513.childLines(tl)') if await child_timeline.count() else None
        order = read_child_lines(lines or [], child_ids, check, f'gesture {g}')
        if child_dom['complete'] is None:
            check(order == sorted(delivered), f'gesture {g}: expanded timeline retains the exact ordered delivered prefix/suffix')
            if (len(delivered) == EVENTS and order == list(range(EVENTS))
                    and all(child_ids.get(n) == ident for n, ident, _ in lines)):
                child_dom['complete'] = {'g':g, 'count':len(lines), 'lines':lines}
        elif child_dom['retired'] is None:
            stamped = await loc.evaluate('f => qa5513.childStamps(f)')
            if not stamped:
                child_dom['retired'] = {'g':g, 'offscreen_before_press':offscreen, 'remaining_stamps':stamped}
                check(offscreen, 'the dense child group was outside the viewport when it was released')
            else:
                check(order == list(range(EVENTS)) and stamped == EVENTS, f'gesture {g}: no partial retirement of the dense child group')
        current = await sweep(page, seen, check)
        await probe.settled_editor(edit, g)
        # A progress-only request may be necessary, but under S a single press
        # must continue to an older conversation row (or acknowledge the end).
        previous_rows = {p[0] for p in before['human']}
        current_rows = {p[0] for p in current['human']}
        gain = sorted(current_rows - previous_rows)
        requests = await page.evaluate('g => qa5513.reads.filter(r => r.g === g && r.mode === "older").length', g)
        presses.append({'g': g, 'older_requests': requests, 'chat_gain': gain, 'mounted': sorted(current_rows),
                        'note':current['note'], 'root_and_child_mounted':ROOT in current['cards'] and CHILD in current['cards']})
        if chunked:
            check(any(n < min(previous_rows, default=MESSAGES) for n in gain) or not current['older'],
                  f'gesture {g} returned without older conversation, despite more history')
        if chunked and not speech_checked and await page.evaluate('''() => new Set(qa5513.reads.flatMap(r =>
                (r.body?.messages || []).flatMap(m => m.delegated_activity?.run_id === 'run-qa5513-speech'
                    ? [m.delegated_activity.parts[0].seq] : []))).size === 3'''):
            speech_checked = True
            await read_speech(page, child_timeline, edit, probe, originals, out, facts, check)
        before = current
    else:
        check(False, 'ordinary older trajectory still open after 80 gestures')
    # Freeze the ordinary journey before navigation/repair can mask dropped rows.
    reads = await page.evaluate('() => qa5513.summarize()')
    # Per-write identities and neighbors are recorded separately from the
    # ordered expanded snapshot: cumulative insertions don't prove retention.
    burst_reads = [r for r in reads if 'burstLow' in r]
    child_nums = {ident:n for n, ident in child_ids.items()}
    for r in burst_reads:
        stamped = [p[0] for p in r['drawn']]
        wrong = [(n, ident, prev, nxt) for n, ident, prev, nxt in r['drawn']
                 if child_ids.get(n) != ident or not child_nums.get(prev, -1) < n < child_nums.get(nxt, EVENTS)]
        check(len(stamped) == len(set(stamped)) and not wrong,
              f'portion {r["index"]}: child line duplicated, misidentified or outside its immediate neighbors {wrong[:3]}')
    child_dom.update(burst_portions=len(burst_reads), expanded_portions=sum(r['expandedAtParse'] for r in burst_reads),
                     html_parses=sum(r['childParses'] for r in burst_reads),
                     expanded_mutating_portions=sum('rowsChangedAt' in r for r in burst_reads))
    check(child_dom['complete'] is not None, 'no single expanded snapshot contained all 6532 exact child lines')
    check(child_dom['retired'] is not None, 'ordinary reading never released the offscreen dense child group')
    check(child_dom['expanded_mutating_portions'] > (1 if chunked else 0) and child_dom['html_parses'] >= EVENTS,
          'measure actual incremental markup work on the expanded child (several physical applications when chunked)')
    probe.record(reads, chunked)
    facts['wire'], ids = chain_facts(reads, raw, check, chunked)
    if chunked:
        check(speech_checked, 'no expanded speech check with all three retained projections')
    check(any(p['root_and_child_mounted'] for p in presses), 'dense journey must exercise real mixed root/child cards')
    facts['viewport'] = {'unique':len(seen), 'missing':sorted(set(range(MESSAGES))-set(seen)), 'final':before}
    check(seen.keys() == set(range(MESSAGES)), 'not every fixture conversation row reached the actual viewport')
    check(all(values == {ids.get(n)} and ids.get(n) for n, values in seen.items()), 'viewport used the exact wire row identities')
    if before['human']:
        present = {p[0] for p in before['human']}
        check(BEGINNING not in before['note'] or present == set(range(MESSAGES)),
              'Beginning falsely claims complete delivery after a hole in mounted conversation')
        if present != set(range(MESSAGES)):
            check(GAP in before['note'], 'an incomplete mounted conversation after page release must say there are gaps')
        else:
            check(BEGINNING in before['note'] and not before['older'], 'all delivered history shows Beginning without Load more')
    if chunked:
        check(any(p['older_requests'] > 1 for p in presses), 'no gesture exercised continuation across physical portions')
    check(await page.evaluate('() => qa5513.errors') == [], 'unsettled browser input instrumentation')
    check(await edit.input_value() == probe.expected, 'entire unsent draft survived older replay')
    await page.screenshot(path=str(out/'01-older.png'), animations='disabled')

    assert QUOTE_ROW in seen and await target.count() == 1, 'the final archived quote row was not shown and retained'
    # Initial recency can hold the very newest separately. Prove a real hole
    # with an intermediary row that was in-view, not just a "latest not found".
    released = sorted(n for n in range(QUOTE_ROW+1, MESSAGES-20) if n in seen and n not in {p[0] for p in before['human']})
    facts['viewport']['released_intermediate'] = released
    check(bool(released), 'navigation must exercise real eviction (excluding retained newest rows)')
    await move_to(page, ROOM, target)
    # Scroll a little more without moving focus. Check that the actual reading
    # line moved before drawing a conclusion about preservation of its offset.
    a = await position(page, target)
    await page.locator(feed(ROOM)).evaluate('n => { n.scrollTop += 38; }')
    await page.evaluate(FRAMES)
    read = await position(page, target)
    check(a and read and abs(a['offset']-read['offset']) >= 15 and read['visible'], 'reader actually moved archived quote line')
    assert read and read['id'] and read['address']
    await opening(page, TARGET)
    await opening(page, ROOM)
    sidebar = await wait_place(page, target, read)
    facts['sidebar'] = {'before':read, 'after':sidebar}
    check(same_place(read, sidebar), 'sidebar switch restored the archived reading line and offset')
    check(await edit.input_value() == probe.expected, 'unsent draft survived sidebar switch')
    await page.screenshot(path=str(out/'02-sidebar.png'), animations='disabled')

    # Click the quote without Playwright scrolling the chosen line elsewhere
    # first. Capture the offset actually used, not an earlier screenshot.
    departure = await position(page, target, quote=True)
    assert departure and departure['visible'] and departure.get('click'), 'quote not in reading viewport'
    await page.mouse.click(*departure['click'])
    landed = page.locator(f'{feed(TARGET)} .is-quote-target')
    await landed.wait_for()
    check(await landed.get_attribute('data-row-address') == target_address, 'quote opened the exact addressed row in the other room')
    await page.locator('[data-page-return] [data-shell-back]:visible').click()
    await target.wait_for()
    await settled(page, ROOM)
    back = await wait_place(page, target, departure)
    facts['back'] = {'before':departure, 'after':back}
    check(same_place(departure, back), 'cross-room quote Back restored the line from the actual click offset')
    check(await edit.input_value() == probe.expected, 'unsent draft survived Back')
    check(await page.evaluate('() => qa5513.sends') == 0, 'no draft was sent')
    await page.screenshot(path=str(out/'03-back.png'), animations='disabled')
    await post_eviction_back(page, target, out, facts, check)


async def read_speech(page, timeline, editor, probe, originals, out, facts, check):
    # This untimed inspection witnesses the live card and actual download
    # service after the three bodies passed through the real older endpoint.
    visible = timeline.locator(f':scope > .chat-live-line[data-run-id="{SPEECH_RUN}"]:visible')
    words = await visible.locator('.chat-delegated-message').all_text_contents()
    facts['speech'] = {'visible_words':words, 'downloads':{}}
    check([' '.join(t.split()) for t in words] == [''.join(SPEECH)],
          'one reconstructed utterance with no missing or repeated fragment')
    if await visible.count() != 1:
        check(False, 'speech remained split or was lost before it could be opened')
        return
    loc = page.locator(feed(ROOM))
    at = await loc.evaluate('n => n.scrollTop')
    child_scroll = await timeline.evaluate('n => n.scrollTop')
    toggle = visible.locator('[data-live-line-toggle]')
    await toggle.click()
    await visible.evaluate("line => line.scrollIntoView({block:'center'})")
    await page.evaluate(FRAMES)
    await page.screenshot(path=str(out/'00-split-speech.png'), animations='disabled')
    found = facts['speech']['downloads']
    for link in await visible.locator('.chat-delegated-sources a.chat-delegated-source').all():
        async with page.expect_download() as event:
            await link.click()
        download = await event.value
        data = Path(await download.path()).read_bytes()
        digest = hashlib.sha256(data).hexdigest()
        check(digest not in found, 'a retained speech source appears once')
        found[digest] = [json.loads(row)['seq'] for row in data.splitlines()]
    check(found == originals, 'expanded speech linked and downloaded both exact retained originals')
    await toggle.click()
    # The user switched from typing to a Details gesture; this is not part of a
    # latency sample. Restore our reading/typing setup before another probe.
    await editor.evaluate('''(n, at) => { n.focus({preventScroll:true}); n.setSelectionRange(at, at); }''', len(probe.prefix + probe.typed))
    await timeline.evaluate('(n, y) => { n.scrollTop=y; }', child_scroll)
    await loc.evaluate('(n, y) => { n.scrollTop=y; }', at)
    await page.evaluate(FRAMES)


async def post_eviction_back(page, target, out, facts, check):
    # Room-work Back is the path whose contract includes a physical reread.
    # The shell Back above preserves whole rooms, and question Back does not
    # promise to reconstruct a page. Use the real work row, then ↓ to release
    # the source page before pressing this one Back to reading control.
    room = page.locator(f'#panel-pchat-{ROOM}')
    await target.evaluate('''(n, sel) => {
        const f = document.querySelector(sel);
        f.scrollTop += n.getBoundingClientRect().top - qa5513.band(f).top - 6;
    }''', feed(ROOM))
    await page.evaluate(FRAMES)
    trigger = page.locator('#project-panel .rw-trigger:not([hidden]):visible')
    controlled = await trigger.get_attribute('aria-controls')
    assert controlled and await trigger.count() == 1, 'dense room has no unique active work trigger'
    await trigger.click()
    work = page.locator(f'[id="{controlled}"][role="dialog"]:visible').locator(f'.rw-row[data-id="{ROOT}"] .rw-main')
    await work.wait_for()
    at = await position(page, target)
    assert at and at.get('id') and at.get('address') and at['visible']
    old = await page.evaluate('''id => qa5513.reads.find(r => r.mode === 'older'
        && r.body?.messages?.some(m => m.history_id === id))?.body.page_cursor || null''', at['id'])
    assert old, 'no ordinary archive page carried the departed row'
    await work.click()
    button = room.locator('.rw-back')
    await button.wait_for()
    since = await page.evaluate('() => qa5513.reads.length')
    await room.locator('.chat-scroll-bottom-btn:visible').click()
    await page.wait_for_function('''([n,last]) => qa5513.reads.slice(n).some(r => r.room === 'dense'
        && !r.cursor && !r.around && r.status === 200 && r.firstFrame != null
        && r.body?.messages?.some(m => m.client_message_id === last))''', arg=[since, f'qa5513-h-{MESSAGES-1:03d}'])
    await settled(page, ROOM)
    evicted = await target.count() == 0
    facts['evicted_back'] = {'before':at, 'target_absent_before_back':evicted}
    if not evicted:
        check(False, 'departed row never left the DOM; no archived Back evidence')
        return
    n = await page.evaluate('() => qa5513.reads.length')
    await button.click()
    after = await wait_place(page, target, at)
    pages = await page.evaluate('''([n,id,cursor]) => qa5513.reads.slice(n).filter(r => r.room === 'dense' && r.mode === 'page').map(r => ({
        origin_cursor:r.cursor === cursor && r.body?.page_cursor === cursor,
        restores:r.body?.messages?.some(m => m.history_id === id) === true,
        status:r.status,
    }))''', [n, at['id'], old])
    exact = 'Returned to where you were reading.'
    await room.locator('.rw-sr[role="status"]', has_text=exact).wait_for(state='attached', timeout=6000)
    facts['evicted_back'].update(after=after, page_reads=pages, exact_status=exact)
    check(same_place(at, after) and any(r['status'] == 200 and r['origin_cursor'] and r['restores'] for r in pages),
          'Back reread the exact original archive page and returned the departed row to its old position')
    await page.screenshot(path=str(out/'03b-evicted-back.png'), animations='disabled')


async def wheel(page, room, target, *, near):
    loc = page.locator(feed(room))
    if not near:
        await loc.evaluate('n => {n.scrollTop=0.08*(n.scrollHeight-n.clientHeight);}')
    else:
        await target.evaluate('''(n,s) => {const f=document.querySelector(s), r=f.getBoundingClientRect();
            f.scrollTop += n.getBoundingClientRect().bottom - r.bottom + 30;
        }''', feed(room))
    await page.evaluate(FRAMES)
    point = await loc.evaluate(r'''root => {
        const q=qa5513, all=root.querySelectorAll, rect=root.getBoundingClientRect();
        const fact={scans:0, query_ms:0, start:root.scrollTop, read0:q.reads.length,
                    mounted:all.call(root,'[data-history-id]').length};
        const owned=Object.hasOwn(root,'querySelectorAll');
        root.querySelectorAll=function(s){
            const began=performance.now(), value=all.call(this,s);
            if (s==='[data-history-id]' && /historyIslandAtEdge/.test(new Error().stack||'')) {
                fact.scans++; fact.query_ms += performance.now()-began;
            }
            return value;
        };
        q.wheelEnd=() => {
            if (owned) root.querySelectorAll=all; else delete root.querySelectorAll;
            return {...fact, delta:root.scrollTop-fact.start, reads:q.reads.length-fact.read0};
        };
        return [rect.left+8, rect.top+rect.height/2];
    }''')
    await page.mouse.move(*point)
    began = time.perf_counter()
    try:
        await page.mouse.wheel(0, 36)
        if near:
            await page.wait_for_function('() => qa5513.reads.some(r => r.room === "clean" && r.mode === "page" && r.body)')
        await page.evaluate(FRAMES)
    finally:
        data = await page.evaluate('() => qa5513.wheelEnd()')
    data['driver_turn_ms'] = (time.perf_counter()-began)*1000
    return data


async def clean_journey(page, out, facts, check):
    locator = page.locator(feed(CLEAN))
    older = locator.locator('.chat-load-older-btn')
    await opening(page, CLEAN)
    await page.locator(row(CLEAN, f'qa5513-clean-{CLEAN_ROWS-1:03d}')).wait_for()

    async def rows():
        return await locator.evaluate('''f => [...f.querySelectorAll('.chat-bubble[data-client-message-id^="qa5513-clean-"]')]
            .map(n => [Number(n.dataset.clientMessageId.slice(-3)),n.dataset.historyId])''')

    known = dict(await rows())
    for _ in range(5):
        n = await page.evaluate('() => qa5513.reads.length')
        assert await older.inner_text() == 'Load more history'
        await older.click()
        await page.wait_for_function('n => qa5513.reads.slice(n).some(r => r.mode === "older" && r.body)', arg=n)
        await settled(page, CLEAN)
        known.update(await rows())
    current = dict(await rows())
    edge = min(current)
    while edge + 1 in current:
        edge += 1
    # Don't count the separately retained newest page as the active archive edge.
    evicted = edge+1
    assert evicted in known and evicted not in current and current[edge], 'no verified newer hole in clean archive'
    boundary = page.locator(row(CLEAN, f'qa5513-clean-{edge:03d}'))
    interior = await wheel(page, CLEAN, boundary, near=False)
    facts['wheel'] = {'interior':interior, 'older_side':edge, 'evicted':evicted}
    check(interior['scans'] > 0 and interior['reads'] == 0 and interior['delta'] > 0,
          'interior trusted wheel used the newer-edge lookup without reading history')
    if facts['composition'] in {'web','both'}:
        check(interior['scans'] == 1, 'C uses exactly one feed-wide scan during interior wheel edge lookup')
    elif facts['composition'] == 'base':
        check(interior['scans'] > 1, 'baseline wheel exercised the old repeated feed-wide lookup')
    positive = await wheel(page, CLEAN, boundary, near=True)
    await settled(page, CLEAN)
    restored = await rows()
    facts['wheel']['edge'] = positive
    check(positive['reads'] > 0 and positive['scans'] > 0 and dict(restored).get(evicted) == known[evicted]
          and [n for n,_ in restored] == sorted({n for n,_ in restored}),
          'wheel at the true archive edge fetched and restored the nearest missing newer row, in order')
    await page.screenshot(path=str(out/'04-wheel.png'), animations='disabled')


async def run_browser(url, args, out, facts, check):
    from playwright.async_api import async_playwright

    cid, clean, target, raw, originals = args
    origin = url.rstrip('/') + '/'
    async with async_playwright() as pw:
        browser = await getattr(pw, facts['engine']).launch(headless=True)
        try:
            ctx = await browser.new_context(viewport={'width':1280, 'height':850}, locale='en-US',
                                            service_workers='block', reduced_motion='reduce')

            async def network(route):
                if route.request.url.startswith(origin):
                    await route.continue_()
                else:
                    await route.abort()

            await ctx.route('**/*', network)
            config = {'rooms': {str(cid): 'dense', str(clean): 'clean'},
                      'childIds': {f"progress:{r['seq']}": r['n'] for r in raw['progress'] if r['group'] == 'child'}}
            await ctx.add_init_script(f'({OBSERVE})({json.dumps(config)})')
            for label, journey in (
                ('dense', lambda p: dense_journey(p, target, raw, originals, out, facts, check)),
                ('clean', lambda p: clean_journey(p, out, facts, check)),
            ):
                page = await ctx.new_page()
                page.set_default_timeout(65_000)
                page.on('pageerror', lambda e: facts['page_errors'].append(str(e)[:500]))
                try:
                    await page.goto(url, wait_until='domcontentloaded')
                    await page.wait_for_function("() => qa5513.socketReady === true")
                    if label == 'dense':
                        await page.evaluate('''async () => {
                            const {readBand} = await import('/static/modules/project_read_state.js');
                            qa5513.band = f => readBand(f, f.closest('.project-panel').querySelector('.project-panel-bar'),
                                f.closest('.chat-instance-panel').querySelector('.chat-input-area'));
                        }''')
                    await journey(page)
                except Exception as exc:
                    facts['failures'].append(f'{label}: {type(exc).__name__}: {exc}'[:1600])
                    with suppress(Exception):
                        await page.screenshot(path=str(out/f'{label}-failure.png'), timeout=5000, animations='disabled')
                finally:
                    with suppress(Exception):
                        # Keep IDs in census evidence but only hashes of opaque cursors.
                        full = await page.evaluate('() => qa5513.summarize()')
                        facts[f'{label}_reads'] = [{k:hashlib.sha256(v.encode()).hexdigest()
                                                  if k in {'handle','cursor','next'} and v else v
                                                  for k,v in r.items() if k not in {'fixture','url','drawn'}} for r in full]
            check(not facts['page_errors'], 'browser reported uncaught errors')
        finally:
            await browser.close()


@pytest.mark.ui_browser
def test_qahistory5513(request, tmp_path):
    assert os.environ.get('OUROBOROS_TEST_TEMP_ROOT'), 'QA requires the safe_test boundary'
    assert os.environ.get('OUROBOROS_RUN_UI_SMOKE') == '1'
    label, engine = os.environ['QA5513_LABEL'], os.environ['QA5513_ENGINE']
    assert label in {'base','web','server','both'} and engine in {'chromium','webkit'}
    out = Path(os.environ['QA5513_OUT']).resolve()
    out.mkdir(parents=True, exist_ok=True)
    facts = {'composition':label, 'engine':engine, 'human_rows':MESSAGES, 'child_events':EVENTS,
             'quota':[20,20], 'gesture_driver':'programmatic older button, trusted browser keyboard/wheel',
             'failures':[], 'page_errors':[], 'outcome':'incomplete',
             'timing_basis':'Playwright outbound keyboardPress write bracketed on renderer clock, not OS input-enqueue time'}

    def check(state, description):
        if not state:
            facts['failures'].append(description)

    try:
        fixture = request.getfixturevalue('direct_server_with_data')
        candidate = fixture['candidate']
        facts['candidate_head'] = candidate.state.head.decode('ascii').strip()
        facts['candidate_identity'] = fixture['candidate_identity']
        facts['candidate_tree'] = subprocess.check_output(['git','write-tree'], cwd=fixture['repo_dir'], text=True).strip()
        assert facts['candidate_head'] == os.environ['QA5513_EXPECT_COMMIT'], 'fixture served the wrong commit'
        assert facts['candidate_tree'] == os.environ['QA5513_EXPECT_TREE'], 'fixture staged tree differs from audited product'
        fixture['stop_server']()
        args = seed(fixture['data_dir'])
        fixture['start_server']()
        asyncio.run(run_browser(fixture['url'], args, out, facts, check))
        assert not facts['failures'], facts['failures'][:50]
        facts['outcome'] = 'pass'
    except BaseException as exc:
        facts['outcome'] = 'fail'
        facts['error'] = f'{type(exc).__name__}: {exc}'[:2500]
        raise
    finally:
        (out/'result.json').write_text(json.dumps(facts, indent=2)+'\n', encoding='utf-8')
