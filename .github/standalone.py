"""Build the S-only comparison in the base worktree's index. No production imports.

C is the Web change and J the joint snapshot. Preserve the base's original
per-id history lookup, with S's mixed-card eligibility, and the base's own
status painting. Test changes depending on C's index run only on J.
"""
import subprocess as sp
import sys


def git(*argv, data=None):
    return sp.check_output(['git', *argv], input=data)


base, web, joint = sys.argv[1:]
chat, pager = 'web/modules/chat.js', 'web/modules/chat_history.js'
perf = 'web/tests/chat_history_perf.test.js'
renderer = 'web/modules/chat_render_batch.js'
timeline_test = 'web/tests/history_timeline_dom.test.js'
assert git('write-tree') == git('rev-parse', base + '^{tree}')
patch = git('diff', '--full-index', '--binary', web, joint, '--', '.',
            *(':(exclude)' + p for p in (chat, pager, perf, renderer, timeline_test)))
git('apply', '--cached', '--3way', '-', data=patch)


def get(ref, name):
    return git('show', ref + ':' + name).decode()


def put(name, text):
    oid = git('hash-object', '-w', '--stdin', data=text.encode()).decode().strip()
    git('update-index', '--cacheinfo', '100644', oid, name)


def replace(text, old, new):
    assert text.count(old) == 1, old[:100]
    return text.replace(old, new)


def fragment(text, start, stop):
    at = text.index(start)
    return text[at:text.index(stop, at)]


# C delays pinning until after the final room status update. S alone uses the base layout batch.
def unbatch(text):
    return replace(replace(text, ', measureTimelinePin = measure', ''), 'measureTimelinePin(() =>', 'measure(() =>')


assert unbatch(get(web, renderer)) == get(base, renderer)
put(renderer, unbatch(get(joint, renderer)))

# Reapply each S-only chat hunk to the pre-batching code. A contextual
# conflict in an unrelated line or a changed call contract fails this build.
old, new, text = (get(r, chat) for r in (web, joint, base))
for first, last in [('    function isHistoryPageProtected(', '    // One retirement path'),
                    ('        releasePage: descriptor =>', '        // Rows stored since')]:
    updated = '    const protectedRows =' if first.startswith('    function') else '        releasePages: descriptors =>'
    before = fragment(old, first, last)
    body = fragment(new, updated, last)
    if updated.endswith('descriptors =>'):
        # C5 moved the geometry transaction into releaseHistoryIds. Base still wraps the call.
        before = replace(before, '            releaseHistoryIds(ids);',
                         '            withStableViewport(() => releaseHistoryIds(ids));')
        body = replace(body, '            releaseHistoryIds(ids);',
                       '            if (ids.size) withStableViewport(() => releaseHistoryIds(ids));')
    text = replace(text, before, body)
for a, b in [('import { createHistoryReveal }', 'import { createHistoryReveal, protectedHistoryRows }'),
             ('applyPage: (messages, descriptor) =>', 'applyPage: (messages, descriptor, ids) =>'),
             ('            applyHistoryMessages(messages, { ...descriptor, archived: !isRecent });', '            const landing = applyHistoryMessages(messages, { ...descriptor, archived: !isRecent });'),
             ('pageHistoryIds.set(descriptor.id, new Set(messages.flatMap(historyRowIds)));', 'pageHistoryIds.set(descriptor.id, ids);'),
             ('isPageProtected: isHistoryPageProtected, mountedIds:', 'isPageProtected: (_, ids, sample) => [...(sample.ids ??= protectedRows())].some(id => ids.has(id)),\n        mountedIds:'),
             ('historyPager, showLatest, search: replies.search, surfaceRow: taskMaps.surface,', 'historyReveal, showLatest, search: replies.search,')]:
    assert b.removeprefix('            const ').split('\n')[0] in new
    text = replace(text, a, b)
text = replace(text, '        },\n        releasePages: descriptors =>', '            return landing;\n        },\n        releasePages: descriptors =>')
for start, end in [('    let _historyAppending = false;', '    // During a page replay'),
                   ('            insertTimelineNode(messagesDiv, node, typing, replaySelection, options.predecessor);', '            noteBubbleKeys(node);'),
                   ('    function applyHistoryMessages(', '        _historyReplayActive = true;'),
                   ('                        applySuggestedName(msg, taskId);', '                        if (msg.review_overrides)'),
                   ('                const dirty = ', '                if (reportActivity &&'),
                   ('            _historyAppending = false;', '            cardEvidence.replayed();'),
                   ('        preview.placed(sourceRows);', '    async function syncHistory('),
                   ('        const { byId, due, held } = classifyHistoryStamps(', '        const affected = new Set();')]:
    text = replace(text, fragment(old, start, end), fragment(new, start, end))
edge = fragment(text, '        else if (direction > 0 && snapshot.canNewer)', '\n        }')
text = replace(text, edge, '''        else if (direction > 0 && snapshot.canNewer) {
            const [ids, contiguous] = historyPager.newerEdgeIds();
            if (historyIslandAtEdge(messagesDiv, ids, historyNodes, contiguous)) void historyPager.edge('newer');''')
put(chat, text)

text = get(base, pager)
updated = get(joint, pager)
start = '/** A span keeps its byte coordinates'
text = text[:text.index(start)] + updated[updated.index(start):]
text = replace(text, 'historyIslandAtEdge(feed, ids, historyNodes)', 'historyIslandAtEdge(feed, ids, historyNodes, contiguous = ids)')
text = replace(text, 'every(node => ids.has(node.dataset.historyId))', 'every(node => contiguous.has(node.dataset.historyId))')
extra = fragment(updated, '    // A collapsed card may not have mounted', '    if (!roots.size) return false;')
text = replace(text, '    const unambiguous = roots.length', extra.replace('roots.add(card)', 'roots.push(card)') + '    const unambiguous = roots.length')
put(pager, text)
print(git('write-tree').decode().strip())
