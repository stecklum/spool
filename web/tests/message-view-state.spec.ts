import { expect, test } from '@playwright/test'
import {
  createMessageViewState, followsFirstPage, messageViewReducer, summarizeRedrive, type RedriveResult,
} from '../src/features/messages/message-view-state'

type Action = Parameters<typeof messageViewReducer>[1]

function after(...actions: Action[]) {
  return actions.reduce(messageViewReducer, createMessageViewState())
}

test('only applying valid message filters resets pagination and selection', () => {
  const draft = after(
    { type: 'changePage', cursors: ['200'] },
    { type: 'toggleSelection', ids: ['120'], checked: true },
    { type: 'editFilter', key: 'subject', value: '  orders.  ' },
    { type: 'editFilter', key: 'from', value: '2026-12-08T11:00' },
    { type: 'editFilter', key: 'to', value: '2026-12-08T10:00' },
  )
  expect(draft.applied.subject).toBe('')
  const invalid = messageViewReducer(draft, { type: 'applyFilters' })
  expect(invalid.filterError).toContain('date range')
  expect(invalid.cursors).toEqual(['200'])
  expect([...invalid.marked]).toEqual(['120'])
  expect(invalid.applied).toEqual(draft.applied)

  const corrected = messageViewReducer(invalid, { type: 'editFilter', key: 'to', value: '2026-12-08T12:00' })
  const applied = messageViewReducer(corrected, { type: 'applyFilters' })
  expect(applied.draft.subject).toBe('  orders.  ')
  expect(applied.applied).toMatchObject({ subject: 'orders.', to: '2026-12-08T12:00' })
  expect(applied.cursors).toEqual([])
  expect(applied.marked.size).toBe(0)
  expect(applied.filterError).toBe('')

  const cleared = messageViewReducer(applied, { type: 'clearFilters' })
  expect(cleared.applied).toEqual(createMessageViewState().applied)
  expect(cleared.draft).toEqual(createMessageViewState().draft)
})

test('live refresh waits for the first page without a dialog or selection', () => {
  const initial = createMessageViewState()
  expect(followsFirstPage(initial)).toBe(true)
  for (const [pause, resume] of [
    [{ type: 'changePage', cursors: ['200'] }, { type: 'changePage', cursors: [] }],
    [{ type: 'showMessage', item: { messageId: '4' } }, { type: 'closeDialog' }],
    [{ type: 'confirmRedrive', ids: ['4'] }, { type: 'closeDialog' }],
    [{ type: 'toggleSelection', ids: ['4'], checked: true }, { type: 'clearSelection' }],
    [{ type: 'setFollow', follow: false }, { type: 'setFollow', follow: true }],
  ] satisfies [Action, Action][]) {
    const paused = messageViewReducer(initial, pause)
    expect(followsFirstPage(paused)).toBe(false)
    expect(followsFirstPage(messageViewReducer(paused, resume))).toBe(true)
  }
})

test('redrive keeps the cross-page selection bounded and preserves partial results', () => {
  const firstPage = Array.from({ length: 99 }, (_, index) => String(index + 1))
  const selected = after(
    { type: 'toggleSelection', ids: firstPage, checked: true },
    { type: 'changePage', cursors: ['1'] },
    { type: 'toggleSelection', ids: ['100'], checked: true },
  )
  const overLimit = messageViewReducer(selected, { type: 'toggleSelection', ids: ['101'], checked: true })
  expect([...overLimit.marked]).toEqual([...firstPage, '100'])
  expect(overLimit.selectionError).toContain('100 dead letters')

  const results: RedriveResult[] = [
    { sourceDeliveryId: '1', status: 'created', removed: true, removedNow: true, messageId: '201', deliveryId: '301' },
    { sourceDeliveryId: '2', status: 'existing', removed: true, messageId: '202', deliveryId: '302' },
    { sourceDeliveryId: '3', status: 'missing', removed: false },
    { sourceDeliveryId: '4', status: 'not_dead_lettered', removed: false },
  ]
  const confirming = messageViewReducer(overLimit, { type: 'confirmRedrive', ids: results.map(row => row.sourceDeliveryId) })
  const finished = messageViewReducer(confirming, { type: 'finishRedrive', results })
  expect(finished.dialog).toBeUndefined()
  expect(finished.selectionError).toBe('')
  expect(finished.cursors).toEqual(['1'])
  expect([...finished.marked]).toEqual([...firstPage.slice(4), '100'])
  expect(summarizeRedrive(finished.redriveResults)).toEqual({
    notice: '1 redriven. 1 already redriven. 1 originals removed.',
    issues: 'Skipped 2: #3 (missing), #4 (no longer a dead letter).',
    receipts: results.slice(0, 2),
  })
})
