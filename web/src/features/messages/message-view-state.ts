import type { Item } from '../../api/contracts'

const emptyFilters = { subject: '', id: '', state: '', from: '', to: '' }
const redriveLimit = 100
type Filters = typeof emptyFilters
export type MessageReference = Pick<Item, 'messageId' | 'deliveryId'> & { focusHistory?: boolean }

export type RedriveResult = {
  sourceDeliveryId: string
  status: 'created' | 'existing' | 'missing' | 'not_dead_lettered'
  removed: boolean
  removedNow?: boolean
  messageId?: string
  deliveryId?: string
}

type Dialog =
  | { kind: 'message'; item: MessageReference }
  | { kind: 'redrive'; ids: string[] }

type MessageViewState = {
  draft: Filters
  applied: Filters
  advanced: boolean
  cursors: string[]
  follow: boolean
  marked: ReadonlySet<string>
  dialog?: Dialog
  filterError: string
  selectionError: string
  redriveResults: RedriveResult[]
}

type MessageViewAction =
  | { type: 'editFilter'; key: keyof Filters; value: string }
  | { type: 'applyFilters' }
  | { type: 'clearFilters' }
  | { type: 'showState'; state: 'scheduled' | 'ordering_blocked' }
  | { type: 'toggleDates' }
  | { type: 'changePage'; cursors: string[] }
  | { type: 'setFollow'; follow: boolean }
  | { type: 'showMessage'; item: MessageReference }
  | { type: 'confirmRedrive'; ids: string[] }
  | { type: 'closeDialog' }
  | { type: 'toggleSelection'; ids: string[]; checked: boolean }
  | { type: 'clearSelection' }
  | { type: 'finishRedrive'; results: RedriveResult[] }

export function createMessageViewState(): MessageViewState {
  return {
    draft: emptyFilters, applied: emptyFilters, advanced: false, cursors: [],
    follow: true, marked: new Set(), filterError: '', selectionError: '', redriveResults: [],
  }
}

export function messageViewReducer(state: MessageViewState, action: MessageViewAction): MessageViewState {
  switch (action.type) {
    case 'editFilter':
      return { ...state, draft: { ...state.draft, [action.key]: action.value } }
    case 'applyFilters':
    case 'clearFilters':
    case 'showState': {
      const draft = action.type === 'showState' ? { ...emptyFilters, state: action.state }
        : action.type === 'clearFilters' ? emptyFilters : state.draft
      if (draft.from && draft.to && new Date(draft.from) > new Date(draft.to)) {
        return { ...state, filterError: 'The start of the date range must be before its end.' }
      }
      return {
        ...state, draft, applied: { ...draft, subject: draft.subject.trim() },
        cursors: [], marked: new Set(), filterError: '', selectionError: '',
      }
    }
    case 'toggleDates':
      return { ...state, advanced: !state.advanced }
    case 'changePage':
      return { ...state, cursors: action.cursors }
    case 'setFollow':
      return { ...state, follow: action.follow }
    case 'showMessage':
      return { ...state, dialog: { kind: 'message', item: action.item } }
    case 'confirmRedrive':
      return { ...state, dialog: { kind: 'redrive', ids: action.ids } }
    case 'closeDialog':
      return { ...state, dialog: undefined }
    case 'toggleSelection': {
      const marked = new Set(state.marked)
      for (const id of action.ids) {
        if (action.checked) marked.add(id)
        else marked.delete(id)
      }
      if (marked.size > redriveLimit) {
        return { ...state, selectionError: 'Select up to 100 dead letters per redrive.' }
      }
      return { ...state, marked, selectionError: '' }
    }
    case 'clearSelection':
      return { ...state, marked: new Set(), selectionError: '' }
    case 'finishRedrive': {
      const submitted = new Set(action.results.map(result => result.sourceDeliveryId))
      return {
        ...state, dialog: undefined, selectionError: '', redriveResults: action.results,
        marked: new Set([...state.marked].filter(id => !submitted.has(id))),
      }
    }
  }
}

export function followsFirstPage(state: MessageViewState): boolean {
  return state.follow && !state.cursors.length && !state.dialog && !state.marked.size
}

export function summarizeRedrive(results: RedriveResult[]) {
  const created = results.filter(result => result.status === 'created').length
  const existing = results.filter(result => result.status === 'existing').length
  const removed = results.filter(result => result.removedNow).length
  const skipped = results.filter(result => result.status === 'missing' || result.status === 'not_dead_lettered')
  return {
    notice: [
      created > 0 && `${created} redriven.`,
      existing > 0 && `${existing} already redriven.`,
      removed > 0 && `${removed} originals removed.`,
    ].filter(Boolean).join(' '),
    issues: skipped.length ? `Skipped ${skipped.length}: ${skipped.map(result =>
      `#${result.sourceDeliveryId} (${result.status === 'missing' ? 'missing' : 'no longer a dead letter'})`).join(', ')}.` : '',
    receipts: results.filter((result): result is RedriveResult & { messageId: string; deliveryId: string } =>
      Boolean(result.messageId && result.deliveryId)),
  }
}
