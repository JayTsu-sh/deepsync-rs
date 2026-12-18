import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { MigrationTask } from '../../api/tasks'
import { getListActions } from '../../shared/task-rules'
import { requestCancel, requestStart, requestPhase, useTaskRefresh } from '../taskRequests'

const task: MigrationTask = {
  id: 'scan', name: 'scan', task_type: 'scan', source_endpoint_id: 'source',
  status: 'running', config: {}, created_at: '',
}

beforeEach(() => vi.useFakeTimers())
afterEach(() => { vi.clearAllTimers(); vi.useRealTimers(); vi.unstubAllGlobals() })

describe('requestCancel completion confirmation', () => {
  it('waits for the backend to stop instead of resolving when cancellation is only accepted', async () => {
    let status: MigrationTask['status'] = 'running'
    const fetchMock = vi.fn(async (_url: RequestInfo | URL, init?: RequestInit) =>
      init?.method === 'POST' ? new Response(null, { status: 200 }) : Response.json({ ...task, status }),
    )
    vi.stubGlobal('fetch', fetchMock)
    let finished = false
    const cancellation = requestCancel(task.id).then(() => { finished = true })
    await vi.advanceTimersByTimeAsync(0)
    expect(finished).toBe(false)
    status = 'cancelled'
    await vi.advanceTimersByTimeAsync(200)
    await cancellation
    expect(finished).toBe(true)
    expect(fetchMock.mock.calls.filter(([, init]) => init?.method === 'POST')).toHaveLength(1)
    expect(fetchMock.mock.calls.every(([url]) => !String(url).includes('/executions'))).toBe(true)
  })

  it('does not poll if the cancellation request is rejected', async () => {
    const fetchMock = vi.fn().mockResolvedValue(Response.json({ error: 'Cannot cancel' }, { status: 409 }))
    vi.stubGlobal('fetch', fetchMock)
    await expect(requestCancel(task.id)).rejects.toThrow('Cannot cancel')
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('does not report success if the backend stays running', async () => {
    vi.stubGlobal('fetch', vi.fn(async (_url: RequestInfo | URL, init?: RequestInit) =>
      init?.method === 'POST' ? new Response(null, { status: 200 }) : Response.json(task),
    ))
    const assertion = expect(requestCancel(task.id)).rejects.toThrow('取消请求已发送')
    await vi.advanceTimersByTimeAsync(30_000)
    await assertion
  })
})

it.each(['completed', 'pending'])('waits for delayed start cancellation with old status %s', async status => {
  let release!: (response: Response) => void
  const start = new Promise<Response>(resolve => { release = resolve })
  vi.stubGlobal('fetch', async (url: string) => {
    if (url.endsWith('/start')) return start
    if (url.endsWith('/cancel')) return new Response(null, { status: 200 })
    return Response.json({ ...task, status })
  })
  const starting = requestStart(task.id)
  let finished = false
  const cancelling = requestCancel(task.id).finally(() => { finished = true })
  await vi.advanceTimersByTimeAsync(400)
  const premature = finished
  release(Response.json({ error: '启动已取消', code: 'task_start_cancelled' }, { status: 409 }))
  const result = Promise.all([starting, cancelling])
  await vi.advanceTimersByTimeAsync(200)
  expect(await result).toEqual([false, 'start-cancelled'])
  expect(premature).toBe(false)
})

it('confirms the new execution even if the task still shows a previous terminal result', async () => {
  let status = 'running'
  vi.stubGlobal('fetch', async (url: string) => {
    if (url.endsWith('/start')) return Response.json('new-execution')
    if (url.endsWith('/cancel')) return new Response(null, { status: 200 })
    if (url.endsWith('/executions/new-execution')) return Response.json({ id: 'new-execution', status })
    return Response.json({ ...task, status: 'completed' })
  })
  const starting = requestStart(task.id)
  let finished = false
  const cancelling = requestCancel(task.id).finally(() => { finished = true })
  await vi.advanceTimersByTimeAsync(200)
  expect(finished).toBe(false)
  status = 'cancelled'
  await vi.advanceTimersByTimeAsync(200)
  expect(await Promise.all([starting, cancelling])).toEqual([true, 'stopped'])
})

it('leaves the original preflight failure to the start caller when cancellation overlaps', async () => {
  vi.stubGlobal('fetch', async (url: string) => url.endsWith('/start')
    ? Response.json({ error: '配置错误' }, { status: 400 })
    : new Response(null, { status: 200 }))
  const starting = requestStart(task.id).catch(error => error.message)
  const cancelling = requestCancel(task.id)
  expect(await Promise.all([starting, cancelling])).toEqual(['配置错误', false])
})

it('跨页取消确认后，重读期间禁止通过旧任务状态再次取消', async () => {
  const fetchMock = vi.fn(async (_url: RequestInfo | URL, init?: RequestInit) =>
    init?.method === 'POST' ? new Response(null, { status: 200 }) : Response.json({ ...task, status: 'cancelled' }),
  )
  vi.stubGlobal('fetch', fetchMock)
  const cancellation = requestCancel(task.id)
  let release!: () => void
  const pending = new Promise<void>(resolve => { release = resolve })
  useTaskRefresh(() => pending)
  await cancellation
  try {
    for (const status of ['completed', 'running'] as const) {
      const actions = getListActions(status, 'scan', false, requestPhase(task.id))
      expect(actions.map(action => action.key)).toEqual(['detail'])
    }
    expect(await requestCancel(task.id)).toBe(false)
    expect(fetchMock.mock.calls.filter(([, init]) => init?.method === 'POST')).toHaveLength(1)
  } finally {
    release()
    await vi.advanceTimersByTimeAsync(0)
  }
  expect(requestPhase(task.id)).toBeUndefined()
})

it('keeps a busy start conflict distinct from a confirmed cancellation', async () => {
  vi.stubGlobal('fetch', async (url: string) => url.endsWith('/start')
    ? Response.json({ error: 'busy' }, { status: 409 })
    : new Response(null, { status: 200 }))
  const starting = requestStart(task.id).catch(error => error.message)
  const cancelling = requestCancel(task.id)
  expect(await Promise.all([starting, cancelling])).toEqual(['busy', false])
})

it('refreshes after an unknown start outcome before releasing the request', async () => {
  vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new Error('lost response')))
  const refresh = vi.fn(async () => {
    expect(await requestStart(task.id)).toBe(false)
  })
  await expect(requestStart(task.id, refresh)).rejects.toThrow('lost response')
  expect(refresh).toHaveBeenCalledTimes(1)
})
