import { afterEach, expect, it, vi } from 'vitest'
import { createApp, render, type App } from 'vue'
import { useTaskDetail } from '../useTaskDetail'

let app: App | undefined
const current = { id: 'scan', task_type: 'scan', source_endpoint_id: 'source', started_at: '2026-10-15T00:00:00Z' }

async function openDetail(read: () => Promise<Response>, start?: Promise<Response>) {
  vi.stubGlobal('fetch', async (url: string, options?: RequestInit) => {
    if (options?.method === 'DELETE' && url.endsWith('/tasks/scan')) {
      return Response.json({ error: '清理中断' }, { status: 502 })
    }
    if (url.endsWith('/start') && start) return start
    if (url.endsWith('/tasks/scan')) return read()
    if (url.endsWith('/executions')) return Response.json([
      { id: 'new', status: 'completed', started_at: current.started_at },
      { id: 'old', status: 'completed', started_at: '2026-09-15T00:00:00Z' },
    ])
    if (url.endsWith('/analytics')) return Response.json({ file_type_distribution: [{ ext: 'png' }] })
    return Response.json(null)
  })
  let detail!: ReturnType<typeof useTaskDetail>
  app = createApp({ setup() {
    detail = useTaskDetail('scan')
    return () => null
  } })
  app.mount(document.createElement('div'))
  await detail.fetchData()
  return detail
}

afterEach(() => {
  app?.unmount()
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

it('取消后已确认停止，后续读取错误独立显示且允许重试', async () => {
  const stopped = { ...current, status: 'cancelled' }
  const read = vi.fn().mockResolvedValueOnce(Response.json({ ...current, status: 'running' }))
    .mockResolvedValueOnce(Response.json(stopped)).mockRejectedValueOnce(Error('离线'))
    .mockResolvedValueOnce(Response.json(stopped))
  const detail = await openDetail(read)
  await expect(detail.handleCancel()).resolves.toBe(true)
  expect(detail.refreshFailed.value).toBe(true)
  await detail.reload()
  expect(detail.refreshFailed.value).toBe(false)
  expect(detail.task.value?.status).toBe('cancelled')
})

it('删除失败且重读失败时保留删除错误并提示刷新', async () => {
  const read = vi.fn().mockResolvedValueOnce(Response.json({ ...current, status: 'completed' }))
    .mockRejectedValueOnce(Error('离线'))
  const detail = await openDetail(read)
  await expect(detail.performDelete()).rejects.toThrow('清理中断')
  expect(detail.refreshFailed.value).toBe(true)
})

it('进入取消已确认状态后忽略此前发出的轮询响应', async () => {
  vi.useFakeTimers()
  let release!: (response: Response) => void
  const pending = new Promise<Response>(resolve => { release = resolve })
  const running = { ...current, status: 'running' }
  const read = vi.fn().mockResolvedValueOnce(Response.json(running)).mockReturnValueOnce(pending)
    .mockImplementation(async () => Response.json({ ...current, status: 'cancelled' }))
  const detail = await openDetail(read)
  await vi.advanceTimersByTimeAsync(3000)
  expect(read).toHaveBeenCalledTimes(2)
  await detail.handleCancel()
  expect(detail.task.value?.status).toBe('cancelled')
  release(Response.json(running))
  await vi.advanceTimersByTimeAsync(0)
  expect(detail.task.value?.status).toBe('cancelled')
})

it('删除最近执行后更早的报告不会继承任务最新分析', async () => {
  const detail = await openDetail(async () => Response.json({ ...current, status: 'completed' }))
  await vi.waitFor(() => expect(detail.report.value?.analyticsData?.file_type_distribution[0]?.ext).toBe('png'))
  await detail.performDeleteExecution('new')
  const column = detail.executionColumns.value.find(item => item.key === 'actions')!
  const buttons = column.render(detail.executions.value[0]!, 0)
  if (typeof buttons !== 'object') throw Error('缺少报告操作')
  const container = document.createElement('div')
  render(buttons, container)
  const view = Array.from(container.querySelectorAll('span')).find(item => item.textContent === '查看报告')
  view!.click()
  render(null, container)
  expect(detail.report.value?.status).toBe('completed')
  expect(detail.report.value?.analyticsData).toBeNull()
})

it('离开详情页后收到启动回执，不重读已卸载页面，也不再创建轮询', async () => {
  vi.useFakeTimers()
  let release!: (response: Response) => void
  const start = new Promise<Response>(resolve => { release = resolve })
  const read = vi.fn().mockResolvedValueOnce(Response.json({ ...current, status: 'pending' }))
    .mockImplementation(async () => Response.json({ ...current, status: 'running' }))
  const detail = await openDetail(read, start)
  const starting = detail.handleStart()
  app!.unmount()
  app = undefined
  release(Response.json('execution'))
  expect(await starting).toBe(true)
  await vi.advanceTimersByTimeAsync(6000)
  expect(read).toHaveBeenCalledTimes(1)
})
