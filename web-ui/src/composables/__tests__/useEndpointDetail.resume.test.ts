import { afterEach, describe, expect, it, vi } from 'vitest'
import { effectScope } from 'vue'
import type { MigrationTask } from '../../api/tasks'

vi.mock('../../api/endpoints', () => ({ getEndpoint: vi.fn(), testConnection: vi.fn() }))
vi.mock('../../api/tasks', () => ({
  createTask: vi.fn(), startTask: vi.fn(), deleteTask: vi.fn(), getTask: vi.fn(), cancelTask: vi.fn(),
  listTasks: vi.fn(), listExecutions: vi.fn(), getTaskProgress: vi.fn(),
}))
vi.mock('../../api/paths', () => ({ createPath: vi.fn(), listPaths: vi.fn() }))
vi.mock('../../api/analytics', () => ({ getTaskAnalytics: vi.fn() }))
import { getEndpoint } from '../../api/endpoints'
import { getTaskAnalytics } from '../../api/analytics'
import { getTask, startTask, createTask, deleteTask, listTasks, listExecutions } from '../../api/tasks'
import { listPaths } from '../../api/paths'
import { useEndpointDetail } from '../useEndpointDetail'
import { requestStart } from '../taskRequests'

const scopes: ReturnType<typeof effectScope>[] = []
afterEach(() => { scopes.splice(0).forEach(s => s.stop()); vi.resetAllMocks() })

describe('endpoint resumable scan', () => {
  it.each(['cancelled', 'failed', 'completed', 'deleting'] as const)('retains scan identity and stored results for %s', async status => {
    const task: MigrationTask = {
      id: 'scan-keep', name: 'scan', task_type: 'scan', status, source_endpoint_id: 'source',
      config: {}, created_at: '2026-11-01T00:00:00Z',
    }
    vi.mocked(getEndpoint).mockResolvedValue({ id: 'source', name: 'source', config: { type: 'local', path: '/data' } } as any)
    vi.mocked(listTasks).mockResolvedValue([task])
    vi.mocked(startTask).mockResolvedValue('execution')
    vi.mocked(listExecutions).mockResolvedValue([])
    vi.mocked(listPaths).mockResolvedValue([{ id: 'path', endpoint_id: 'source', sub_path: '/', created_at: '' }])
    const scope = effectScope(); scopes.push(scope)
    const detail = scope.run(() => useEndpointDetail('source'))!
    await detail.fetchData()
    await detail.handleScan()
    if (status === 'deleting') expect(startTask).not.toHaveBeenCalled()
    else expect(startTask).toHaveBeenCalledWith('scan-keep')
    expect(deleteTask).not.toHaveBeenCalled()
    expect(createTask).not.toHaveBeenCalled()
  })
})

it('其他任务结束不会覆盖端点正在加载的首次扫描状态', async () => {
  let finish!: (execution: string) => void
  vi.mocked(startTask).mockReturnValueOnce(new Promise(resolve => { finish = resolve }))
  const starting = requestStart('other')
  const scope = effectScope(); scopes.push(scope)
  const detail = scope.run(() => useEndpointDetail('source'))!
  let release!: (tasks: MigrationTask[]) => void
  vi.mocked(listTasks)
    .mockReturnValueOnce(new Promise(resolve => { release = resolve }))
    .mockRejectedValueOnce(new Error('不应重复加载'))
  const loading = detail.fetchData()
  await vi.waitFor(() => expect(listTasks).toHaveBeenCalledTimes(1))
  finish('execution')
  await starting
  release([])
  await loading
  expect(detail.scanReady.value).toBe(true)
  expect(listTasks).toHaveBeenCalledTimes(1)
})

it('端点页离开后继续确认取消，不再为旧页面刷新列表', async () => {
  const task: MigrationTask = {
    id: 'scan-leave', name: 'scan', task_type: 'scan', status: 'running', source_endpoint_id: 'source',
    config: {}, created_at: '2026-11-01T00:00:00Z',
  }
  vi.mocked(listTasks).mockResolvedValue([task])
  vi.mocked(listExecutions).mockResolvedValue([])
  vi.mocked(getTask).mockResolvedValue({ ...task, status: 'cancelled' })
  const scope = effectScope()
  const detail = scope.run(() => useEndpointDetail('source'))!
  await detail.fetchScanInfo()
  const cancelling = detail.handleCancelScan()
  scope.stop()
  expect(await cancelling).toBe(true)
  expect(getTask).toHaveBeenCalledWith(task.id)
  expect(listTasks).toHaveBeenCalledTimes(1)
})

it('单次轮询慢于轮询间隔也能接收终态', async () => {
  vi.useFakeTimers()
  try {
    const task: MigrationTask = {
      id: 'scan-slow', name: 'scan', task_type: 'scan', status: 'running', source_endpoint_id: 'source',
      config: {}, created_at: '2026-11-01T00:00:00Z',
    }
    vi.mocked(listTasks).mockResolvedValueOnce([task]).mockImplementation(
      () => new Promise(resolve => setTimeout(() => resolve([{ ...task, status: 'completed' }]), 4000)),
    )
    vi.mocked(listExecutions).mockResolvedValue([])
    const scope = effectScope(); scopes.push(scope)
    const detail = scope.run(() => useEndpointDetail('source'))!
    await detail.fetchScanInfo()
    await vi.advanceTimersByTimeAsync(10000)
    expect(detail.latestScanTask.value?.status).toBe('completed')
    expect(listTasks).toHaveBeenCalledTimes(2)
  } finally {
    vi.useRealTimers()
  }
})

const completed: MigrationTask = {
  id: 'scan-report', name: 'scan', task_type: 'scan', status: 'completed', source_endpoint_id: 'source',
  config: {}, created_at: '2026-11-01T00:00:00Z', started_at: '2026-11-02T00:00:00Z',
}
const previous = {
  id: 'previous', task_id: completed.id, execution_type: null, status: 'completed' as const,
  started_at: '2026-11-01T00:00:00Z',
  stats: {
    scanned_files: 88, scanned_dirs: 1, total_bytes: 88, transferred_bytes: 0, error_count: 0,
    duration_secs: 1, avg_speed_bytes_per_sec: 0,
  },
}

it('启动响应丢失后用新执行的统计与分析替换旧报告', async () => {
  vi.mocked(getEndpoint).mockResolvedValue({ id: 'source', name: 'source', config: { type: 'local', path: '/data' } } as Awaited<ReturnType<typeof getEndpoint>>)
  vi.mocked(listPaths).mockResolvedValue([{ id: 'path', endpoint_id: 'source', sub_path: '/', created_at: '' }])
  vi.mocked(listTasks).mockResolvedValue([{ ...completed, started_at: previous.started_at }])
  vi.mocked(listExecutions).mockResolvedValueOnce([previous]).mockResolvedValue([{
    ...previous, id: 'new', started_at: completed.started_at!, stats: { ...previous.stats, scanned_files: 12 },
  }])
  const empty = { file_type_distribution: [], size_distribution: [], time_distribution: [] }
  vi.mocked(getTaskAnalytics).mockResolvedValueOnce(empty).mockResolvedValue({
    ...empty, file_type_distribution: [{ ext: 'txt', count: 12, total_size: 88 }],
  })
  vi.mocked(startTask).mockRejectedValue(new Error('响应丢失'))
  vi.mocked(getTask).mockResolvedValue(completed)
  const scope = effectScope(); scopes.push(scope)
  const detail = scope.run(() => useEndpointDetail('source'))!
  await detail.fetchData()
  expect(detail.scanStats.value?.scanned_files).toBe(88)
  await expect(detail.handleScan()).rejects.toThrow('响应丢失')
  expect(detail.scanStats.value?.scanned_files).toBe(12)
  expect(detail.analyticsData.value?.file_type_distribution[0]?.count).toBe(12)
})

it('最新执行已删除时不将上一轮的统计作为本次扫描结果', async () => {
  vi.mocked(listTasks).mockResolvedValue([completed])
  vi.mocked(listExecutions).mockResolvedValue([previous])
  const scope = effectScope(); scopes.push(scope)
  const detail = scope.run(() => useEndpointDetail('source'))!
  await detail.fetchScanInfo()
  expect(detail.scanStats.value).toBeNull()
})
