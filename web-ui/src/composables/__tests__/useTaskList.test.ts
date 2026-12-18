import { describe, it, expect, vi, beforeEach } from 'vitest'

vi.mock('../../api/tasks', () => ({
  listTasks: vi.fn().mockResolvedValue([]),
  startTask: vi.fn().mockResolvedValue('execution'),
  deleteTask: vi.fn().mockResolvedValue(undefined),
}))

import { useTaskList } from '../useTaskList'
import { deleteTask, listTasks } from '../../api/tasks'
import type { MigrationTask } from '../../api/tasks'

function makeTask(overrides: Partial<MigrationTask> & { id: string; name: string }): MigrationTask {
  return {
    task_type: 'scan',
    source_endpoint_id: 'ep-1',
    config: {},
    status: 'pending',
    created_at: '2024-01-01T00:00:00Z',
    ...overrides,
  } as MigrationTask
}

describe('useTaskList - 搜索过滤', () => {
  let list: ReturnType<typeof useTaskList>

  const sampleTasks = [
    makeTask({ id: '1', name: '生产数据扫描', task_type: 'scan', status: 'completed' }),
    makeTask({ id: '2', name: '备份同步任务', task_type: 'sync', status: 'running' }),
    makeTask({ id: '3', name: 'NFS一致性检查', task_type: 'ace', status: 'pending' }),
  ]

  beforeEach(() => {
    list = useTaskList()
    list.tasks.value = sampleTasks
  })

  it('searchQuery 为空时返回全部任务', () => {
    list.searchQuery.value = ''
    expect(list.filteredTasks.value).toHaveLength(3)
  })

  it('按名称搜索能正确过滤', () => {
    list.searchQuery.value = '扫描'
    expect(list.filteredTasks.value).toHaveLength(1)
    expect(list.filteredTasks.value[0].name).toBe('生产数据扫描')
  })

  it('搜索大小写不敏感', () => {
    list.searchQuery.value = 'nfs'
    expect(list.filteredTasks.value).toHaveLength(1)
    expect(list.filteredTasks.value[0].name).toBe('NFS一致性检查')
  })

  it('搜索无结果时返回空数组', () => {
    list.searchQuery.value = '不存在的任务'
    expect(list.filteredTasks.value).toHaveLength(0)
  })

  it('搜索空白字符串等同于空搜索', () => {
    list.searchQuery.value = '   '
    expect(list.filteredTasks.value).toHaveLength(3)
  })

  it('清空搜索后恢复全部任务', () => {
    list.searchQuery.value = '扫描'
    expect(list.filteredTasks.value).toHaveLength(1)
    list.searchQuery.value = ''
    expect(list.filteredTasks.value).toHaveLength(3)
  })
})

describe('useTaskList - reload', () => {
  it('reload 正确设置 loading 状态并获取数据', async () => {
    const mockTasks = [makeTask({ id: '1', name: '测试任务' })]
    vi.mocked(listTasks).mockResolvedValueOnce(mockTasks)

    const list = useTaskList()
    expect(list.loading.value).toBe(false)

    const promise = list.reload()
    expect(list.loading.value).toBe(true)

    await promise
    expect(list.loading.value).toBe(false)
    expect(list.tasks.value).toEqual(mockTasks)
  })

  it('reload 失败时 loading 重置为 false 并提供重试', async () => {
    vi.mocked(listTasks).mockRejectedValueOnce(new Error('网络错误'))

    const list = useTaskList()
    await list.reload()
    expect(list.refreshFailed.value).toBe(true)
    expect(list.loading.value).toBe(false)
  })
})

it('清理前因任务已运行而拒绝删除，显示当前状态并保留拒绝原因', async () => {
  const list = useTaskList()
  const task = makeTask({ id: '1', name: '扫描', status: 'completed' })
  list.tasks.value = [task]
  const failure = new Error('任务正在运行')
  vi.mocked(deleteTask).mockRejectedValueOnce(failure)
  vi.mocked(listTasks).mockResolvedValueOnce([{ ...task, status: 'running' }])
  await expect(list.removeTask(task.id)).rejects.toBe(failure)
  expect(list.tasks.value[0]?.status).toBe('running')
})

it('启动后的过期读取不能清除随后删除刷新失败的重试提示', async () => {
  const list = useTaskList()
  let release!: (tasks: MigrationTask[]) => void
  const delayed = new Promise<MigrationTask[]>(resolve => { release = resolve })
  vi.mocked(listTasks).mockImplementationOnce(() => delayed).mockRejectedValueOnce(new Error('刷新失败'))
  const starting = list.start('a')
  await vi.waitFor(() => expect(list.loading.value).toBe(true))
  await list.removeTask('b')
  release([])
  await starting
  expect(list.refreshFailed.value).toBe(true)
  await list.reload()
  expect(list.refreshFailed.value).toBe(false)
})
