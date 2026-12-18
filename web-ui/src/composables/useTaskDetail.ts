import { onScopeDispose, ref, computed, watch, nextTick, h } from 'vue'
import { NTag } from 'naive-ui'
import {
  getTask,
  deleteExecution,
  listExecutions,
  getTaskProgress,
  getExecutionLogs,
} from '../api/tasks'
import type { MigrationTask, TaskExecution, TaskProgressSnapshot, TaskLog } from '../api/tasks'
import { getEndpoint } from '../api/endpoints'
import type { Endpoint } from '../api/endpoints'
import { getFilterFields } from '../api/filters'
import type { FilterField } from '../api/filters'
import { getTaskAnalytics } from '../api/analytics'
import type { AnalyticsData } from '../api/analytics'
import { TASK_ACTIONS, isCurrentExecution, statusColorMap, statusLabelMap, taskTypeLabelMap } from '../shared/task-rules'
import type { TaskStatus } from '../shared/task-rules'
import { formatNumber, formatBytes, formatDuration } from '../shared/formatters'
import { requestCancel, useTaskRefresh } from './taskRequests'
import { usePolling } from './usePolling'
import { deleteTaskWithRecovery } from './deleteTaskWithRecovery'

interface TaskDetailOptions {
  onDeleteExecution?: (id: string) => void
}

export function useTaskDetail(id: string, options?: TaskDetailOptions) {
  const task = ref<MigrationTask | null>(null)
  const sourceEndpoint = ref<Endpoint | null>(null)
  const destEndpoint = ref<Endpoint | null>(null)
  const executions = ref<TaskExecution[]>([])
  const liveProgress = ref<TaskProgressSnapshot | null>(null)
  const analyticsData = ref<AnalyticsData | null>(null)
  const loadingAnalytics = ref(false)
  const filterFields = ref<FilterField[]>([])

  // Tab state
  const activeTab = ref<string>('runs')
  const expandedExecutionId = ref<string | null>(null)

  const isRunning = computed(() => task.value?.status === 'running')
  // 实时进度属于当前执行，目录分析接口仅提供任务最近一次的结果。
  const report = computed(() => {
    const selected = executions.value.find((execution) => execution.id === expandedExecutionId.value)
    if (selected && selected.status !== 'running') {
      const latest = task.value?.status === 'completed' && selected.status === 'completed'
        && isCurrentExecution(task.value, selected)
      return {
        status: selected.status,
        statusLabel: statusLabelMap[selected.status],
        errorMessage: selected.error_message,
        isRunning: false,
        liveProgress: null,
        scanStats: selected.stats ?? null,
        analyticsData: latest ? analyticsData.value : null,
        loadingAnalytics: latest && loadingAnalytics.value,
      }
    }
    if (!isRunning.value) return null
    return {
      status: 'running', isRunning: true, liveProgress: liveProgress.value,
      scanStats: null, analyticsData: null, loadingAnalytics: false,
    }
  })
  const taskTypeLabel = computed(() => {
    if (!task.value) return ''
    return taskTypeLabelMap[task.value.task_type] || task.value.task_type
  })

  // Polling
  const polling = usePolling(pollProgress, 3000)

  let lastLoad = 0
  let pollingLoad: number | undefined
  onScopeDispose(() => { lastLoad++ })

  async function updateProgress(load: number) {
    try {
      const progress = await getTaskProgress(id)
      if (load === lastLoad) liveProgress.value = progress
    } catch (e) {
      console.warn('获取实时进度失败:', e)
    }
  }

  async function pollProgress() {
    const load = lastLoad
    if (pollingLoad === load) return
    pollingLoad = load
    try {
      const current = await getTask(id)
      if (load !== lastLoad) return
      if (current.status === 'running') {
        task.value = current
        await updateProgress(load)
      } else {
        const execs = await listExecutions(id)
        if (load !== lastLoad) return
        polling.stop()
        task.value = current
        liveProgress.value = null
        executions.value = execs
        expandedExecutionId.value = execs[0]?.id ?? null
        if (current.status === 'completed') loadAnalytics(load)
      }
    } catch (e) {
      console.warn('轮询任务状态失败:', e)
    } finally {
      if (pollingLoad === load) pollingLoad = undefined
    }
  }

  // Logs
  const selectedExecutionId = ref<string | null>(null)
  const logLevelFilter = ref<string | null>(null)
  const logs = ref<TaskLog[]>([])
  const logsLoading = ref(false)
  const logOffset = ref(0)
  const logHasMore = ref(true)
  const LOG_PAGE_SIZE = 100

  watch([selectedExecutionId, logLevelFilter], async ([execId, level]) => {
    if (!execId) {
      logs.value = []
      return
    }
    logsLoading.value = true
    logOffset.value = 0
    logHasMore.value = true
    try {
      const result = await getExecutionLogs(execId, { level: level || undefined, offset: 0, limit: LOG_PAGE_SIZE })
      logs.value = result
      logHasMore.value = result.length >= LOG_PAGE_SIZE
    } catch {
      logs.value = []
      throw new Error('加载日志失败')
    } finally {
      logsLoading.value = false
    }
    await nextTick()
    document.getElementById('log-section')?.scrollIntoView({ behavior: 'smooth' })
  })

  async function loadMoreLogs() {
    if (!selectedExecutionId.value) return
    logOffset.value += LOG_PAGE_SIZE
    try {
      const more = await getExecutionLogs(selectedExecutionId.value, {
        level: logLevelFilter.value || undefined,
        offset: logOffset.value,
        limit: LOG_PAGE_SIZE,
      })
      logs.value.push(...more)
      logHasMore.value = more.length >= LOG_PAGE_SIZE
    } catch (e) {
      console.warn('加载更多日志失败:', e)
    }
  }

  function closeLog() {
    selectedExecutionId.value = null
    logs.value = []
  }

  // Execution columns — matches design: ID, 状态, 开始时间, 持续时间, 迁移容量, 迁移速率, 操作
  const executionColumns = computed(() => {
    const isSync = task.value?.task_type === 'sync'
    const isCheck = task.value?.task_type === 'integrity_check'
    return [
      {
        title: 'ID',
        key: 'id',
        width: 50,
        render: (_row: TaskExecution, index: number) => String(executions.value.length - index),
      },
      {
        title: '状态',
        key: 'status',
        width: 80,
        render: (row: TaskExecution) =>
          h(
            NTag,
            { type: statusColorMap[row.status as TaskStatus] as any, size: 'small' },
            { default: () => statusLabelMap[row.status as TaskStatus] || row.status },
          ),
      },
      {
        title: '开始时间',
        key: 'started_at',
        width: 160,
        render: (row: TaskExecution) => new Date(row.started_at).toLocaleString(),
      },
      {
        title: '持续时间',
        key: 'duration',
        width: 80,
        render: (row: TaskExecution) => (row.stats ? formatDuration(row.stats.duration_secs) : '--'),
      },
      {
        title: isSync ? '实际传输' : isCheck ? '校验容量' : '扫描容量',
        key: 'volume',
        width: 100,
        render: (row: TaskExecution) => (row.stats ? formatBytes(isSync ? row.stats.transferred_bytes : row.stats.total_bytes) : '--'),
      },
      {
        title: isSync ? '迁移速率' : isCheck ? '校验速度' : '扫描速度',
        key: 'speed',
        render: (row: TaskExecution) => {
          if (!row.stats) return '--'
          if (isSync) return `${formatBytes(row.stats.avg_speed_bytes_per_sec)}/s`
          return row.stats.duration_secs > 0
            ? `${formatNumber(Math.round((row.stats.scanned_files + row.stats.scanned_dirs) / row.stats.duration_secs))} 个/秒`
            : '--'
        },
      },
      {
        title: '操作',
        key: 'actions',
        width: 140,
        render: (row: TaskExecution) => {
          const canDelete = TASK_ACTIONS.canDeleteExecution(task.value?.status, row.status)
          return h('span', { class: 'space-x-3' }, [
            h(
              'span',
              {
                class: 'text-blue-500 cursor-pointer',
                onClick: () => {
                  expandedExecutionId.value = expandedExecutionId.value === row.id ? null : row.id
                },
              },
              '查看报告',
            ),
            canDelete
              ? h('span', {
                  class: 'text-red-500 cursor-pointer',
                  onClick: () => options?.onDeleteExecution?.(row.id),
                }, '删除')
              : null,
          ])
        },
      },
    ]
  })

  // Data loading
  async function loadAnalytics(load: number) {
    if (task.value?.task_type === 'integrity_check' || analyticsData.value || loadingAnalytics.value) return
    loadingAnalytics.value = true
    try {
      const data = await getTaskAnalytics(id)
      if (load === lastLoad) analyticsData.value = data
    } catch (e) {
      console.warn('加载分析数据失败:', e)
    }
    if (load === lastLoad) loadingAnalytics.value = false
  }

  // Throws on failure
  const { start, refreshFailed, reload } = useTaskRefresh(fetchData, taskId => taskId === id)
  async function fetchData() {
    polling.stop()
    analyticsData.value = null
    loadingAnalytics.value = false
    const load = ++lastLoad
    const current = await getTask(id)
    if (load !== lastLoad) return
    task.value = current
    const [srcEp, destEp, execs, fields] = await Promise.all([
      getEndpoint(task.value.source_endpoint_id).catch(() => null),
      task.value.dest_endpoint_id ? getEndpoint(task.value.dest_endpoint_id).catch(() => null) : Promise.resolve(null),
      listExecutions(id),
      getFilterFields().catch(() => [] as FilterField[]),
    ])
    if (load !== lastLoad) return
    sourceEndpoint.value = srcEp
    destEndpoint.value = destEp
    executions.value = execs
    filterFields.value = fields

    if (isRunning.value) {
      expandedExecutionId.value = null
      liveProgress.value = null
    } else if (!expandedExecutionId.value) {
      expandedExecutionId.value = execs[0]?.id ?? null
    }

    if (task.value.status === 'running') {
      await updateProgress(load)
      if (load === lastLoad) polling.start()
      return
    }
    if (task.value.status === 'completed') loadAnalytics(load)
  }

  // Throws on failure
  async function handleStart() {
    return start(id)
  }

  // Throws on failure
  async function handleCancel() {
    return !!await requestCancel(id, reload)
  }

  // Throws on failure — view layer handles confirmation dialog
  async function performDelete() {
    await deleteTaskWithRecovery(id, reload)
  }

  // Throws on failure — view layer handles confirmation dialog
  async function performDeleteExecution(executionId: string) {
    const row = executions.value.find(item => item.id === executionId)
    if (!row || !TASK_ACTIONS.canDeleteExecution(task.value?.status, row.status)) {
      throw new Error('当前状态无法删除执行记录')
    }
    await deleteExecution(executionId)
    executions.value = executions.value.filter((e) => e.id !== executionId)
    if (expandedExecutionId.value === executionId) expandedExecutionId.value = null
    if (selectedExecutionId.value === executionId) closeLog()
  }

  return {
    task,
    sourceEndpoint,
    destEndpoint,
    executions,
    report,
    taskTypeLabel,
    activeTab,
    filterFields,
    selectedExecutionId,
    logLevelFilter,
    logs,
    logsLoading,
    logHasMore,
    executionColumns,
    loadMoreLogs,
    closeLog,
    fetchData,
    refreshFailed,
    reload,
    handleStart,
    handleCancel,
    performDelete,
    performDeleteExecution,
  }
}
