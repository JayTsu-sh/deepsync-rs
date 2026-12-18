import { getCurrentScope, onScopeDispose, ref, computed } from 'vue'
import type { Endpoint } from '../api/endpoints'
import { getEndpoint, testConnection } from '../api/endpoints'
import { createTask, getTask, listTasks, listExecutions, getTaskProgress } from '../api/tasks'
import type { MigrationTask, TaskExecution, ExecutionStats, TaskProgressSnapshot } from '../api/tasks'
import { createPath, listPaths } from '../api/paths'
import { getTaskAnalytics } from '../api/analytics'
import type { AnalyticsData } from '../api/analytics'
import { TASK_ACTIONS, isCurrentExecution, statusLabelMap as defaultStatusLabelMap } from '../shared/task-rules'
import { getEndpointTypeInfo, getEndpointAddress } from '../shared/endpoint-display'
import { requestPhase, requestCancel, useTaskRefresh } from './taskRequests'
import { usePolling } from './usePolling'

export function useEndpointDetail(id: string) {
  const scope = getCurrentScope()
  const endpoint = ref<Endpoint | null>(null)
  const testing = ref(false)
  const connectivityStatus = ref<'testing' | 'ok' | 'fail'>('testing')
  const showEditModal = ref(false)

  // Computed
  const isLocal = computed(() => endpoint.value?.config.type === 'local')
  const isNfs = computed(() => endpoint.value?.config.type === 'nfs')
  const isS3 = computed(() => endpoint.value?.config.type === 's3')

  const typeInfo = computed(() => {
    if (!endpoint.value) return getEndpointTypeInfo('')
    return getEndpointTypeInfo(endpoint.value.endpoint_type)
  })

  const addressDisplay = computed(() => {
    if (!endpoint.value) return ''
    return getEndpointAddress(endpoint.value, { includePrefix: true })
  })

  // Scan state
  const scanning = ref(false)
  const latestScanTask = ref<MigrationTask | null>(null)
  const latestExecution = ref<TaskExecution | null>(null)
  const analyticsData = ref<AnalyticsData | null>(null)
  const loadingAnalytics = ref(false)
  const liveProgress = ref<TaskProgressSnapshot | null>(null)

  const cancelling = computed(() => !!latestScanTask.value && requestPhase(latestScanTask.value.id) === 'cancelling')
  const scanState = ref<'loading' | 'ready' | 'failed'>('loading')
  const scanReady = computed(() => scanState.value === 'ready')
  const canStartScan = computed(() => {
    const task = latestScanTask.value
    return !task || TASK_ACTIONS.canStart(task.status, !!requestPhase(task.id))
  })
  const canCancelScan = computed(() => {
    const task = latestScanTask.value
    return !!task && TASK_ACTIONS.canCancel(task.status, requestPhase(task.id))
  })
  const isScanning = computed(() => latestScanTask.value?.status === 'running')
  const scanStats = computed<ExecutionStats | null>(() => latestExecution.value?.stats || null)

  const scanStatusLabelMap: Record<string, string> = {
    ...defaultStatusLabelMap,
    running: '扫描中',
    cancelled: '已取消',
  }

  const polling = usePolling(fetchScanInfo, 3000)

  const changedDuringLoad = new Set<string>()
  const { start, reload } = useTaskRefresh(async (unconfirmedId) => {
    analyticsData.value = null
    if (unconfirmedId && latestScanTask.value?.id !== unconfirmedId) return
    await loadScanInfo(unconfirmedId)
  }, taskId => {
    // 首屏查询完成前尚不知道端点关联的任务。只为命中本次结果的变化重读。
    if (latestScanTask.value?.id === taskId) return true
    changedDuringLoad.add(taskId)
    return false
  })
  let lastLoad = 0
  onScopeDispose(() => { lastLoad++ })
  function fetchScanInfo() {
    return loadScanInfo()
  }

  async function loadScanInfo(taskId?: string): Promise<void> {
    if (scope?.active === false) return
    // 显式刷新可接管旧查询，自动轮询等最新查询结束后再计时。
    polling.stop()
    changedDuringLoad.clear()
    const load = ++lastLoad
    try {
      const allTasks = taskId ? [await getTask(taskId)] : await listTasks()
      if (load !== lastLoad) return
      const endpointTasks = allTasks
        .filter((t) => t.source_endpoint_id === id && t.task_type === 'scan')
        .sort((a, b) => new Date(b.created_at).getTime() - new Date(a.created_at).getTime())

      if (endpointTasks[0] && changedDuringLoad.has(endpointTasks[0].id)) return fetchScanInfo()
      const task = endpointTasks[0] || null
      if (task?.id !== latestScanTask.value?.id || task?.started_at !== latestScanTask.value?.started_at) {
        analyticsData.value = null
        liveProgress.value = null
        latestExecution.value = null
      }
      loadingAnalytics.value = false
      latestScanTask.value = task
      scanState.value = 'ready'

      if (task) {
        const execs = await listExecutions(task.id)
        if (load !== lastLoad) return
        latestExecution.value = execs.find(execution => isCurrentExecution(task, execution)) ?? null

        if (task.status === 'running') {
          try {
            const progress = await getTaskProgress(task.id)
            if (load === lastLoad) liveProgress.value = progress
          } catch (e) {
            console.warn('获取实时进度失败:', e)
          }
        } else {
          liveProgress.value = null
        }

        if (load !== lastLoad) return
        if (task.status === 'completed' && !analyticsData.value) {
          loadingAnalytics.value = true
          try {
            const data = await getTaskAnalytics(task.id)
            if (load === lastLoad) analyticsData.value = data
          } catch (e) {
            console.warn('加载分析数据失败:', e)
          }
          if (load === lastLoad) loadingAnalytics.value = false
        }
      }
    } catch (e) {
      if (load !== lastLoad) return
      scanState.value = 'failed'
      console.warn('刷新扫描信息失败:', e)
    } finally {
      if (load === lastLoad && isScanning.value) polling.start()
    }
  }

  async function fetchData() {
    endpoint.value = await getEndpoint(id)
    if (scope?.active === false) return
    checkConnectivity()
    await fetchScanInfo()
  }

  async function onEditSuccess() {
    await fetchData()
  }

  async function checkConnectivity() {
    connectivityStatus.value = 'testing'
    try {
      await testConnection(id)
      connectivityStatus.value = 'ok'
    } catch {
      connectivityStatus.value = 'fail'
    }
  }

  async function handleTest() {
    testing.value = true
    try {
      await testConnection(id)
      connectivityStatus.value = 'ok'
    } catch (e) {
      connectivityStatus.value = 'fail'
      throw e
    } finally {
      testing.value = false
    }
  }

  async function handleScan() {
    if (!endpoint.value || scanning.value) return
    if (!scanReady.value || !canStartScan.value) return
    scanning.value = true
    try {
      const paths = await listPaths(id)
      let path = paths.find((p) => p.sub_path === '/')
      if (!path) path = await createPath(id, { sub_path: '/' })

      if (!latestScanTask.value) {
        // 预检失败不会删除已创建的任务，同页重试仍使用该任务。
        latestScanTask.value = await createTask({
          name: `扫描-${endpoint.value.name}`,
          task_type: 'scan',
          source_endpoint_id: id,
          source_path_id: path.id,
        })
        ++lastLoad // 创建前发出的列表查询不能覆盖新任务。
      }
      const taskId = latestScanTask.value.id
      return await start(taskId)
    } finally {
      scanning.value = false
    }
  }

  async function handleCancelScan() {
    if (!latestScanTask.value || cancelling.value) return
    return !!await requestCancel(latestScanTask.value.id, reload)
  }

  return {
    endpoint,
    testing,
    connectivityStatus,
    showEditModal,
    isLocal,
    isNfs,
    isS3,
    typeInfo,
    addressDisplay,
    latestScanTask,
    isScanning,
    canCancelScan,
    canStartScan,
    scanReady,
    scanState,
    fetchScanInfo,
    scanning,
    cancelling,
    liveProgress,
    analyticsData,
    loadingAnalytics,
    scanStats,
    scanStatusLabelMap,
    fetchData,
    onEditSuccess,
    handleTest,
    handleScan,
    handleCancelScan,
  }
}
