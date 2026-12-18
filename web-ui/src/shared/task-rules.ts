// 任务操作规则唯一来源 — 新增约束只改这里

export type TaskStatus = 'pending' | 'deleting' | 'running' | 'completed' | 'failed' | 'cancelled'

export type RequestPhase = 'starting' | 'cancelling' | 'refreshing' | undefined

// 同一任务下，任务和执行在同一事务写入同一启动时间。最新记录可被单独删除。
export function isCurrentExecution(task: { started_at?: string }, execution: { started_at: string }) {
  return !!task.started_at && execution.started_at === task.started_at
}

/** 操作允许性规则 */
export const TASK_ACTIONS = {
  canStart: (s: TaskStatus, busy = false) => !busy && (s === 'pending' || s === 'cancelled' || s === 'failed' || s === 'completed'),
  canAnalyze: (s: TaskStatus) => s !== 'deleting' && s !== 'pending',
  canCancel: (s: TaskStatus, phase?: RequestPhase) => phase !== 'refreshing' && (!!phase || s === 'running'),
  canDelete: (s: TaskStatus, busy = false) => !busy && s !== 'running',
  canDeleteExecution: (task: TaskStatus | undefined, execution: TaskStatus) =>
    task !== undefined && task !== 'deleting' && execution !== 'running',
  canEdit: (s: TaskStatus, busy = false) => !busy && s !== 'running' && s !== 'deleting',
} as const

/** 列表页每行操作的颜色映射 */
export type ListAction = { label: string; key: string; color: string }

export function startActionLabel(status: TaskStatus, taskType?: string, scanResume = false): string {
  if (taskType === 'scan' && ['cancelled', 'failed'].includes(status)) return scanResume ? '继续扫描' : '重新扫描'
  return '启动'
}

/** 根据状态返回列表页该显示的操作列表 */
export function getListActions(status: TaskStatus, taskType?: string, scanResume = false, phase?: RequestPhase): ListAction[] {
  const busy = !!phase
  const actions: ListAction[] = [{ label: '详情', key: 'detail', color: 'text-blue-500' }]
  if (TASK_ACTIONS.canStart(status, busy)) actions.push({ label: startActionLabel(status, taskType, scanResume), key: 'start', color: 'text-green-500' })
  if (TASK_ACTIONS.canCancel(status, phase)) actions.push({ label: '取消', key: 'cancel', color: 'text-yellow-500' })
  if (TASK_ACTIONS.canDelete(status, busy)) actions.push({ label: '删除', key: 'delete', color: 'text-red-500' })
  return actions
}

/** 状态 → NTag type 映射 */
type TagType = 'default' | 'info' | 'success' | 'error' | 'warning' | 'primary'
export const statusColorMap: Record<TaskStatus, TagType> = {
  pending: 'default',
  deleting: 'warning',
  running: 'info',
  completed: 'success',
  failed: 'error',
  cancelled: 'warning',
}

/** 状态 → 中文标签 */
export const statusLabelMap: Record<TaskStatus, string> = {
  pending: '等待中',
  deleting: '删除中',
  running: '运行中',
  completed: '已完成',
  failed: '失败',
  cancelled: '已取消',
}

/** 任务类型 → 中文标签 */
export const taskTypeLabelMap: Record<string, string> = {
  scan: '扫描',
  sync: '迁移',
  integrity_check: '一致性检查',
}

/** 任务类型是否需要目标端点 */
export const needsDest = (taskType: string) => taskType === 'sync' || taskType === 'integrity_check'

/** 任务类型是否显示高级选项（QoS 等） */
export const needsAdvancedOptions = (taskType: string) => taskType === 'sync'
