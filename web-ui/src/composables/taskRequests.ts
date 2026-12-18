import { getCurrentScope, ref, shallowReactive, watch } from 'vue'
import { startTask, cancelTask, getTask, getExecution } from '../api/tasks'
import type { RequestPhase } from '../shared/task-rules'
import { isStartCancelled } from '../api/fetch-utils'

// 预检不会改写持久状态。跨页面共享本次启动请求，刷新后再释放。
const starting = shallowReactive(new Map<string, Promise<string | null>>())
const cancelling = shallowReactive(new Set<string>())

const refreshing = shallowReactive(new Set<string>())

export function requestPhase(id: string): RequestPhase {
  if (cancelling.has(id)) return 'cancelling'
  if (refreshing.has(id)) return 'refreshing'
  if (starting.has(id)) return 'starting'
}

function hasRequest(id: string) {
  return starting.has(id) || cancelling.has(id)
}

// 启动已确认后的读取故障单独呈现，避免把已创建的执行误报成启动失败。
export function useTaskRefresh(refresh: (unconfirmedId?: string) => Promise<void>, matches?: (id: string) => boolean) {
  const scope = getCurrentScope()
  const refreshFailed = ref(false)
  let latest: Promise<void> | undefined
  async function reload(unconfirmedId?: string) {
    // 跨页请求仍须完成并释放锁，迟到的结果只由当前页面读取。
    if (scope?.active === false) return
    // 后发查询接管页面时，先发操作也要等到页面收到最新结果才能解除保护。
    const load = refresh(unconfirmedId).then(
      () => { if (load === latest) refreshFailed.value = false },
      error => {
        if (load === latest) refreshFailed.value = true
        console.warn('刷新任务状态失败', error)
      },
    )
    latest = load
    await load
    if (load === latest) latest = undefined
    while (latest) await latest
  }

  // 其他页面发出的操作结束时，本页也要读到新状态后才能再次启动。
  for (const id of new Set([...starting.keys(), ...cancelling.keys()])) {
    watch(() => hasRequest(id), async () => {
      if (matches && !matches(id)) return
      refreshing.add(id)
      try {
        await reload()
      } finally {
        refreshing.delete(id)
      }
    }, { once: true, flush: 'sync' })
  }
  return { refreshFailed, reload: () => reload(), start: (id: string) => requestStart(id, reload) }
}

export async function requestStart(id: string, refresh?: (unconfirmedId?: string) => Promise<void>) {
  if (requestPhase(id)) return false
  const request = startTask(id).catch(error => {
    // 启动冲突也可能来自另一个页面已启动的执行。只有服务端明确确认取消才按取消收尾。
    if (cancelling.has(id) && isStartCancelled(error)) return null
    throw error
  })
  starting.set(id, request)
  try {
    try {
      if (await request === null) return false
    } catch (error) {
      // 启动响应可能丢失。先重读再解除操作保护，保留启动错误。
      await refresh?.(id)
      throw error
    }
    await refresh?.()
    return true
  } finally {
    starting.delete(id)
  }
}

export async function requestCancel(id: string, refresh?: () => Promise<void>) {
  if (cancelling.has(id) || refreshing.has(id)) return false
  cancelling.add(id)
  try {
    const start = starting.get(id)
    await cancelTask(id)
    // 请求已接收时可能仍是上次执行的终态。先等待同一次启动，再按执行 ID 确认。
    const execution = start ? await waitForStart(start) : undefined
    if (execution === false) return false
    if (execution === null) {
      await refresh?.()
      return 'start-cancelled'
    }
    for (let attempt = 0; attempt < 150; attempt++) {
      const current = execution === undefined ? await getTask(id) : await getExecution(execution)
      if (['cancelled', 'completed', 'failed'].includes(current.status)) {
        await refresh?.()
        return 'stopped'
      }
      await new Promise<void>((resolve) => setTimeout(resolve, 200))
    }
    throw new Error('取消请求已发送，但任务尚未停止，请稍后刷新状态')
  } finally {
    cancelling.delete(id)
  }
}

async function waitForStart(start: Promise<string | null>) {
  let timer: number | undefined
  const timeout = new Promise<never>((_, reject) => {
    timer = window.setTimeout(() => reject(new Error('取消请求已发送，但尚未收到启动结果，请稍后刷新状态')), 30_000)
  })
  try {
    // 启动失败由启动入口展示一次，取消方既不重复报错，也不声称已停止。
    return await Promise.race([start.catch(() => false as const), timeout])
  } finally {
    clearTimeout(timer)
  }
}
