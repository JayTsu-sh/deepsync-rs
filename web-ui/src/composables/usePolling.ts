import { getCurrentScope, onScopeDispose } from 'vue'

/**
 * 简单的 setInterval 轮询封装，自动在组件卸载时停止。
 */
export function usePolling(callback: () => void, intervalMs: number) {
  const scope = getCurrentScope()
  let timer: ReturnType<typeof setInterval> | null = null

  function start() {
    if (scope?.active === false) return
    stop()
    timer = setInterval(callback, intervalMs)
  }

  function stop() {
    if (timer) {
      clearInterval(timer)
      timer = null
    }
  }

  onScopeDispose(stop)

  return { start, stop }
}
