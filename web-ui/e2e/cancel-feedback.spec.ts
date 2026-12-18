import { test, expect } from '@playwright/test'
import { setupApiMocks } from './fixtures/api-mock'
import { makeTask } from './fixtures/mock-data'
import { statusLabelMap } from '../src/shared/task-rules'

const cases = [
  ['endpoint', 'cancelled'], ['detail', 'cancelled'], ['list', 'cancelled'],
  ['list', 'completed'], ['list', 'failed'],
] as const

for (const [view, terminal] of cases) {
  test(`${view}/${terminal}: cancellation updates the visible status without waiting for regular polling`, async ({ page }) => {
    const task = makeTask({ id: 'cancel-feedback', task_type: 'scan', source_endpoint_id: 'ep-nfs-1', status: 'running' })
    await setupApiMocks(page, { tasks: [task], executions: [] })
    let stoppedAt = 0
    await page.route(/\/api\/v1\/tasks\/?(?:\?.*)?$/, route => route.fulfill({ json: [task] }))
    await page.route(/\/api\/v1\/tasks\/cancel-feedback$/, route => route.fulfill({ json: task }))
    await page.route(/\/api\/v1\/tasks\/cancel-feedback\/cancel$/, async route => {
      await route.fulfill({ json: null })
      // 请求接收先于真正停止；立即重读会得到 running，不能把它当作取消失败。
      setTimeout(() => { task.status = terminal; stoppedAt = Date.now() }, 300)
    })
    const path = view === 'endpoint' ? '/endpoints/ep-nfs-1' : view === 'detail' ? '/tasks/cancel-feedback' : '/tasks'
    await page.goto(path)
    const button = view === 'endpoint' ? page.getByRole('button', { name: '取消扫描', exact: true })
      : view === 'detail' ? page.getByRole('button', { name: '取消', exact: true })
        : page.getByText('取消', { exact: true })
    await button.click()
    await expect(page.getByText(statusLabelMap[terminal], { exact: true }).first()).toBeVisible({ timeout: 1500 })
    expect(stoppedAt).toBeGreaterThan(0)
    if (view === 'list') await expect(page.locator('.n-message')).toContainText('任务已停止')
  })
}

test('从任务列表重启后在详情页取消，迟到的启动冲突只提示一次', async ({ page }) => {
  const task = makeTask({ id: 'restart', task_type: 'scan', source_endpoint_id: 'ep-nfs-1', status: 'completed' })
  await setupApiMocks(page, { tasks: [task], executions: [] })
  let release!: () => void
  const pending = new Promise<void>(resolve => { release = resolve })
  await page.route('**/tasks/restart/start', async route => {
    await pending
    await route.fulfill({ status: 409, json: { error: '启动已取消', code: 'task_start_cancelled' } })
  })
  await page.route('**/tasks/restart/cancel', route => route.fulfill({ json: null }))
  await page.goto('/tasks')
  const sent = page.waitForRequest('**/tasks/restart/start')
  await page.getByText('启动', { exact: true }).click()
  await sent
  await page.getByText('详情', { exact: true }).click()
  const cancelled = page.waitForResponse('**/tasks/restart/cancel')
  await page.getByRole('button', { name: '取消', exact: true }).click()
  await cancelled
  release()
  await expect(page.locator('.n-message')).toHaveText(['已完成取消请求'])
  await expect(page.getByRole('button', { name: '启动', exact: true })).toBeVisible()
})

test('启动成功后等待状态刷新，刷新失败可重试且不重复启动', async ({ page }) => {
  const task = makeTask({ id: 'refresh', status: 'pending' })
  await setupApiMocks(page, { tasks: [task], executions: [] })
  await page.goto('/tasks/refresh')
  const start = page.getByRole('button', { name: '启动', exact: true })
  await expect(start).toBeVisible()
  let release!: () => void
  const pending = new Promise<void>(resolve => { release = resolve })
  await page.route('**/tasks/refresh', async route => {
    await pending
    await route.fulfill({ status: 503, json: { error: '暂不可用' } })
  }, { times: 1 })
  const refresh = page.waitForRequest('**/tasks/refresh')
  await start.click()
  await refresh
  try {
    await expect(start).toBeHidden({ timeout: 1000 })
  } finally {
    release()
  }
  await expect(page.getByText('任务已启动', { exact: true })).toBeVisible()
  await expect(page.getByText('任务状态刷新失败')).toBeVisible()
  await expect(start).toBeHidden()
  await page.getByRole('button', { name: '重试' }).click()
  await expect(page.getByText('任务状态刷新失败')).toBeHidden()
})

test('端点首次读取任务失败后可重试，确认状态前禁止启动扫描', async ({ page }) => {
  await setupApiMocks(page, { tasks: [] })
  await page.route(/\/api\/v1\/tasks\/?(?:\?.*)?$/, route =>
    route.fulfill({ status: 503, json: { error: '暂不可用' } }), { times: 1 })
  await page.goto('/endpoints/ep-nfs-1')
  await expect(page.getByText('任务状态刷新失败')).toBeVisible()
  const start = page.getByRole('button', { name: '启动扫描' })
  await expect(start).toBeDisabled()
  await page.getByRole('button', { name: '重试' }).click()
  await expect(start).toBeEnabled()
  await expect(page.getByText('任务状态刷新失败')).toBeHidden()
})
