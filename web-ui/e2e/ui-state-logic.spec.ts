import { test, expect } from '@playwright/test'
import { setupApiMocks } from './fixtures/api-mock'
import { mockEndpoints, mockTasksByStatus, mockAllTasks, mockExecutions } from './fixtures/mock-data'

// ============================================================
// EndpointDetail — 保存按钮 isDirty 逻辑
// ============================================================

// EndpointDetail 已改为只读展示 + 编辑弹窗模式，不再有页面内保存按钮
test.describe('EndpointDetail 操作按钮', () => {
  test('显示编辑按钮和测试连接按钮', async ({ page }) => {
    await setupApiMocks(page)
    await page.goto('/endpoints/ep-nfs-1')

    await expect(page.getByRole('button', { name: '编辑' })).toBeVisible()
    await expect(page.getByRole('button', { name: '测试连接' })).toBeVisible()
  })

  test('显示启动扫描按钮', async ({ page }) => {
    await setupApiMocks(page)
    await page.goto('/endpoints/ep-nfs-1')

    await expect(page.getByRole('button', { name: /扫描/ })).toBeVisible()
  })
})

// ============================================================
// EndpointDetail — 扫描按钮状态
// ============================================================

test.describe('EndpointDetail 扫描按钮状态', () => {
  test('正在扫描时显示取消扫描按钮和扫描中指示', async ({ page }) => {
    const runningTask = {
      ...mockTasksByStatus.running[0],
      source_endpoint_id: 'ep-nfs-1',
      task_type: 'scan',
    }

    await setupApiMocks(page, {
      tasksByEndpoint: { 'ep-nfs-1': [runningTask] },
      executions: [],
    })
    await page.goto('/endpoints/ep-nfs-1')

    // running 时显示"取消扫描"红色按钮 + "扫描中"加载指示
    await expect(page.getByRole('button', { name: '取消扫描' })).toBeVisible()
    await expect(page.getByText('扫描中')).toBeVisible()
  })

  test('无扫描任务时扫描按钮可点击', async ({ page }) => {
    await setupApiMocks(page, {
      tasks: [],
      tasksByEndpoint: {},
      executions: [],
    })
    await page.goto('/endpoints/ep-nfs-1')

    const scanBtn = page.getByRole('button', { name: /扫描/ })
    await expect(scanBtn).toBeEnabled()
  })
})

// ============================================================
// TaskList — 不同状态显示不同操作按钮
// ============================================================

test.describe('TaskList 状态驱动的操作按钮', () => {
  // TaskList 操作列渲染为 <span>（非 <button>），用 getByText 定位
  test('pending 任务显示启动和删除，不显示取消', async ({ page }) => {
    await setupApiMocks(page, { tasks: mockTasksByStatus.pending })
    await page.goto('/tasks')

    const row = page.locator('tr', { has: page.getByText('scan-pending') })
    await expect(row.getByText('启动')).toBeVisible()
    await expect(row.getByText('删除')).toBeVisible()
    await expect(row.getByText('取消')).toBeHidden()
  })

  test('running 任务显示取消，不显示启动和删除', async ({ page }) => {
    await setupApiMocks(page, { tasks: mockTasksByStatus.running })
    await page.goto('/tasks')

    const row = page.locator('tr', { has: page.getByText('scan-running') })
    await expect(row.getByText('取消')).toBeVisible()
    await expect(row.getByText('启动')).toBeHidden()
    await expect(row.getByText('删除')).toBeHidden()
  })

  // completed 任务可以重新启动（canStart('completed') === true）
  test('completed 任务显示启动和删除，不显示取消', async ({ page }) => {
    await setupApiMocks(page, { tasks: mockTasksByStatus.completed })
    await page.goto('/tasks')

    const row = page.locator('tr', { has: page.getByText('scan-done') })
    await expect(row.getByText('启动')).toBeVisible()
    await expect(row.getByText('删除')).toBeVisible()
    await expect(row.getByText('取消', { exact: true })).toBeHidden()
  })

  test('failed 任务显示启动和删除', async ({ page }) => {
    await setupApiMocks(page, { tasks: mockTasksByStatus.failed })
    await page.goto('/tasks')

    const row = page.locator('tr', { has: page.getByText('scan-fail') })
    await expect(row.getByText('启动')).toBeVisible()
    await expect(row.getByText('删除')).toBeVisible()
  })
})

// ============================================================
// TaskDetail — 状态驱动按钮
// ============================================================

test.describe('TaskDetail 状态驱动按钮', () => {
  test('pending 任务详情页显示启动按钮', async ({ page }) => {
    await setupApiMocks(page, { tasks: mockTasksByStatus.pending })
    await page.goto('/tasks/t-pending')

    await expect(page.getByRole('button', { name: '启动' })).toBeVisible()
    await expect(page.getByRole('button', { name: '取消' })).toBeHidden()
  })

  test('running 任务详情页显示取消按钮', async ({ page }) => {
    await setupApiMocks(page, { tasks: mockTasksByStatus.running })
    await page.goto('/tasks/t-running')

    await expect(page.getByRole('button', { name: '取消' })).toBeVisible()
    await expect(page.getByRole('button', { name: '启动' })).toBeHidden()
  })
})

// ============================================================
// TaskCreate — 条件字段展示
// ============================================================

// TaskCreate 已改为 TaskList 页面内的弹窗（TaskCreateModal），默认类型为 sync
test.describe('TaskCreate 弹窗类型条件字段', () => {
  async function openCreateModal(page: import('@playwright/test').Page) {
    await setupApiMocks(page)
    await page.goto('/tasks')
    await page.getByRole('button', { name: '新建任务' }).click()
    await expect(page.locator('.n-modal')).toBeVisible()
  }

  test('默认 sync 类型显示目标端点和高级选项', async ({ page }) => {
    await openCreateModal(page)
    const modal = page.locator('.n-modal')

    // sync 是默认类型，高级选项应可见
    await expect(modal.getByText('带宽限速')).toBeVisible()
    await expect(modal.getByText('Block Size')).toBeVisible()
    await expect(modal.getByText('IOPS 限速')).toBeVisible()
    await expect(modal.locator('.n-form-item', { hasText: '目标迁移目标' })).toBeVisible()
  })

  test('切换 scan 类型隐藏目标端点和高级选项', async ({ page }) => {
    await openCreateModal(page)
    const modal = page.locator('.n-modal')

    // 切换到 scan
    await modal.locator('.n-select').first().click()
    await page.locator('.n-base-select-option', { hasText: '扫描' }).click()

    await expect(modal.getByText('带宽限速')).toBeHidden()
    await expect(modal.getByText('Block Size')).toBeHidden()
    await expect(modal.locator('.n-form-item', { hasText: '目标迁移目标' })).toBeHidden()
  })
})

// ============================================================
// TaskCreate — 表单验证
// ============================================================

test.describe('TaskCreate 弹窗表单验证', () => {
  test('未填必要字段时提交显示警告', async ({ page }) => {
    await setupApiMocks(page)
    await page.goto('/tasks')
    await page.getByRole('button', { name: '新建任务' }).click()

    const modal = page.locator('.n-modal')
    // 直接点创建，不填任何字段
    await modal.getByRole('button', { name: '创建' }).click()

    // 应出现 naive-ui message 警告
    await expect(page.locator('.n-message')).toBeVisible()
  })
})

// ============================================================
// SystemSettings — 保存按钮 isDirty 逻辑
// ============================================================

test.describe('SystemSettings 保存按钮状态', () => {
  test('页面加载后保存按钮可见', async ({ page }) => {
    await setupApiMocks(page)
    await page.goto('/settings')

    await expect(page.getByRole('button', { name: '保存' })).toBeVisible()
  })

  test('修改 DSN 后保存按钮仍可见', async ({ page }) => {
    await setupApiMocks(page)
    await page.goto('/settings')

    // DSN 输入框（通过 placeholder 或 value 匹配）
    const dsnInput = page.getByRole('textbox').first()
    await dsnInput.fill('http://newhost:8123')

    await expect(page.getByRole('button', { name: '保存' })).toBeVisible()
  })
})

test('路径分片入口按顺序回显和保存，清空后使用按任务分片', async ({ page }) => {
  await setupApiMocks(page)
  const origins = ['http://one:8123', 'http://two:8123', 'http://three:8123']
  const changes: unknown[] = []
  await page.route('**/api/v1/config', async (route) => {
    if (route.request().method() === 'PUT') {
      const { updates } = route.request().postDataJSON()
      changes.push(updates.find((item: { key: string }) => item.key === 'clickhouse_path_shard_dsns').value)
      return route.fulfill({ status: 204 })
    }
    await route.fulfill({ json: { items: [
      { key: 'clickhouse_mode', value: 'cluster' },
      { key: 'clickhouse_cluster', value: 'measure' },
      { key: 'clickhouse_path_shard_dsns', value: origins },
    ] } })
  })
  await page.goto('/settings')
  const endpoints = page.getByPlaceholder('每行一个 HTTP 入口，按分片 1、2、3 排列')
  await expect(endpoints).toHaveValue(origins.join('\n'), { timeout: 3000 })
  const save = page.getByRole('button', { name: '保存' })
  await endpoints.fill([origins[0], origins[0], origins[2]].join('\n'))
  await save.click()
  await expect(page.getByText('请按分片顺序填写三个不同的入口，或全部留空')).toBeVisible()
  expect(changes).toEqual([])
  await endpoints.fill(origins.join('\n'))
  await save.click()
  await expect.poll(() => changes.length).toBe(1)
  await endpoints.fill('')
  await save.click()
  await expect.poll(() => changes).toEqual([origins, ''])
})

test('清理中的任务保留报告并隐藏单条历史删除入口', async ({ page }) => {
  const task = { ...mockTasksByStatus.completed[0]!, status: 'deleting' as const }
  await setupApiMocks(page, { tasks: [task], executions: [{ ...mockExecutions[0]!, task_id: task.id }] })
  await page.goto(`/tasks/${task.id}`)
  await page.getByText('运行记录').click()
  const row = page.getByRole('row').filter({ hasText: '查看报告' })
  await expect(row).toBeVisible()
  await expect(row.getByText('删除', { exact: true })).toHaveCount(0)
})

test('配置加载失败后禁止保存和探测默认连接，重试成功后恢复', async ({ page }) => {
  await setupApiMocks(page)
  const writes: string[] = []
  let failed = false
  await page.route('**/api/v1/config', async (route) => {
    if (route.request().method() === 'PUT') writes.push('PUT')
    if (failed) return route.fallback()
    failed = true
    await route.fulfill({ status: 503, json: { error: '配置暂不可用' } })
  })
  page.on('request', (request) => {
    if (request.url().endsWith('/config/test-clickhouse')) writes.push('POST')
  })
  await page.goto('/settings')
  await expect(page.getByText('配置暂不可用')).toBeVisible()
  const save = page.getByRole('button', { name: '保存' })
  await expect(save).toBeDisabled({ timeout: 2000 })
  await expect(page.getByRole('button', { name: '测试连接' })).toBeDisabled()
  await page.getByText('日志设置').click()
  await expect(save).toBeDisabled()
  expect(writes).toEqual([])
  await page.getByRole('button', { name: '重新加载' }).click()
  await expect(save).toBeEnabled()
})

test('日志页仅提交日志等级，数据库页不覆盖日志', async ({ page }) => {
  await setupApiMocks(page)
  await page.goto('/settings')
  const save = page.getByRole('button', { name: '保存' })
  await expect(save).toBeEnabled()
  await page.getByText('日志设置').click()
  await page.locator('.n-select').click()
  await page.getByText('Debug', { exact: true }).click()
  async function submit() {
    const pending = page.waitForRequest(r => r.method() === 'PUT' && r.url().endsWith('/config'))
    await save.click()
    return (await pending).postDataJSON().updates
  }
  expect(await submit()).toEqual([{ key: 'log.level', value: 'debug' }])
  await page.getByText('数据库设置').click()
  const updates = await submit()
  expect(updates).toContainEqual(expect.objectContaining({ key: 'clickhouse_host' }))
  expect(updates.every(({ key }: { key: string }) => key.startsWith('clickhouse_'))).toBe(true)
})

for (const view of ['列表', '详情']) {
  test(`${view}删除清理中断后更新状态并允许重试`, async ({ page }) => {
    const task = { ...mockTasksByStatus.completed[0]! }
    await setupApiMocks(page, { tasks: [task] })
    let deleted = false
    await page.route(/\/api\/v1\/tasks(\?|$)/, route => route.fulfill({ json: deleted ? [] : [task] }))
    await page.route(`**/api/v1/tasks/${task.id}`, async route => {
      if (route.request().method() === 'GET') return route.fulfill({ json: task })
      if (route.request().method() !== 'DELETE') return route.fallback()
      if (task.status !== 'deleting') {
        task.status = 'deleting'
        return route.fulfill({ status: 500, json: { error: '清理中断' } })
      }
      deleted = true
      await route.fulfill({ status: 204 })
    })
    await page.goto(view === '列表' ? '/tasks' : `/tasks/${task.id}`)
    async function confirmDelete() {
      await page.getByText('删除', { exact: true }).first().click()
      await page.locator('.n-dialog').getByText('删除', { exact: true }).click()
    }
    await confirmDelete()
    await expect(page.getByText('清理中断')).toBeVisible()
    await expect(page.getByText('删除中', { exact: true })).toBeVisible()
    await expect(page.getByText('启动', { exact: true })).toHaveCount(0)
    await expect(page.getByText('编辑', { exact: true })).toHaveCount(0)
    await confirmDelete()
    await expect(page.getByText('任务已删除')).toBeVisible()
    await expect(page).toHaveURL(/\/tasks$/)
    await expect(page.getByText(task.name, { exact: true })).toHaveCount(0)
  })
}
