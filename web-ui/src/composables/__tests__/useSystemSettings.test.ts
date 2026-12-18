import { expect, it, vi } from 'vitest'
import { getConfig, testClickhouse, updateConfig } from '../../api/config'
import { useSystemSettings } from '../useSystemSettings'

vi.mock('../../api/config', () => ({ getConfig: vi.fn(), testClickhouse: vi.fn(), updateConfig: vi.fn() }))

it('分片校验失败不提交，接口失败保留原始错误并恢复保存按钮', async () => {
  const settings = useSystemSettings()
  vi.mocked(getConfig).mockResolvedValueOnce({ items: [] })
  await settings.fetchSettings()
  settings.clickhouseMode.value = 'cluster'
  settings.pathShardDsns.value = 'http://a http://a http://b'
  await expect(settings.saveSettings('db')).rejects.toMatchObject({ name: 'ValidationError' })
  expect(updateConfig).not.toHaveBeenCalled()
  settings.pathShardDsns.value = 'http://a http://b http://c'
  const failure = new Error('配置未保存')
  vi.mocked(updateConfig).mockRejectedValueOnce(failure)
  await expect(settings.saveSettings('db')).rejects.toBe(failure)
  expect(settings.saving.value).toBe(false)
})

it('加载成功前拒绝提交，日志设置不受未保存的分片错误影响', async () => {
  vi.mocked(updateConfig).mockClear()
  const settings = useSystemSettings()
  await settings.saveSettings('db')
  await settings.saveSettings('log')
  expect(updateConfig).not.toHaveBeenCalled()
  vi.mocked(getConfig).mockResolvedValueOnce({ items: [{ key: 'log.level', value: 'trace' }] })
  await settings.fetchSettings()
  expect(settings.logLevel.value).toBe('trace')
  settings.clickhouseMode.value = 'cluster'
  settings.pathShardDsns.value = 'http://one'
  await Promise.all([settings.saveSettings('log'), settings.saveSettings('log')])
  expect(updateConfig).toHaveBeenCalledTimes(1)
  expect(updateConfig).toHaveBeenCalledWith([{ key: 'log.level', value: 'trace' }])
})

it('仅修改密码时保留原始主机名和显式端口 80', async () => {
  const settings = useSystemSettings()
  vi.mocked(getConfig).mockResolvedValueOnce({ items: [
    { key: 'clickhouse_host', value: 'DB' },
    { key: 'clickhouse_port', value: 80 },
  ] })
  await settings.fetchSettings()
  settings.clickhousePassword.value = 'new'
  await settings.saveSettings('db')
  expect(updateConfig).toHaveBeenLastCalledWith(expect.arrayContaining([
    { key: 'clickhouse_host', value: 'DB' },
    { key: 'clickhouse_port', value: 80 },
    { key: 'clickhouse_password', value: 'new' },
  ]))
})

it.each([
  ['http://db', 'http://db:8123', 8123],
  ['http://db:80/', 'http://db:80', 80],
] as const)('连接测试与保存使用同一入口 %s', async (input, dsn, port) => {
  const settings = useSystemSettings()
  vi.mocked(getConfig).mockResolvedValueOnce({ items: [] })
  vi.mocked(testClickhouse).mockResolvedValueOnce({ success: true, message: 'ok' })
  await settings.fetchSettings()
  settings.dsn.value = input
  await settings.checkConnection()
  await settings.saveSettings('db')
  expect(testClickhouse).toHaveBeenLastCalledWith(expect.objectContaining({ dsn }))
  expect(updateConfig).toHaveBeenLastCalledWith(expect.arrayContaining([
    { key: 'clickhouse_host', value: 'db' },
    { key: 'clickhouse_port', value: port },
  ]))
})

it.each([
  'https://db:8443', 'http://db/path', 'http://user@db', 'http://db?x', 'http://db#x',
  'http://db:0', 'http://db:65536', 'db:8123',
])('无法保存的入口 %s 不发起连接测试或更新', async input => {
  vi.clearAllMocks()
  const settings = useSystemSettings()
  vi.mocked(getConfig).mockResolvedValueOnce({ items: [] })
  await settings.fetchSettings()
  settings.dsn.value = input
  await expect(settings.checkConnection()).rejects.toMatchObject({ name: 'ValidationError' })
  expect(settings.connStatus.value).toBe('unknown')
  await expect(settings.saveSettings('db')).rejects.toMatchObject({ name: 'ValidationError' })
  expect(testClickhouse).not.toHaveBeenCalled()
  expect(updateConfig).not.toHaveBeenCalled()
})

it('静默检测晚返回时保留手动检测结果，编辑连接后清除结果', async () => {
  const settings = useSystemSettings()
  let finish!: (result: { success: boolean; message: string }) => void
  vi.mocked(testClickhouse).mockImplementationOnce(() => new Promise(resolve => { finish = resolve }))
  const old = settings.checkConnection(true)
  vi.mocked(testClickhouse).mockResolvedValueOnce({ success: true, message: 'ok' })
  await settings.checkConnection()
  finish({ success: false, message: 'late failure' })
  await old
  expect(settings.connStatus.value).toBe('ok')
  settings.clickhousePassword.value = 'changed'
  expect(settings.connStatus.value).toBe('unknown')
})
