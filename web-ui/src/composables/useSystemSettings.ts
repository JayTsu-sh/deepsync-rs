import { ValidationError } from '../shared/validation-error'
import { ref, watch } from 'vue'
import { getConfig, testClickhouse, updateConfig } from '../api/config'

export function useSystemSettings() {
  const loadState = ref<'loading' | 'ready' | 'failed'>('loading')
  const saving = ref(false)
  const testing = ref(false)
  const dsn = ref('http://localhost:8123')
  const clickhouseDatabase = ref('default')
  const clickhouseMode = ref<'single' | 'cluster'>('single')
  const clickhouseCluster = ref('')
  const pathShardDsns = ref('')
  const clickhouseUser = ref('default')
  const clickhousePassword = ref('')
  const clickhouseBatchSize = ref(100000)
  const connStatus = ref<'unknown' | 'ok' | 'fail'>('unknown')

  const logLevel = ref('info')

  function parseDsn(input: string): { host: string; port: number } {
    const address = input.trim()
    // URL 会将主机名转成小写并省略 :80，数据库归属需要保留原始主机名和显式端口。
    const match = /^http:\/\/(\[[\da-f:.]+\]|[^\s:/\\?#@]+)(?::(\d+))?\/?$/i.exec(address)
    if (!match?.[1] || !URL.canParse(address) || Number(match[2]) === 0) {
      throw new ValidationError('请输入有效的 http://主机[:端口]，不支持凭据、路径、查询参数或片段')
    }
    return { host: match[1], port: Number(match[2] ?? 8123) }
  }

  function buildDsn(host: string, port: number): string {
    return `http://${host}:${port}`
  }

  async function fetchSettings() {
    loadState.value = 'loading'
    try {
      const config = await getConfig()
      const configMap = new Map<string, any>()
      for (const item of config.items) configMap.set(item.key, item.value)

      const host = (configMap.get('clickhouse_host') as string) || 'localhost'
      const port = (configMap.get('clickhouse_port') as number) || 8123
      dsn.value = buildDsn(host, port)
      clickhouseUser.value = (configMap.get('clickhouse_user') as string) || 'default'
      clickhousePassword.value = (configMap.get('clickhouse_password') as string) || ''
      clickhouseDatabase.value = (configMap.get('clickhouse_database') as string) || 'default'
      clickhouseMode.value = configMap.get('clickhouse_mode') === 'cluster' ? 'cluster' : 'single'
      clickhouseCluster.value = (configMap.get('clickhouse_cluster') as string) || ''
      const origins = configMap.get('clickhouse_path_shard_dsns')
      pathShardDsns.value = Array.isArray(origins) ? origins.join('\n') : ''
      clickhouseBatchSize.value = (configMap.get('clickhouse_batch_size') as number) || 100000
      logLevel.value = (configMap.get('log.level') as string) || 'info'
      loadState.value = 'ready'
    } catch (error) {
      loadState.value = 'failed'
      throw error
    }
  }

  function databaseUpdates() {
    const origins = clickhouseMode.value === 'cluster' ? pathShardDsns.value.trim().split(/\s+/).filter(Boolean) : []
    if (origins.length && (origins.length !== 3 || new Set(origins).size !== 3)) {
      throw new ValidationError('请按分片顺序填写三个不同的入口，或全部留空')
    }
    const { host, port } = parseDsn(dsn.value)
    return [
      { key: 'clickhouse_host', value: host },
      { key: 'clickhouse_port', value: port },
      { key: 'clickhouse_user', value: clickhouseUser.value },
      { key: 'clickhouse_password', value: clickhousePassword.value },
      { key: 'clickhouse_database', value: clickhouseDatabase.value },
      { key: 'clickhouse_mode', value: clickhouseMode.value },
      { key: 'clickhouse_cluster', value: clickhouseMode.value === 'cluster' ? clickhouseCluster.value.trim() : '' },
      { key: 'clickhouse_path_shard_dsns', value: origins.length ? origins : '' },
      { key: 'clickhouse_batch_size', value: clickhouseBatchSize.value },
    ]
  }

  async function saveSettings(section: 'db' | 'log') {
    if (loadState.value !== 'ready' || saving.value) return
    saving.value = true
    try {
      await updateConfig(section === 'db' ? databaseUpdates() : [{ key: 'log.level', value: logLevel.value }])
      return true
    } finally {
      saving.value = false
    }
  }

  let probe = 0
  watch([dsn, clickhouseUser, clickhousePassword, clickhouseDatabase], () => {
    probe++
    testing.value = false
    connStatus.value = 'unknown'
  }, { flush: 'sync' })

  async function checkConnection(silent = false) {
    const current = ++probe
    testing.value = !silent
    connStatus.value = 'unknown'
    try {
      const { host, port } = parseDsn(dsn.value)
      const result = await testClickhouse({
        dsn: buildDsn(host, port),
        username: clickhouseUser.value,
        password: clickhousePassword.value,
        database: clickhouseDatabase.value,
      })
      if (current !== probe) return
      connStatus.value = result.success ? 'ok' : 'fail'
      return result
    } catch (error) {
      if (current !== probe) return
      if (!(error instanceof ValidationError)) connStatus.value = 'fail'
      throw error
    } finally {
      if (current === probe) testing.value = false
    }
  }

  return {
    loadState, saving, testing, dsn, clickhouseDatabase, clickhouseMode, clickhouseCluster,
    pathShardDsns, clickhouseUser, clickhousePassword, clickhouseBatchSize, connStatus,
    logLevel, fetchSettings, saveSettings, checkConnection,
  }
}
