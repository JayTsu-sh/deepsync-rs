<script setup lang="ts">
import { ValidationError } from '../shared/validation-error'
import { NButton, NForm, NFormItem, NInput, NInputNumber, NSelect, NTag, useMessage } from 'naive-ui'
import { onMounted, ref } from 'vue'
import { useSystemSettings } from '../composables/useSystemSettings'
import PageHeader from '../components/PageHeader.vue'

const message = useMessage()
const {
  loadState, saving, testing, dsn, clickhouseDatabase, clickhouseMode, clickhouseCluster,
  pathShardDsns, clickhouseUser, clickhousePassword, clickhouseBatchSize, connStatus,
  logLevel, fetchSettings, saveSettings, checkConnection,
} = useSystemSettings()
const activeTab = ref<'db' | 'log'>('db')

const clickhouseModeOptions = [
  { label: '单机', value: 'single' },
  { label: '集群', value: 'cluster' },
]
const logLevelOptions = [
  { label: 'Info', value: 'info' },
  { label: 'Debug', value: 'debug' },
  { label: 'Trace', value: 'trace' },
]

async function handleSave() {
  try {
    if (await saveSettings(activeTab.value)) message.success('保存成功')
  } catch (e: any) {
    if (e instanceof ValidationError) message.warning(e.message)
    else message.error(e.message || '保存失败')
  }
}

async function handleTest() {
  try {
    const result = await checkConnection()
    if (!result) return
    result.success ? message.success('连接成功') : message.error(result.message || '连接失败')
  } catch (e: any) {
    if (e instanceof ValidationError) message.warning(e.message)
    else message.error(e.message || '连接失败')
  }
}

async function loadSettings() {
  try {
    await fetchSettings()
  } catch (e: any) {
    message.error(e.message || '获取设置失败')
    return
  }
  // 静默检查只更新连接状态。
  void checkConnection(true).catch(() => {})
}

onMounted(loadSettings)
</script>

<template>
  <div>
    <PageHeader title="系统设置" />

    <div class="bg-white border border-gray-200 rounded-lg shadow-sm overflow-hidden max-w-2xl">
      <NButton v-if="loadState === 'failed'" @click="loadSettings">重新加载</NButton>
      <div class="flex border-b border-gray-200">
        <button
          class="px-5 py-3 text-sm font-medium transition-colors border-b-2 -mb-px"
          :class="
            activeTab === 'db'
              ? 'text-blue-600 border-blue-500 font-semibold'
              : 'text-gray-500 border-transparent hover:text-blue-600'
          "
          @click="activeTab = 'db'"
        >
          数据库设置
        </button>
        <button
          class="px-5 py-3 text-sm font-medium transition-colors border-b-2 -mb-px"
          :class="
            activeTab === 'log'
              ? 'text-blue-600 border-blue-500 font-semibold'
              : 'text-gray-500 border-transparent hover:text-blue-600'
          "
          @click="activeTab = 'log'"
        >
          日志设置
        </button>
      </div>

      <div v-if="activeTab === 'db'" class="px-6 py-5">
        <NForm :disabled="loadState !== 'ready'" label-placement="left" label-width="100">
          <NFormItem label="主入口状态">
            <NTag v-if="connStatus === 'ok'" type="success" size="small">连接成功</NTag>
            <NTag v-else-if="connStatus === 'fail'" type="error" size="small">连接失败</NTag>
            <NTag v-else type="default" size="small">未检测</NTag>
          </NFormItem>
          <NFormItem label="DSN"><NInput v-model:value="dsn" placeholder="http://localhost:8123" /></NFormItem>
          <NFormItem label="数据库名"><NInput v-model:value="clickhouseDatabase" placeholder="default" /></NFormItem>
          <NFormItem label="部署模式"><NSelect v-model:value="clickhouseMode" :options="clickhouseModeOptions" /></NFormItem>
          <NFormItem v-if="clickhouseMode === 'cluster'" label="集群名称"><NInput v-model:value="clickhouseCluster" placeholder="必填，例如 clickhouse" /></NFormItem>
          <NFormItem v-if="clickhouseMode === 'cluster'" label="路径分片">
            <div class="w-full">
              <NInput v-model:value="pathShardDsns" type="textarea" :rows="3" placeholder="每行一个 HTTP 入口，按分片 1、2、3 排列" />
              <p class="text-sm">请使用独立新库和三分片双副本集群，每片两路写入。留空按任务分片。切换布局时须同时切换数据库。</p>
            </div>
          </NFormItem>
          <NFormItem label="用户名"><NInput v-model:value="clickhouseUser" placeholder="default" /></NFormItem>
          <NFormItem label="密码"
            ><NInput
              v-model:value="clickhousePassword"
              type="password"
              show-password-on="click"
              placeholder="请输入密码"
          /></NFormItem>
          <NFormItem label="批量大小">
            <NInputNumber
              v-model:value="clickhouseBatchSize"
              :min="1"
              :max="1000000"
              :show-button="false"
              class="w-[200px]"
              placeholder="100000"
            />
          </NFormItem>
          <NFormItem :show-label="false">
            <div class="flex gap-3 justify-end">
              <NButton :disabled="loadState !== 'ready'" :loading="testing" @click="handleTest">测试连接</NButton>
              <NButton type="primary" :disabled="loadState !== 'ready'" :loading="saving" @click="handleSave">保存</NButton>
            </div>
          </NFormItem>
        </NForm>
      </div>

      <div v-if="activeTab === 'log'" class="px-6 py-5">
        <NForm :disabled="loadState !== 'ready'" label-placement="left" label-width="100">
          <NFormItem label="日志级别">
            <NSelect v-model:value="logLevel" :options="logLevelOptions" class="w-[200px]" />
          </NFormItem>
          <NFormItem :show-label="false">
            <div class="flex gap-3 justify-end">
              <NButton type="primary" :disabled="loadState !== 'ready'" :loading="saving" @click="handleSave">保存</NButton>
            </div>
          </NFormItem>
        </NForm>
      </div>
    </div>
  </div>
</template>
