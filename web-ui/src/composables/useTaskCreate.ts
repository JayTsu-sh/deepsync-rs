import { ref, computed, watch } from 'vue'
import type { Endpoint } from '../api/endpoints'
import { listEndpoints } from '../api/endpoints'
import { listPaths } from '../api/paths'
import { createTask } from '../api/tasks'
import { getFilterFields } from '../api/filters'
import type { FilterField } from '../api/filters'
import type { ConditionGroup } from '../shared/condition-serializer'
import { serializeConditionGroups } from '../shared/condition-serializer'
import { needsDest, needsAdvancedOptions, taskTypeLabelMap } from '../shared/task-rules'

import { ValidationError } from '../shared/validation-error'
export { ValidationError }

export function useTaskCreate() {
  const form = ref({
    name: '',
    task_type: 'sync',
    source_endpoint_id: null as string | null,
    dest_endpoint_id: null as string | null,
    dest_path_id: null as string | null,
    enable_integrity_check: false,
    scan_resume: false,
    copy_resume: false,
    qos: '',
    block_size: '',
    iops: undefined as number | undefined,
    concurrency: 8,
  })

  const includeGroups = ref<ConditionGroup[]>([])
  const excludeGroups = ref<ConditionGroup[]>([])

  const endpoints = ref<Endpoint[]>([])
  const filterFields = ref<FilterField[]>([])
  const submitting = ref(false)

  const taskTypeOptions = Object.entries(taskTypeLabelMap).map(([value, label]) => ({ label, value }))

  const needDest = computed(() => needsDest(form.value.task_type))
  const showAdvanced = computed(() => needsAdvancedOptions(form.value.task_type))
  const showFilter = computed(() => form.value.task_type !== 'integrity_check')

  const endpointOptions = computed(() =>
    endpoints.value.map((e) => ({ label: `${e.name} (${e.endpoint_type_display})`, value: e.id })),
  )

  const sourceEndpoint = computed(() => endpoints.value.find((e) => e.id === form.value.source_endpoint_id) ?? null)
  const destEndpoint = computed(() => endpoints.value.find((e) => e.id === form.value.dest_endpoint_id) ?? null)

  const destPathOptions = ref<{ label: string; value: string }[]>([])
  const destPathError = ref('')
  const loadingPaths = ref(false)
  watch(
    () => (needDest.value ? form.value.dest_endpoint_id : null),
    async (id, _, onCleanup) => {
      form.value.dest_path_id = null
      destPathOptions.value = []
      destPathError.value = ''
      loadingPaths.value = !!id
      if (!id) return
      let current = true
      onCleanup(() => { current = false })
      try {
        const paths = await listPaths(id)
        if (current) destPathOptions.value = paths.map((path) => ({ label: path.sub_path, value: path.id }))
      } catch (error) {
        if (current) destPathError.value = error instanceof Error ? error.message : '加载目标子路径失败'
      } finally {
        if (current) loadingPaths.value = false
      }
    },
    { flush: 'sync' },
  )

  const sourceLabel = computed(() => (form.value.task_type === 'scan' ? '扫描目标' : '源迁移目标'))
  const sourcePlaceholder = computed(() => (form.value.task_type === 'scan' ? '选择扫描目标' : '选择源迁移目标'))

  async function fetchData() {
    const [eps, fields] = await Promise.all([listEndpoints(), getFilterFields()])
    endpoints.value = eps
    filterFields.value = fields
  }

  async function handleSubmit() {
    if (!form.value.name) throw new ValidationError('请填写任务名称')
    if (!form.value.source_endpoint_id) throw new ValidationError('请选择源端点')
    if (needDest.value && !form.value.dest_endpoint_id) throw new ValidationError('请选择目标迁移目标')

    const matchExpr = showFilter.value ? serializeConditionGroups(includeGroups.value) : ''
    const excludeExpr = showFilter.value ? serializeConditionGroups(excludeGroups.value) : ''

    submitting.value = true
    try {
      return await createTask({
        name: form.value.name,
        task_type: form.value.task_type,
        source_endpoint_id: form.value.source_endpoint_id,
        dest_endpoint_id: needDest.value ? form.value.dest_endpoint_id! : undefined,
        dest_path_id: needDest.value ? form.value.dest_path_id ?? undefined : undefined,
        config: {
          match_expr: matchExpr || undefined,
          exclude_expr: excludeExpr || undefined,
          enable_integrity_check: form.value.enable_integrity_check,
          scan_resume: form.value.task_type === 'scan' && form.value.scan_resume,
          copy_resume: form.value.task_type === 'sync' && form.value.copy_resume,
          qos: form.value.qos || undefined,
          block_size: form.value.block_size || undefined,
          iops: form.value.iops,
          concurrency: form.value.concurrency,
        },
      })
    } finally {
      submitting.value = false
    }
  }

  function resetForm() {
    form.value = {
      name: '',
      task_type: 'sync',
      source_endpoint_id: null,
      dest_endpoint_id: null,
      dest_path_id: null,
      enable_integrity_check: false,
      scan_resume: false,
      copy_resume: false,
      qos: '',
      block_size: '',
      iops: undefined,
      concurrency: 8,
    }
    includeGroups.value = []
    excludeGroups.value = []
  }

  return {
    form,
    includeGroups,
    excludeGroups,
    endpoints,
    filterFields,
    submitting,
    taskTypeOptions,
    needDest,
    showAdvanced,
    showFilter,
    sourceEndpoint,
    destEndpoint,
    endpointOptions,
    destPathOptions,
    destPathError,
    loadingPaths,
    sourceLabel,
    sourcePlaceholder,
    fetchData,
    handleSubmit,
    resetForm,
  }
}
