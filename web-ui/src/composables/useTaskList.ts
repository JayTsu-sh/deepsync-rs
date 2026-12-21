import { ref, computed } from 'vue'
import type { MigrationTask } from '../api/tasks'
import { useTaskRefresh } from './taskRequests'
import { listTasks } from '../api/tasks'
import { deleteTaskWithRecovery } from './deleteTaskWithRecovery'

export function useTaskList() {
  const tasks = ref<MigrationTask[]>([])
  const loading = ref(false)
  const searchQuery = ref('')

  const filteredTasks = computed(() => {
    const q = searchQuery.value.trim().toLowerCase()
    if (!q) return tasks.value
    return tasks.value.filter((t) => t.name.toLowerCase().includes(q))
  })

  const { start, refreshFailed, reload } = useTaskRefresh(fetchTasks)
  let lastLoad = 0
  async function fetchTasks() {
    const load = ++lastLoad
    loading.value = true
    try {
      const current = await listTasks()
      if (load === lastLoad) tasks.value = current
    } finally {
      if (load === lastLoad) loading.value = false
    }
  }

  async function removeTask(id: string) {
    await deleteTaskWithRecovery(id, reload)
    await reload()
  }

  return { start, refreshFailed, reload, tasks, loading, searchQuery, filteredTasks, removeTask }
}
