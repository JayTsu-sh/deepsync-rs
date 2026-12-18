import { deleteTask } from '../api/tasks'

export async function deleteTaskWithRecovery(id: string, refresh: () => Promise<void>) {
  try {
    await deleteTask(id)
  } catch (error) {
    // 删除可能在清理前被拒，也可能已经提交 deleting，以服务端状态为准。
    await refresh().catch(cause => console.warn('删除失败后刷新任务状态失败:', cause))
    throw error
  }
}
