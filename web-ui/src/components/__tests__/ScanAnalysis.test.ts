import { describe, expect, it } from 'vitest'
import { shallowMount } from '@vue/test-utils'
import ScanAnalysis from '../ScanAnalysis.vue'
import type { ExecutionStats, TaskProgressSnapshot } from '../../api/tasks'

const stats: ExecutionStats = {
  skipped_count: 2, scanned_files: 1, scanned_dirs: 9, total_bytes: 5,
  transferred_bytes: 5, error_count: 0, duration_secs: 1, avg_speed_bytes_per_sec: 5,
}
const progress: TaskProgressSnapshot = {
  ...stats, total_bytes: 29, elapsed_secs: 1, speed_bytes_per_sec: 5, skipped_count: 3, in_flight_bytes: 12,
}

describe('迁移跳过统计', () => {
  it('使用累计跳过数，并保留目录数和错误数的独立含义', async () => {
    const wrapper = shallowMount(ScanAnalysis, { props: {
      status: 'running', isRunning: true, taskType: 'sync', liveProgress: progress,
      scanStats: null, analyticsData: null, loadingAnalytics: false,
    } })
    expect(wrapper.get('[data-testid="live-copy-skips"]').text()).toContain('已跳过 3 个')
    expect(wrapper.get('[data-testid="live-copy-skips"]').text()).toContain('源端已保留')
    expect(wrapper.text()).toContain('逻辑数据量29 B')
    expect(wrapper.get('[data-testid="copy-in-flight-bytes"]').text()).toBe('12 B')
    expect(wrapper.get('[data-testid="copy-published-bytes"]').text()).toBe('5 B')
    await wrapper.setProps({ isRunning: false, status: 'completed', liveProgress: null, scanStats: stats })
    expect(wrapper.get('[data-testid="copy-skipped-count"]').text()).toBe('2 个')
    await wrapper.setProps({ scanStats: { ...stats, skipped_count: 0 } })
    expect(wrapper.get('[data-testid="copy-skipped-count"]').text()).toBe('0 个')
  })
})

describe('按任务结果展示统计', () => {
  const props = {
    status: 'completed', isRunning: false, liveProgress: null,
    analyticsData: null, loadingAnalytics: false,
  }

  it('校验分别展示缺失、差异和无法验证，不请求分布表', () => {
    const integrity = { passed: 8, missing: 2, mismatched: 3, unverified: 1, skipped: 0, fixed: 1, partially_fixed: 1, fix_failed: 0 }
    const wrapper = shallowMount(ScanAnalysis, {
      props: { ...props, taskType: 'integrity_check', scanStats: { ...stats, integrity } },
    })
    expect(wrapper.text()).toContain('目标缺失2')
    expect(wrapper.text()).toContain('不一致3')
    expect(wrapper.text()).toContain('无法验证1')
    expect(wrapper.text()).not.toContain('数据时间分布')
  })

  it('增量迁移区分清单和实际传输量，并列出四类变化', () => {
    const changes = { new: 1, changed: 2, deleted: 3, renamed: 4 }
    const wrapper = shallowMount(ScanAnalysis, {
      props: { ...props, taskType: 'sync', scanStats: { ...stats, transferred_bytes: 2, changes } },
    })
    expect(wrapper.text()).toContain('实际传输2 B')
    expect(wrapper.text()).toContain('新增1')
    expect(wrapper.text()).toContain('修改2')
    expect(wrapper.text()).toContain('删除3')
    expect(wrapper.text()).toContain('重命名4')
    expect(wrapper.text()).not.toContain('已迁移')
  })
})
