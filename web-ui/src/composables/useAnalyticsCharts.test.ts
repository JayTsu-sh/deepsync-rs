import { expect, it } from 'vitest'
import { ref } from 'vue'
import { fileTypeLabel, useAnalyticsCharts } from './useAnalyticsCharts'

it('distinguishes the remainder from a real suffix and labels estimates', () => {
  const entry = { ext: '(others)', count: 1, total_size: 0 }
  expect(fileTypeLabel(entry)).toBe('.(others)')
  expect(fileTypeLabel({ ...entry, is_other: true })).toBe('其他')
  expect(fileTypeLabel({ ...entry, ext: '(无扩展名)' })).toBe('.(无扩展名)')
  expect(fileTypeLabel({ ...entry, ext: '' })).toBe('(无扩展名)')
  expect(fileTypeLabel({ ...entry, ext: 'jpg', approximate: true })).toBe('.jpg（近似）')
})

it('keeps the estimated ranking and the remainder last in size mode', () => {
  const charts = useAnalyticsCharts(ref({
    file_type_distribution: [
      { ext: 'late', total_size: 1, count: 1, approximate: true },
      { ext: 'early', total_size: 12, count: 2, approximate: true },
      { ext: '(others)', total_size: 7, count: 3, approximate: true, is_other: true },
    ],
    time_distribution: [],
    size_distribution: [],
  }), ref(null))
  expect(charts.usageBarOption.value?.yAxis.data).toEqual(['其他（近似）', '.early（近似）', '.late（近似）'])
  expect(charts.usageBarOption.value?.series[0].data).toEqual([7, 12, 1])
  charts.viewMode.value = 'count'
  expect(charts.usageBarOption.value?.series[0].data).toEqual([3, 1, 2])
})
