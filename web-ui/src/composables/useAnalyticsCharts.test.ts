import { expect, it } from 'vitest'
import { fileTypeLabel } from './useAnalyticsCharts'

it('distinguishes the remainder from a real suffix and labels estimates', () => {
  const entry = { ext: '(others)', count: 1, total_size: 0 }
  expect(fileTypeLabel(entry)).toBe('.(others)')
  expect(fileTypeLabel({ ...entry, is_other: true })).toBe('其他')
  expect(fileTypeLabel({ ...entry, ext: '(无扩展名)' })).toBe('.(无扩展名)')
  expect(fileTypeLabel({ ...entry, ext: '' })).toBe('(无扩展名)')
  expect(fileTypeLabel({ ...entry, ext: 'jpg', approximate: true })).toBe('.jpg（近似）')
})
