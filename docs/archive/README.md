# 历史资料

下列文档记录各自版本的设计、路径和验证范围。当前实现见[领域与代码导航](../architecture.md)，执行测试前请阅读[实验室指南](../../tests/lab/README.md)。

## 设计与调研

- [工作流图](workflow.html)保留旧版流程说明。
- 2026 年 7 月双进程流式传输的[设计](superpowers/specs/2026-07-08-dual-process-3part-streaming-design.md)和[实施计划](superpowers/plans/2026-07-08-dual-process-3part-streaming.md)供追溯设计取舍。

- [全量迁移优化方案](plans/2026-11-06-full-migration-optimization.html)保留当时的实现引用。
- [CIFS 性能计划](plans/cifs-sync-optimization.md)记录了挂载并发、目录缓存和 SMB 管线等候选优化。复用建议前，先对照当前 data-mover 和 SMB 依赖版本复测。
- [DiskTree 调研](research/2026-10-31-disktree-analysis.md)与[界面重建记录](research/2026-10-31-disktree-reconstruction.md)包含当时的设计取舍和界面截图。

## 验证记录

- [原生观察重构](validation/2026-11-06-native-observation-validation.md)
- [2026 年 11 月实验室验收](validation/lab-2026-11.md)
- [数据库重构对照报告](../perf/2026-11-06-db-refactor-ab.md)

原始报告和摘要保留在 [性能证据](../perf/evidence/)和[功能证据](../specs/evidence/)中。记录中的外部路径可能已随测试环境清理。
