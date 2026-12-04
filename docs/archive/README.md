# 归档文档

这里保存历史计划、审查记录和已被取代的 benchmark。归档文档**不代表当前代码**，只用于理解当时的决策和背景。当前文档从 [../README.md](../README.md) 开始。

## 归档规则

- 当前行为、配置、API 文档不要放这里；它们属于 `docs/` 的 current 区域。
- 归档文档顶部必须有 `> Status: archived` 或类似 banner，说明日期、原始范围和不保证与当前代码一致。
- 不修改归档文档里的历史数字；如果发现错误，在 `docs/archive/README.md` 加注，而不是改写原始记录。
- 新文档取代旧文档时，把旧文档移到这里，并在 [../README.md](../README.md) 的旧路径映射里登记。

## 索引

| 文件 | 内容 | 状态 |
| --- | --- | --- |
| [agent-refactor-2026-12.md](agent-refactor-2026-12.md) | Agent 高并发与横向扩展重构计划；包含 direct provider 迁移、run 生命周期、stream、容量模型。 | 历史计划，部分设计已落地 |
| [agent-concurrency-2026-12.md](agent-concurrency-2026-12.md) | Agent queue/claim 并发实验、batch claim、sweeper、usage buffer、fair scheduler baseline。 | 历史实验记录 |
| [im-hardening-2026-12.md](im-hardening-2026-12.md) | IM correctness/durability hardening review 和后续 scale gate。 | 历史审查 |
| [performance-report-2026-06.md](performance-report-2026-06.md) | 2026-06 单节点压力测试 baseline；已被 2026-11 报告取代。 | 历史报告 |

## 旧版本查看

旧文档仍可从 git 历史读取：

```bash
git show v1.0.0:docs/architecture.md
git log --oneline -- docs/
```

重构前的路径映射在 [../README.md](../README.md) 的“旧路径映射”一节。
