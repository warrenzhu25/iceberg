# Apache Iceberg（Java 主仓）中文核心背景速览与可提 PR 实战选题手册

> **编写日期**：2026-12-22  
> **适用仓库**：`apache/iceberg`（Java 主仓，本地路径：`/usr/local/google/home/warrenzhu/github/iceberg`）  
> **与本分支已有文档的关系**：你之前的 `deepdive` 分支已有英文架构深挖 [`ARCHITECTURE_DEEP_DIVE.md`](../ARCHITECTURE_DEEP_DIVE.md)。本文提供**通俗易懂的中文背景全景 + Java 主仓模块地图 + 5 个实查「0 Open PR（完全无人认领）」的高价值 PR 候选**，方便你快速上手向 Apache Iceberg 主仓提 PR。

---

## 第一章：Apache Iceberg（Java 主仓）核心背景与代码地图

### 1.1 为什么说 Java 主仓是 Iceberg 世界的“规范源头”？
`apache/iceberg`（Java）是整个 Iceberg 生态的参考实现与规范发源地，所有新特性（V3/V4 Deletion Vector、Puffin 统计、Spark 4.x / Flink 2.x 连接器、REST Catalog 协议、Compaction 维护服务）都率先在这里落地。

### 1.2 一图看懂 Java 主仓的核心模块（写 PR 去哪找代码）

```text
apache/iceberg/
├── api/            # 纯接口与规范模型：Schema, Types, PartitionSpec, SortOrder, Expressions, StructLikeWrapper
├── core/           # 核心引擎：BaseTransaction, SnapshotProducer, ManifestMergeManager, BaseCommitService,
│                   #          RewriteTablePathUtil, Puffin 读写, RESTCatalog, 元数据快照提交
├── parquet/        # Parquet 读写与谓词裁剪（Dictionary filter, MetricsEvaluator, Vectorized Reader）
├── orc/            # ORC 读写与谓词裁剪
├── spark/          # Spark 3.5 / 4.0 / 4.1 / 4.2 集成：SparkScan (CBO 统计), SparkWrite, SparkStructuredStreaming,
│                   #          RewriteDataFilesSparkAction (Compaction), Procedure
├── flink/          # Flink 1.20 / 2.x 集成：FlinkFilters (谓词下推), IcebergSource, IcebergSink
└── aws/ gcp/ azure/# 云厂商 FileIO 与 Catalog（S3FileIO, GlueCatalog, GCSFileIO, ADLSFileIO）
```

### 1.3 看懂下面 5 个 PR 必懂的 5 个核心概念（大白话版）
1. **Puffin 文件 & Spark CBO 统计**：Iceberg 把列级近似去重基数（NDV，Theta Sketch 算法）存在 `.puffin` 统计文件里。Spark 规划多表 Join 顺序时需要这些统计信息（CBO = Cost-Based Optimizer）。Spark 4.3 里只要开了 `spark.sql.cbo.planStats.enabled` 就能消费表统计，不必强制开全量 `spark.sql.cbo.enabled`。
2. **DV Puffin（Deletion Vector 存进 Puffin）**：Iceberg V3/V4 把行级删除位图（Deletion Vector）也存成 Puffin 文件里的 Blob。做表迁移（`RewriteTablePathUtil`，把表路径从桶 A 改写到桶 B）时，需要把 DV Puffin 文件里的路径引用重写一遍。
3. **`BaseCommitService` 与 `partial-progress`（分批提交 Compaction）**：对 100 TB 大表跑 `rewrite_data_files`（把海量小文件合并成大文件）可能要跑 2 小时。为了防止跑到第 119 分钟挂掉全白干，Iceberg 支持 `partial-progress.enabled=true`——每合并完一组文件就先提交一次进度。但**同一张表的多个提交必须串行排队**，否则自己跟自己撞乐观锁冲突！
4. **`FlinkFilters`（Flink 谓词下推翻译器）**：Flink SQL 的 `WHERE` 条件是 Flink 自己的表达式对象，必须由 `FlinkFilters` 翻译成 Iceberg 的 `Expressions`（如 `equal("meta.v", "alpha")`），Iceberg 才能拿去裁剪 Manifest 和 Parquet 文件。如果翻译器漏掉某类表达式，就会直接变成 `filter=[]`（**0% 裁剪，被迫全表扫描！**）。
5. **Java `equals` / `hashCode` 契约**：Java 规定“若 `a.equals(b) == true`，则 `a.hashCode() == b.hashCode()` 必须严格成立”。一旦违反，`PartitionSpec` / `SortOrder` / `StructLikeWrapper` 放进 `HashMap` 或 `HashSet` 里就会出现“明明相等却查不到、去重失败”的幽灵 Bug！

---

## 第二章：精选 5 个「无人认领（0 Open PR）」高价值 PR 候选

以下全部经 2026-12-22 实查 `apache/iceberg` Open Issues 与 Open PRs，**确认 0 个冲突 PR**（已自动过滤掉已有在途 PR 的 `#19670`/`#19644`/`#19628`/`#19604`/`#19558`/`#19555`/`#19484`）：

| 推荐序 | Issue | 模块 | 预估工作量 | 为什么强烈推荐你做 |
|---:|---|---|---:|---|
| **1（破冰首选）** | **`#19668`** | `spark` | **半天–1 天** | Spark CBO 统计上报开关对齐（`planStats.enabled`），改动极小、精准命中你的 Spark 强项 |
| **2（官方新手标）** | **`#15924`** | `core` (`good first issue`) | **1–2 天** | 把 DV Puffin 重写从全量进内存 `List` 改成流式写出降内存，官方打了 `good first issue`！ |
| **3（Core 并发大 Bug）** | **`#19653`** | `core` | **2–3 天** | `rewrite_data_files` 开启 `partial-progress` 时自己跟自己并发提交冲突，生产级真痛点！ |
| **4（Flink 性能大杀器）** | **`#19603`** | `flink` | **2–3 天** | Flink 嵌套 `ROW/STRUCT` 谓词完全不下推导致 **0% 文件裁剪**，修完直接消除全表扫描 |
| **5（API 经典修复）** | **`#19650` / `#19637`** | `api` | **1 天** | `PartitionSpec`/`SortOrder` 与 `StructLikeWrapper(Map)` 的 `equals`/`hashCode` 契约修复 |

---

### 候选 1（破冰首选）：`#19668` — Spark 开启 `planStats.enabled` 时也上报 Puffin 列统计
- **Issue 链接**：`https://github.com/apache/iceberg/issues/19668`
- **大白话痛点**：Spark 4.3（`SPARK-58315`）已经统一了统计信息开关：`cboEnabled || planStatsEnabled` 都会消费列统计。但 Iceberg 的 `SparkScan.estimateStatistics()` 仍写死只检查 `spark.sql.cbo.enabled`，导致只开 `planStats.enabled` 的用户拿不到 Puffin NDV 列统计！
- **大概怎么修**：在 `SparkScan`（覆盖对应 Spark 版本目录）将统计上报判断改为 `cboEnabled || planStatsEnabled`，补齐对应单测（验证只开 `planStats.enabled` 时能正确上报 NDV 统计）。
- **推荐理由**：改动小、逻辑清晰、社区刚需，最适合作为你在 `apache/iceberg` 的第一单！

### 候选 2（官方 `good first issue`）：`#15924` — 流式重写 DV Puffin 文件以降低内存压力
- **Issue 链接**：`https://github.com/apache/iceberg/issues/15924`
- **大白话痛点**：`RewriteTablePathUtil.rewriteDVFile` 目前重写 Deletion Vector Puffin 文件时，先把所有改写后的 Blob 全攒在一个内存 `List` 里，最后再一口气写盘——遇到大 DV 文件或 Blob 极多时会造成显著内存峰值（OOM 风险）。
- **大概怎么修**：重构 `rewriteDVFile`，打开输出 `PuffinWriter` 后逐个读取并改写 Blob、边改边写进输出流，不再把所有 Blob 缓存在内存 `List` 中（和你刚在 Sail 里做 Streaming I/O 的思想一模一样！），并补齐内存/大文件回归单测。

### 候选 3（高含金量 Core 并发 Bug）：`#19653` — `BaseCommitService` 分批提交并发冲突自相残杀
- **Issue 链接**：`https://github.com/apache/iceberg/issues/19653`
- **大白话痛点**：在生产上跑 `rewrite_data_files`（合并小文件）并开启 `partial-progress.enabled=true` 和 `max-concurrent-file-group-rewrites > 1` 时，`BaseCommitService.offer()` 会在多线程上**同时**调 `commitReadyCommitGroups()`——结果同一个 compaction 作业的两个分批提交撞到一起，自己跟自己报乐观锁冲突！从 1.6.1 一直潜伏到 1.12.0 最新版！
- **大概怎么修**：把 `commitReadyCommitGroups()` 的实际提交串行化（如单线程提交器或锁/状态机门控保证同一时刻最多一个 commit group 在提交，避免持锁阻塞其他文件组的重写计算），并写并发复现回归测试。

### 候选 4（Flink 0% 裁剪性能大 Bug）：`#19603` — Flink 谓词下推跳过嵌套 `ROW/STRUCT` 字段
- **Issue 链接**：`https://github.com/apache/iceberg/issues/19603`
- **大白话痛点**：在 Flink 2.3 + Iceberg 1.12 里查嵌套字段 `WHERE meta.v = 'alpha'` 时，`FlinkFilters` 不认识嵌套 `ROW/STRUCT` 字段引用，直接把整个过滤条件丢掉（`EXPLAIN` 显示 `filter=[]`），导致 **0% Manifest / Parquet 裁剪，强行全表扫描**！而 Iceberg 底层的 `Expressions` API 本身早就原生支持点号嵌套字段！
- **大概怎么修**：在 `FlinkFilters` 里补齐对嵌套 `ROW/STRUCT` 字段提取表达式（`GET` / nested `FieldReferenceExpression`）的递归路径拼装与 Iceberg Schema 字段校验，映射为 `Expressions.equal("meta.v", ...)` 等，并补齐 Flink SQL 计划与裁剪回归测试。

### 候选 5（API 纯净修复）：`#19650` & `#19637` — `equals` / `hashCode` 契约违反
- **Issue 链接**：`https://github.com/apache/iceberg/issues/19650`、`https://github.com/apache/iceberg/issues/19637`
- **大白话痛点**：
  - `#19650`：两个 `equals` 返回 `true` 的 `PartitionSpec` 或 `SortOrder` 可能算出不同的 `hashCode()`；
  - `#19637`：`StructLikeWrapper` 对含 `Map` 类型字段的记录违反了 `equals`/`hashCode` 契约。
- **大概怎么修**：修正对应类的 `hashCode()` 计算逻辑使其与 `equals()` 使用的规范化字段严格一致，补齐对照单测。

---

## 第三章：Java 主仓 vs Rust 仓，建议怎么配合发 PR？

| 维度 | `apache/iceberg-rust`（Rust） | `apache/iceberg`（Java） |
|---|---|---|
| **上手速度** | **极快**（你刚用 Rust/DataFusion 写了大量 Sail PR，零语言切换成本） | **快**（Gradle 构建略慢，但你的 Spark 背景看 `spark/` 和 `core/` 极顺手） |
| **最容易出彩的 PR** | `#3944` → `#3370` + `#3850` → `#3613` → **`#2376`（DataFusion Dynamic Filter）** | `#19668` → `#15924`（官方 `good first issue`）→ **`#19653`（Core 并发提交冲突）** |
| **和 Sail 的协同** | **极高**：在 `iceberg-rust` 做的 DataFusion / Parquet / Delete 优化和 Sail 生态完全互通 | **高**：看懂 Java 主仓规范（如 Spark Streaming/Puffin/Compaction）能直接指导 Sail 的对齐实现 |

**最爽的节奏建议**：先在 **`iceberg-rust` 用 `#3944` + `#3370` 速拿 2 个 PR**，同步在 **`iceberg` Java 主仓用 `#19668` 或 `#15924` 破冰首单**——两边齐头并进，两周就能在 Apache Iceberg 双仓都留下高质量贡献记录！
