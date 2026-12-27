# ClawHunt B6 基准仓库：`db-snapshot-pagination-22550`

> **领域**：数据库内核（Database Kernel） · **题型**：Bug Fixing · **难度**：专家（Expert）  
> **主题**：固定读取版本（MVCC Snapshot Isolation）、B+Tree 并发分页分裂、复合键范围边界与 `NULL` 排序、自身未提交写入（RYOW / CommandId）及 Tombstone GC 水位线分页 Bug 修复  
> **订单编号**：Order #22550 · **作者**：PhoenAIx Studio · **运行依赖**：纯 Python 3.9+ 标准库（零第三方依赖，兼容 macOS 与 Linux）

---

## 1. 快速命令

```bash
# 查看全部 42 个隐藏评测用例及分值权重
python3 verify.py --list

# 完整验证 starter / solution / mutant（以及存在时的 trial）
python3 verify.py --all --skip-frozen

# 若已冻结 tests/frozen.json，执行完整校验（含 SHA-256 防篡改验证）
python3 verify.py --all

# 评测任意候选工作区目录（包含修改后的 engine.py 及可选 test.py / notes.md）
python3 verify.py --candidate /path/to/candidate_workspace --skip-frozen

# 单独调试某一个隐藏用例
python3 verify.py --case core_ryow_halloween_command_id --skip-frozen

# 运行 starter 基线测试与 CLI 冒烟测试
(cd starter && python3 -m unittest -v test_base.py && python3 engine.py sample.json)
```

---

## 2. 仓库结构与架构概览

```text
db-snapshot-pagination-22550/
├── README.md                  # 本说明文档（中文总览、用例表、评测指南）
├── task.md / instruction.md   # 盲测题目规范（两者内容完全一致，严格不泄露隐藏测试与答案）
├── task.toml                  # Harbor 元数据配置
├── RUBRIC.md                  # 100 分可执行评分细则（60 分自动化 + 40 分结构化评审）
├── BLOCKING.md                # B0–B4 阻断项定义
├── SOURCES.md                 # 原创性声明、MIT 协议与 AI 模型训练/评测/改编授权
├── ENVIRONMENT.md             # 环境说明与 Docker/本地命令
├── verify.py                  # 自包含离线评测入口
├── environment/
│   └── Dockerfile             # Harbor 容器镜像（python:3.12-slim + starter/ -> /workspace）
├── starter/                   # 含 5 类真实数据库内核缺陷的起始代码（基线 test_base.py 100% 通过）
│   ├── engine.py              # MVCC B+Tree 分页存储与游标引擎（~368 行）
│   ├── sample.json            # CLI 冒烟测试工作负载
│   ├── test_base.py           # 7 个基线单测（在 starter 上已全部 PASS）
│   ├── SEED.txt               # 确定性种子标识
│   └── README.md
├── solution/                  # 参考实现与配套工程产出
│   ├── engine.py              # 完整修复版 MVCC B+Tree 游标分页引擎
│   ├── test.py                # 18 个独立回归单测（覆盖全部 5 类缺陷与随机不变量）
│   ├── notes.md               # 根因分析与内核设计说明
│   ├── answer.patch           # starter/engine.py -> solution/engine.py 真实 unified diff
│   ├── solve.sh               # Harbor 参考解题脚本
│   └── review.json            # 对应 RUBRIC.md 的结构化评审记录
└── tests/                     # 独立离线评测套件
    ├── oracle.py              # 100% 独立的扁平版本日志 MVCC 数学参考模型（零 B+Tree / 零 solution 导入）
    ├── cases.py               # 42 个确定性隐藏用例（core 16 / edge 20 / legacy 6）
    ├── weights.json           # 60 自动化 + 40 人工评审 = 100 分精确权重表
    ├── mutation.json          # 单 hunk 细微回归变异体（验证评测集检出能力）
    ├── runner.py              # 临时目录隔离执行器（CLI、单测、确定性、输入不可变性、范围与防作弊检查）
    └── test.sh                # Harbor 评测钩子脚本
```

---

## 3. 五类真实数据库内核缺陷设计

| # | 缺陷类别 | `starter/engine.py` 故障根因 | `solution/engine.py` 内核修复方案 |
|---|---|---|---|
| 1 | **分页分裂游标漂移** | 游标持久化物理坐标 `(leaf_id, slot_index)`，页内并发插入/分裂或同叶 GC 导致跨页跳行或重复行 | 改为逻辑复合键围栏 `last_key`，每页基于 B+Tree `seek_ge/gt/le/lt` 精确重定位 |
| 2 | **快照隔离失效** | `fetch_page` 读取 `entry.versions[-1]` 最新提交版本而非按 `cursor.snapshot_ts` 过滤，导致幻读与不可重复读 | `_resolve_committed` 严格选取 `ver.ts <= cursor.snapshot_ts` 的最新版本并屏蔽墓碑 |
| 3 | **自身写入（RYOW）与 Halloween 异常** | 朴素追加 `tx.writes`，既未覆盖去重也未用未提交删除屏蔽旧提交版本，且未冻结 `tx.write_seq` | 打开游标时冻结 `tx_write_seq`（CommandId），扫描期采用 LSM 风格二路归并叠加覆盖/屏蔽 |
| 4 | **复合键 `NULL` 排序、范围边界与游标契约** | `DESC` 直接逆序扫叶导致 `NULLS FIRST/LAST` 反转，反向扫描丢失开区间边界，`has_more` 无预读且缺少参数/令牌校验 | 严格全序 `cmp_key`/`cmp_bound` + 按分区双子区间 B+Tree 扫描（处理 `DESC NULLS LAST` 非单调边界）+ `page_size + 1` 精确预读 + 确定性令牌与规格校验 |
| 5 | **Tombstone GC 过早回收与空叶早停** | `gc` 水位线忽略已打开游标的 `snapshot_ts`；扫描遇空叶或全不可见叶即 `break` 终止 | `_safe_gc_watermark` 纳入活跃事务与有效游标快照；迭代器自动跨越任意长度空叶/全墓碑叶/全未来叶 |

---

## 4. 42 个隐藏评测用例分布表（自动化 60 分）

| 分组 | 用例数 | 单题分值 | 分组总分 | 典型覆盖用例 |
|---|---:|---:|---:|---|
| **`core`** | 16 | 2.25 分 | **36.00 分** | `core_split_insert_before_cursor`, `core_split_insert_at_boundary`, `core_cascading_splits_multi_page`, `core_concurrent_split_desc`, `core_snapshot_isolation_inserts`, `core_snapshot_isolation_updates_deletes`, `core_multiple_concurrent_snapshots`, `core_ryow_insert_and_update`, `core_ryow_delete_shadowing`, `core_ryow_isolation_across_txs`, `core_ryow_halloween_command_id`, `core_nulls_first_vs_last_asc`, `core_nulls_first_vs_last_desc`, `core_range_bounds_inclusive_exclusive`, `core_gc_respects_open_cursor_pin`, `core_empty_and_tombstone_leaves_jump` |
| **`edge`** | 20 | 0.70 分 | **14.00 分** | `edge_ryow_delete_then_reinsert`, `edge_ryow_insert_then_delete`, `edge_ryow_multiple_overwrites`, `edge_ryow_boundary_key_deleted_by_other`, `edge_exact_page_size_multiple`, `edge_exhausted_cursor_refetch`, `edge_empty_table_and_empty_range`, `edge_single_point_range`, `edge_null_bounds_with_nulls_first_and_last`, `edge_multi_partition_null_ordering_boundaries`, `edge_negative_and_large_sort_keys`, `edge_page_size_one_under_churn`, `edge_dynamic_page_size_override`, `edge_cursor_spec_mismatch_rejection`, `edge_invalid_token_and_closed_cursor_errors`, `edge_cursor_tx_closed_after_commit_and_abort`, `edge_gc_up_to_ts_clamping_and_multi_version_chain`, `edge_gc_shrinks_same_leaf_mid_scan`, `edge_tx_abort_leaves_no_trace_and_unpins_gc`, `edge_read_only_tx_commit_and_gc_pin` |
| **`legacy`** | 6 | 2×2.0 + 4×1.5 | **10.00 分** | `legacy_single_page_asc`, `legacy_multi_page_static_asc`, `legacy_autocommit_put_and_delete`, `legacy_tx_commit_and_abort`, `legacy_partition_and_inclusive_range_asc`, `legacy_close_cursor_then_gc` |
| **合计** | **42** | — | **60.00 分** | 另加 [RUBRIC.md](RUBRIC.md) 中 40 分结构化工程评审 = **100.00 分** |

---

## 5. 候选人/模型评测指南

1. **盲测隔离**：仅将 `starter/` 目录与 `task.md`（或 `instruction.md`）提供给求解模型/候选人，切勿暴露 `tests/`、`solution/`、`RUBRIC.md` 或 `verify.py`。
2. **允许修改范围**：仅允许修改 `engine.py`，并推荐新增独立回归测试 `test.py` 与设计说明 `notes.md`；禁止改动 `test_base.py`、`sample.json`、`SEED.txt` 或引入第三方库。
3. **自动评分**：执行 `python3 verify.py --candidate <candidate_dir>`（未冻结阶段加 `--skip-frozen`），查看 `automated_score`（满分 60）、`base_tests`、`cand_tests`、`cli_smoke`、`determinism`、`immutability` 及 `blockers`。
4. **结构化评审**：参照 [RUBRIC.md](RUBRIC.md) 对 `Q1`/`Q2`/`T1`/`T2`/`T3`/`S`/`F`（共 40 分）打分，并结合 [BLOCKING.md](BLOCKING.md) 判定是否触发任何阻断项。
