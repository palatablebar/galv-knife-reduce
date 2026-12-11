# 工程规格与验收契约（`galv_knife_reduce`）

## 1. 运行环境与依赖边界

- Python 版本：`>= 3.11`，仅使用 Python 3.11 标准库。
- `requirements.txt` 与 `pyproject.toml` 均声明零第三方依赖。
- 存储引擎：内置 `sqlite3`，磁盘路径自动启用 `PRAGMA journal_mode=WAL` 与 `PRAGMA synchronous=NORMAL`，单元测试默认使用 `:memory:` 或临时目录。

## 2. 数值正确性与不变量规格

| 规格项 | 约束条件 | 责任模块 |
| --- | --- | --- |
| 五态切批与重排等价 | 逐条、微批、合批、随机乱序、多分片及填充掩码模式间均值/方差/参数步进最大绝对误差 `<= 1e-12` | `airknife_shard_agg`, `coating_param_step`, `coating_parity_suite` |
| 大基线防抵消 | 锌层读数叠加 `1e8` 级基准偏移时，方差与 z-score 保持双精度有效位且永不为负或 `NaN` | `zinc_gauge_align`, `airknife_shard_agg` |
| 零方差与空区段保护 | 恒定读数区段返回 `zscore = 0.0` 与 `zero_variance_guarded = True`；空/全掩码区段返回有限零统计 | `zinc_gauge_align` |
| 掩码与焊缝零贡献 | `is_padding=True`、`is_weld_seam=True`、`mask_valid=False` 或缺失哨兵帧对均值、方差、参数步进与异常权重贡献严格为 `0` | `strip_coil_intake`, `airknife_shard_agg`, `dross_anomaly_gate` |
| 因果水位截断 | `frame.ts_ms > watermark_ms` 的未来帧严格阻断，不参与任何下游统计 | `strip_coil_intake` |
| 极端置信分稳定归一 | `dross_logit` 处于 `[-1200, +1200]` 区间时，有效槽位权重和为 `1.0` 且无 `NaN`/`Inf` | `dross_anomaly_gate` |
| 策略版本一致与隔离 | 策略切换或回滚通过 `BEGIN IMMEDIATE` 乐观锁保护，旧版提交抛冲突异常，参数累加器强制清空隔离 | `galv_policy_store`, `coating_param_step`, `coordinator` |
| 迟到分片撤回等价 | 撤回任一已合并分片后的区段均值与方差，与直接归约剩余分片的结果误差 `<= 1e-12` | `airknife_shard_agg`, `galv_policy_store` |
| 流式内存复杂度 | 流式处理 `N` 与 `2N` 帧时仅保留 O(Zones) 累加器状态，无平方级历史缓存增长 | `airknife_shard_agg`, `coating_parity_suite` |

## 3. SQLite WAL 数据表规格

1. `galv_policies`：主键 `version`，记录目标克重、基线偏置、额定风压、额定狭缝、锌渣 z-score 阈值、步长、裁剪上限、衰减系数与激活标志 `is_active`。
2. `coil_shards`：主键 `batch_id`，外键关联 `galv_policies(version)`，记录分片标识、水位、有效帧数、隔离卷数、确定性摘要 `digest`、序列化负载及撤回标志 `retracted`。
3. `coating_audit_rows`：自增主键 `row_id`，记录 `POLICY_BOOTSTRAP`、`BATCH_COMMIT`、`IDEMPOTENT_REPLAY`、`SHARD_RETRACT`、`POLICY_SWITCH`、`POLICY_ROLLBACK` 审计事件。

## 4. CLI 与 HTTP 契约

### 4.1 CLI 子命令

- `demo`：运行合成钢卷全链路与五态等价检查，输出 JSON 诊断摘要，通过返回退出码 `0`。
- `bench --items N --batches B`：输出吞吐（`throughput_items_per_sec`）、P95 批次时延（`p95_batch_latency_ms`）及 `tracemalloc` 峰值内存比。
- `fault-replay`（别名 `fuzz`）：执行五态对拍、幂等重放、乐观锁冲突、迟到分片撤回与回滚隔离校验，全部通过返回退出码 `0`。
- `serve --host H --port P`：启动 HTTP 服务。

### 4.2 HTTP 状态码约定

- `200 OK`：正常查询、批次提交（含幂等重放）、策略切换/回滚及分片撤回。
- `400 Bad Request`：JSON 解析失败、缺少必填字段或同一 `batch_id` 携带冲突摘要。
- `404 Not Found`：路由不存在、目标策略版本不存在或待撤回 `batch_id` 不存在。
- `409 Conflict`：乐观锁版本号冲突或旧版累加器越权提交。

## 5. 二期演进验收预留项

- 混合动态微批打包对齐需补充跨规格 `packing_group_id` 五态对拍测试，要求组间零串扰且同组误差 `<= 1e-12`。
- 灰度影子回滚隔离需支持双版本并行 `shadow_policy_version` 审计对比而不修改主参数累加器状态。**该项已落地**于 `switch_adjudication.ShadowTrialRunner` 与 `coordinator.run_shadow_trial`：影子流水线使用全新 `CoatingParamStepper` 与私有合并态，返回 `live_isolation.before/after` 指纹（生效版本、合并 digest/计数、参数快照完全相等），并写入 `SHADOW_TRIAL` 审计。
- 自适应离群分片降权需保证降权因子变动可通过增量对账快照重演复现。

## 6. 薄边严控换牌裁决与回滚还原契约（本期交付）

### 6.1 事故序列与裁决门限

`switch_adjudication.GradeSwitchAdjudicator` 对同一确定性换牌时间线比较三种程序，默认门限（`AdjudicationConfig`）：

| 门 | 判据 | 默认值 |
| --- | --- | --- |
| 附着量达标 | 换牌后评估窗口内区段-周期 `|coating-target| <= 2.0 g/m²` 占比 ≥ 0.95，且平均绝对偏差 ≤ 1.5 g/m² | `coating_tolerance_gsm=2.0` / `coating_pass_rate_min=0.95` / `coating_mean_abs_dev_max_gsm=1.5` |
| 过吹率达标 | 命令风压 > 40.0 kPa 或狭缝 < 1.02 mm 的区段-周期占比 ≤ 0.02 | `overblow_rate_max=0.02`、`overblow_pressure_limit_kpa=40.0`、`gap_floor_mm=1.02` |
| 换牌耗时 | `(trial_window_cycles + ramp_cycles) * coil_period_ms` ≤ 现网基线 `6 * 60_000 = 360_000 ms` | `baseline_switch_cycles=6`、`coil_period_ms=60_000` |
| 峰值内存 | 单程序 tracemalloc 峰值 ≤ 256 KiB，且 N→2N 增长比 ≤ 3.0（流式仅保留 O(Zones) 状态与 3 周期边部证据） | `peak_memory_limit_kib=256`、`memory_growth_ratio_max=3.0` |

默认裁决结果固定为：`fast_cut` 附着合格率 0.685、过吹率 5.56%（拒收，复现事故）；`long_window` 双质量全优但耗时 780 s > 360 s（拒收）；`adaptive_gated` 合格率 1.000、过吹率 0、耗时 300 s、内存达标（**唯一可行，入选**）。裁决输出 `SwitchVerdict`（含每方案 `ModeEvaluation`、中文结论 `conclusion_lines` 与 Markdown 渲染），经 `STRATEGY_ADJUDICATION` 审计留痕，并由 CLI `adjudicate` 写出 `reports/grade_switch_verdict.json` 与 `docs/SWITCH_ADJUDICATION_CONCLUSION.md`。

### 6.2 回滚还原与并发拒收

- 策略 `publish_policy`/`rollback_policy` 必须在事务切换与累加器 `reset_for_policy` 之后，从 `coil_shards` 重建目标版本全部 `retracted=0` 分片的完整聚合态；分片负载新增 `shard_state`（`ShardAggregateBatch.to_state_dict` 全字段），旧版仅含快照的负载经 `from_payload` 降级重建，不得抛错。
- 回滚后 `merged_state` 的 `total_active_count` 与 digest 必须等于回滚前该版本已提交分片的规范归约结果（实测 digest 字符串一致、均值/方差差 ≤ 1e-12）；其他版本未撤回分片仍保留在 WAL 中且计入 `list_active_shards()` 全量结果。
- 回滚后追加的乱序分片续跑、以及对 WAL 还原分片的撤回，与直接归约剩余分片的最大均值/方差误差 ≤ 1e-12。
- 协调器级 `RLock` + 存储 `BEGIN IMMEDIATE` 乐观锁保证：8 线程并发以同一 `expected_version` 发布时恰有 1 个成功、7 个抛 `OptimisticVersionConflictError`；HTTP 映射为 `409 version_conflict`。
- `POST /api/v1/galvanizing/switch/acceptance` 执行 15 项检查的 `SwitchAcceptanceReport`，全部通过返回 200 且 `passed=true`。
