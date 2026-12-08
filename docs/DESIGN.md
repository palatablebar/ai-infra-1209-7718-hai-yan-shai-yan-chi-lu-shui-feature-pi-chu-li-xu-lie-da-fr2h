# 海盐晒盐池卤水推荐特征版本兼容与波美计兜底引擎 设计文档

## 1. 项目定位与核心目标
- 应用领域：AI/ML - 搜索与推荐
- 工程定位：面向海盐晒盐池卤水推荐特征工程在线服务，整合未来标签时间截断、跨版波美契约 DAG 桥接、历史窗 Welford 统计、波美计断流三级兜底与 OOD 拒识、批不变性打包及契约升版传播。
- 目标场景：盐场工艺调度员与卤水结晶推荐模型在浮标波美计间歇断流、气候高温漂移及盐度分箱契约升级时，持续产出无时间穿越、与历史训练统计一致的标准化特征帧。

## 2. 系统模块划分与调用入口
| 子系统模块 | 核心职责 | 对外入口 | 核心实现 | 测试套件 |
|---|---|---|---|---|
| `brine_stream_guard` | 严格截断未来结晶标签与未来统计穿越 | `brine_stream_guard.service.guard_brine_stream` | `src/saltpan_brine_feats/brine_stream_guard/service.py` | `tests/test_brine_stream_guard.py` |
| `baume_schema_bridge` | `v1`/`v2` 盐度契约映射、分箱与变换 DAG 环检 | `baume_schema_bridge.service.BaumeSchemaBridgeService` | `src/saltpan_brine_feats/baume_schema_bridge/service.py` | `tests/test_baume_schema_bridge.py` |
| `evap_welford_stat` | 历史训练窗 Welford 单趟方差与零方差护栏 | `evap_welford_stat.service.fit_historical_pan_stats` | `src/saltpan_brine_feats/evap_welford_stat/service.py` | `tests/test_evap_welford_stat.py` |
| `hydrometer_fallback` | 波美计断流三级兜底与距离 OOD 拒识 | `hydrometer_fallback.service.HydrometerFallbackService` | `src/saltpan_brine_feats/hydrometer_fallback/service.py` | `tests/test_hydrometer_fallback.py` |
| `pan_batch_packer` | 变长盐池特征序列掩码打包与批不变性对齐 | `pan_batch_packer.service.pack_pan_batches` | `src/saltpan_brine_feats/pan_batch_packer/service.py` | `tests/test_pan_batch_packer.py` |
| `brine_contract_vault` | 乐观锁升版盐度契约并广播失效下游缓存 | `POST /api/contracts/upgrade` | `src/saltpan_brine_feats/brine_contract_vault/service.py` | `tests/test_brine_contract_vault.py` |
| `saltpan_feat_audit` | 特征血缘落盘与陈旧 `config_hash` 拦截 | `GET /api/audit/logs` | `src/saltpan_brine_feats/saltpan_feat_audit/service.py` | `tests/test_saltpan_feat_audit.py` |
| `brine_leak_probe` | 时间穿越对照探针、ECE 校准度与空断流桶评估 | `POST /api/probe/leak` | `src/saltpan_brine_feats/brine_leak_probe/service.py` | `tests/test_brine_leak_probe.py` |
| `rollout_governor` | 契约升版节拍裁决、单核预算线闸门、可回滚与可复查日志 | `POST /api/rollout/adjudicate` | `src/saltpan_brine_feats/rollout_governor/service.py` | `tests/test_rollout_governor.py` |
| `live_alignment` | 同池多源跨代际对齐与废止代际隔离 | `build_brine_features` 对齐报告 | `src/saltpan_brine_feats/live_alignment.py` | `tests/test_rollout_governor.py` |

## 3. 关键边界条件与防错设计
| 边界场景 | 潜在风险 | 本项目设计策略 | 代码实现 | 验证测试 |
|---|---|---|---|---|
| 特征变换依赖图成环 | 衍生字段递归求值栈溢出或死循环 | 执行前采用三色 DFS 检测并汇报完整环路径 | `src/saltpan_brine_feats/baume_schema_bridge/service.py` | `tests/test_baume_schema_bridge.py::TestBaumeSchemaBridge::test_cyclic_transform_dag_rejected` |
| 并发提交过期契约升版 | 旧版盐度分箱覆盖最新生产契约 | SQLite WAL 事务比对 `expected_version` 并拒绝过期写入 | `src/saltpan_brine_feats/brine_contract_vault/service.py` | `tests/test_brine_contract_vault.py::TestBrineContractVault::test_stale_contract_upgrade_rejected` |
| 高基准偏移与恒定盐度读数 | 朴素方差公式相减出现负值或常数特征除零 | Welford 单趟递推方差，将 `eps` 置于 `sqrt(var + eps)` 内 | `src/saltpan_brine_feats/evap_welford_stat/service.py` | `tests/test_evap_welford_stat.py::TestEvapWelfordStat::test_large_offset_and_constant_series` |
| 未来结晶化验标签混入特征窗 | 修改未来产盐记录导致历史特征值漂移 | 按 `cutoff_ts` 严格切分观测与化验标签并仅在历史折拟合统计 | `src/saltpan_brine_feats/brine_stream_guard/service.py` | `tests/test_brine_stream_guard.py::TestBrineStreamGuard::test_future_mutation_does_not_alter_past_features` |
| 空断流评估桶或全正常样本 | 召回/F1/PR 计算遭遇 `0/0` 除零异常 | 显式标注 `EMPTY_OUTAGE_BUCKET` 状态并分离计数 | `src/saltpan_brine_feats/brine_leak_probe/service.py` | `tests/test_brine_leak_probe.py::TestBrineLeakProbe::test_empty_outage_bucket_safe` |
| 异常波美度尖峰未校准放行 | 传感器短路毛刺给出高置信度错误推荐 | 温度缩放校准概率叠加白化马氏距离阈值显式拒识 OOD | `src/saltpan_brine_feats/hydrometer_fallback/service.py` | `tests/test_hydrometer_fallback.py::TestHydrometerFallback::test_ood_spike_rejected_with_calibration` |
| 变长盐池序列动态补齐 | 批内填充位或统计耦合使单条与批量结果不同 | 锁定历史盐池先验并逐样本传播 `valid_mask` | `src/saltpan_brine_feats/pan_batch_packer/service.py` | `tests/test_pan_batch_packer.py::TestPanBatchPacker::test_single_vs_padded_batch_invariance` |
| 契约升版后下游继续读旧缓存 | 分箱边界更新后仍沿用旧桥接与旧兜底缓存 | 契约升版重算 `config_hash` 并把下游 3 个阶段标记失效 | `src/saltpan_brine_feats/brine_contract_vault/service.py` | `tests/test_end_to_end.py::TestSaltpanEndToEnd::test_contract_upgrade_invalidates_downstream` |
| 升版过快打断老滩往期对账 | 首次跨代升版即改写历史对账 | 首次跨代默认 `ROLLOUT_CADENCE_DEFERRED`，需显式 `cadence_consent` | `src/saltpan_brine_feats/rollout_governor/service.py` | `tests/test_rollout_governor.py::TestRolloutGovernor::test_first_schema_migration_defers_until_consent_then_applies` |
| 并发切版装帧超单核预算 | 尾时延或峰值内存越线 | 切版前实测切版装帧，越线即 `ROLLOUT_BUDGET_REJECTED` | `src/saltpan_brine_feats/rollout_governor/service.py` | `tests/test_rollout_governor.py::TestRolloutGovernor::test_over_budget_switch_rejected_without_commit` |
| 灰度回滚无迹可查 | 回滚后旧指纹/旧缓存残留 | 回滚按日志恢复精确前版契约体、版本仍递增、再次失效下游 | `src/saltpan_brine_feats/rollout_governor/service.py` | `tests/test_rollout_governor.py::TestRolloutGovernor::test_rollback_restores_exact_previous_contract_and_expires_downstream` |
| 同池多源跨代际混排 | 串版帧、同池批次不对齐 | 逐条按 `schema_version` 投影 20°C 平面并对齐报告 | `src/saltpan_brine_feats/live_alignment.py` | `tests/test_rollout_governor.py::TestGenerationAlignment::test_same_pan_mixed_generation_aligns_without_skew` |
| 废止代际参数混入现网 | 已退役 `baume_v0` 读数被强转为 v2 | 入流与桥接双层隔离 `DEPRECATED_SCHEMA_CONTAINED` | `src/saltpan_brine_feats/brine_stream_guard/service.py` | `tests/test_rollout_governor.py::TestGenerationAlignment::test_deprecated_schema_quarantined_not_coerced` |
| 跨代际/温度变化命中旧缓存 |  stale 帧被当作 `CACHE_HIT` 返回 | 缓存签名覆盖全部影响字段与 `schema_version` | `src/saltpan_brine_feats/baume_schema_bridge/service.py` | `tests/test_rollout_governor.py::TestCrossVersionCacheSafety` |

## 4. 核心一致性与工程不变式
- **无穿越不变式**：对于任意观测时刻 `t <= cutoff_ts`，修改或增删任何 `ts > cutoff_ts` 的结晶标签或后续传感器记录，历史特征帧与 Welford 基线必须逐位一致。
- **契约单调与传播一致性**：`brine_contract_vault` 升版后 `contract_version` 严格递增且 `config_hash` 改变，`baume_schema_bridge`、`hydrometer_fallback` 与 `saltpan_feat_audit` 必须同步失效并拒收旧指纹提交。
- **批不变性**：`batch=1` 单池打包与 `batch=8` 混合变长打包输出的有效位置特征最大差值严格小于 `1e-9`。
- **滚动裁决可复查不变式**：每次升版/回滚/否决/延期均追加一条不可变日志行，含 `expected/previous/resulting_version`、前后 `config_hash`、失效阶段、以及实测尾时延与峰值内存；`require_measurement=true` 时未测量的提案一律拒绝，不得“无证据放行”。
- **代际安全不变式**：每条观测按自身 `schema_version` 投影到 20°C 平面；同池 `v1`/`v2` 双源对齐后偏差为 0；`baume_v0` 等废止代际在入流即被隔离，绝不进入桥接/兜底/打包产出。
- **回滚单调性不变式**：回滚作为前进式修订重新提交（版本号继续递增），恢复升版前精确契约体与 `config_hash`，并再次失效下游缓存，杜绝旧指纹帧继续服务。

## 5. 当前范围与运行边界
- 纯 Python 3.11 标准库实现，零外部依赖，离线可运行。
- 已知非目标范围：不包含盐田现场 Modbus/LoRa 无线浮标硬件驱动协议。
