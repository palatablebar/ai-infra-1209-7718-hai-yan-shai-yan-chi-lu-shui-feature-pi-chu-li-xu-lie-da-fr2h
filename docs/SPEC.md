# 海盐晒盐池卤水推荐特征版本兼容与波美计兜底引擎 规格契约

## 1. 特征契约与公式

### 1.1 卤水观测帧 (`BrineObservation`)
- `pan_id: str`：盐池编号（如 `"PAN-E01"`）
- `pan_stage: str`：`"evap_primary" | "concentrator" | "crystallizer"`
- `obs_ts: int`：Unix 秒级观测时间戳
- `schema_version: str`：`"baume_v1" | "baume_v2"`
- `raw_baume: float | None`：原始波美度读数（断流时为 `None` 或传感器离线标记）
- `brine_temp_c: float`：卤水温度（摄氏度）
- `wind_mps: float` / `solar_wm2: float`：气象蒸发驱动指标
- `future_harvest_yield_kg: float | None` / `label_ts: int | None`：结晶收获标签（严格受 `cutoff_ts` 隔离）

### 1.2 温度补偿波美度与盐度转换
- 温度补偿公式（参考温度 $20^\circ\text{C}$）：
  $$\text{Bé}_{20} = \text{Bé}_{\text{raw}} + 0.045 \cdot (T - 20.0)$$
- 盐度近似转换（$\text{g/L}$）：
  $$S = 10.6 \cdot \text{Bé}_{20} + 0.18 \cdot \text{Bé}_{20}^2$$
- 蒸发驱动指数：
  $$I_{\text{evap}} = \frac{S}{100.0} \cdot (1 + 0.12 \cdot v_{\text{wind}}) \cdot \left(0.5 + \frac{R_{\text{solar}}}{800.0}\right)$$

### 1.3 三级断流兜底与 OOD 拒识门限
1. **Tier-1（旁路折光仪交叉换算）**：当主浮标波美计断流但 `refractometer_brix` 有效时，按 $\text{Bé}_{\text{est}} = 0.55 \cdot \text{Brix}$ 兜底。
2. **Tier-2（同池历史滞后指数衰减插补）**：存在历史有效观测时，$\text{Bé}_{\text{est}} = \alpha \cdot \text{Bé}_{\text{last}} + (1 - \alpha) \cdot \mu_{\text{stage}}$。
3. **Tier-3（盐池阶段历史 Welford 基线兜底）**：无近期滞后记录时回退至 `evap_welford_stat` 历史均值 $\mu_{\text{stage}}$。
- **OOD 距门限**：白化标准差距离 $d = \sqrt{\sum_k \left(\frac{x_k - \mu_k}{\sqrt{\sigma_k^2 + \varepsilon}}\right)^2 / K}$，若 $d > \tau_{\text{ood}}$ 或物理越界（$\text{Bé}_{20} < 0$ 或 $> 35$），触发 `OOD_HYDROMETER_REJECTED`。

### 1.4 误差容限与不可变约定
- Welford 方差相对 `Decimal` 参考值误差 $< 10^{-9}$。
- 单条与变长拼批打包输出误差 $< 10^{-9}$。

## 2. 退化与诊断原因码
| 原因码 | 触发场景 | 处理策略 |
|---|---|---|
| `FUTURE_LABEL_LEAK_BLOCKED` | 观测携带 `label_ts > cutoff_ts` 或未来时间戳记录 | 剥离未来标签并隔离超前观测，记录计数 |
| `FUTURE_OBS_QUARANTINED` | 观测 `obs_ts > cutoff_ts` | 隔离超前观测，不进入历史窗 |
| `CYCLIC_TRANSFORM_DAG` | `transform_dag` 存在自引用或依赖环 | 拒绝执行桥接并输出完整环路径 |
| `FALLBACK_TIER1_REFRACT` | 主波美计断流，由折光仪换算兜底 | 输出有效特征并标注 `TIER_1` |
| `FALLBACK_TIER2_LAG` | 主波美计断流，由同池历史序列衰减插补 | 输出有效特征并标注 `TIER_2` |
| `FALLBACK_TIER3_BASELINE` | 主波美计断流且无滞后记录，回退阶段基线 | 输出基线特征并标注 `TIER_3` |
| `OOD_HYDROMETER_REJECTED` | 极端毛刺或统计距离超过 `ood_mahalanobis_threshold` | 触发 OOD 拒识，隔离高置信错误放行 |
| `STALE_CONTRACT_VERSION` | 升版请求 `expected_version != current_version` | 事务回滚并拒收过期升版 |
| `STALE_CONFIG_HASH` | 下游阶段或审计落盘携带陈旧 `config_hash` | 强制缓存失效重算或拒绝入库 |
| `EMPTY_OUTAGE_BUCKET` | 探测样本中不存在断流/OOD 正例 | 安全返回 `0.0` 召回并单独统计空桶 |
| `DEPRECATED_SCHEMA_CONTAINED` | 观测携带已废止代际（`baume_v0`） | 隔离该观测，阻止废止版参数进入现网产出 |
| `UNKNOWN_SCHEMA_CONTAINED` | 观测携带无法识别的代际 | 隔离该观测并记录告警 |
| `CONTRACT_UPGRADED` | 滚动裁决判定可立即升版 | 提交升版并广播失效下游 3 阶段缓存 |
| `ROLLOUT_CADENCE_DEFERRED` | 首次跨代升版尚需往期对账确认，或竞态落后于更新版本 | 暂不提交，写日志，待显式 `cadence_consent` 或重试 |
| `ROLLOUT_BUDGET_REJECTED` | 切版装帧尾时延或峰值内存超单核预算线，或要求测量却未测量 | 拒绝提交，写日志并保留预算证据 |
| `ROLLOUT_VALIDATION_REJECTED` | 合并后契约体违反不变式 | 拒绝提交，写日志 |
| `CONTRACT_ROLLED_BACK` | 对已生效升版执行回滚 | 恢复上一版契约体并再次失效下游缓存 |

## 3. 契约滚动裁决（`rollout_governor`）

契约升版不再"谁先提交谁生效"，而由 `rollout_governor` 按固定优先级裁决，并把每次裁决落为可复查日志行（`brine_rollout_journal`）：

1. **校验优先**：合并后契约体违反分箱单调、`lag_decay_alpha∈[0,1]`、OOD 门限为正等不变式时一律 `ROLLOUT_VALIDATION_REJECTED`。
2. **单核预算线**：对代表性切版装帧执行一次 `measure_switch_frame`，实测尾时延与峰值内存；超出 `max_tail_latency_ms` / `max_peak_memory_mb` 即 `ROLLOUT_BUDGET_REJECTED`。`require_measurement=true` 时未测量同样拒绝。
3. **对账节拍**：首次把某盐池阶段切到新生代（`active_schema != target_schema`）且 `requires_past_reconciliation=true` 时，默认 `ROLLOUT_CADENCE_DEFERRED`，直到操作员显式 `cadence_consent`，避免"启用新契约提速结晶预判"打断老滩往期对账。回滚至旧代际不受此限。
4. **乐观锁节拍**：提交竞态落后于更新版本时 `ROLLOUT_CADENCE_DEFERRED`，绝不覆盖。
5. **回滚**：任一 `APPLIED` 日志可按 `journal_id` 回滚。回滚从 `contract_revisions` 读取升版前**精确**契约体，作为一次前进式修订重新提交（版本号仍严格递增），并再次失效下游缓存，`config_hash` 回到升版前指纹。

### 3.1 同池多源代际对齐（`live_alignment`）
- 每条观测保留显式 `schema_version`，经 `schema_math` 统一投影到 20°C 参考面，**不猜测代际**。
- 同一 `pan_id` 同时出现 v1/v2 源时输出 `SAME_PAN_MIXED_GENERATION` 并对齐到同一平面（同源物理值偏差应为 0）。
- 各阶段期望代际由 `STAGE_SOURCE_POLICY` + 契约 `active_schema` 决定；部署策略 `stage_source_policy` 覆盖优先，避免误报越界。
- 已废止代际（`baume_v0`）在入流与桥接两层双重隔离（`DEPRECATED_SCHEMA_CONTAINED`），废止版参数不得混入现网产出。

### 3.2 批内连续性
跨 `cutoff_ts` 混排的同一盐池序列（历史读数与超前读数并存）标记 `PAST_RECONCILIATION_BROKEN`，防止往期对账被静默视为连续。

### 3.3 缓存键代际安全
`baume_schema_bridge` 与 `hydrometer_fallback` 的缓存签名覆盖全部影响结果的字段（含温度/风速/日照/折光仪读数与 `schema_version`），跨代际或仅温度变化的帧不会被误判为 `CACHE_HIT`。
