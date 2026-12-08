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
| `CYCLIC_TRANSFORM_DAG` | `transform_dag` 存在自引用或依赖环 | 拒绝执行桥接并输出完整环路径 |
| `FALLBACK_TIER1_REFRACT` | 主波美计断流，由折光仪换算兜底 | 输出有效特征并标注 `TIER_1` |
| `FALLBACK_TIER2_LAG` | 主波美计断流，由同池历史序列衰减插补 | 输出有效特征并标注 `TIER_2` |
| `FALLBACK_TIER3_BASELINE` | 主波美计断流且无滞后记录，回退阶段基线 | 输出基线特征并标注 `TIER_3` |
| `OOD_HYDROMETER_REJECTED` | 极端毛刺或统计距离超过 `ood_mahalanobis_threshold` | 触发 OOD 拒识，隔离高置信错误放行 |
| `STALE_CONTRACT_VERSION` | 升版请求 `expected_version != current_version` | 事务回滚并拒收过期升版 |
| `STALE_CONFIG_HASH` | 下游阶段或审计落盘携带陈旧 `config_hash` | 强制缓存失效重算或拒绝入库 |
| `EMPTY_OUTAGE_BUCKET` | 探测样本中不存在断流/OOD 正例 | 安全返回 `0.0` 召回并单独统计空桶 |
