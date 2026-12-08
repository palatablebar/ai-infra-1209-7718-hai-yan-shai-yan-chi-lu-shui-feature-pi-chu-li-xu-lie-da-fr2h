> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 海盐晒盐池卤水推荐特征版本兼容与波美计兜底引擎

面向海盐晒盐场卤水调度与结晶推荐系统的纯 Python 3.11 标准库后端引擎，提供未来结晶标签防穿越隔离、多代盐度特征契约桥接与有向无环拓扑检查、Welford 稳健统计、波美计断流三级兜底与 OOD 拒识、批不变性打包及契约升版传播。

## 目录结构

- `src/saltpan_brine_feats/saltpan_store.py`：SQLite WAL 契约版本库、阶段缓存失效记录与原子快照导出
- `src/saltpan_brine_feats/pipeline.py`：卤水特征装配、契约升版与泄漏探测编排入口
- `src/saltpan_brine_feats/cli.py`：CLI 子命令（`demo`、`degraded`、`featurize`、`contract-upgrade`、`probe`）
- `src/saltpan_brine_feats/server.py`：`ThreadingHTTPServer` 与 `dispatch()` 路由器
- `src/saltpan_brine_feats/brine_stream_guard/`：时序截断与未来结晶化验标签防穿越过滤
- `src/saltpan_brine_feats/baume_schema_bridge/`：跨代波美度契约桥接、分箱与变换 DAG 环检测
- `src/saltpan_brine_feats/evap_welford_stat/`：基于历史训练窗的 Welford 在线均值方差归约
- `src/saltpan_brine_feats/hydrometer_fallback/`：波美计断流三级兜底与距离/能量 OOD 拒识
- `src/saltpan_brine_feats/pan_batch_packer/`：变长盐池序列掩码打包与批不变性推理对齐
- `src/saltpan_brine_feats/brine_contract_vault/`：盐度契约升版、乐观锁与 `config_hash` 广播失效
- `src/saltpan_brine_feats/saltpan_feat_audit/`：特征血缘台账落盘与过期契约指纹拒绝
- `src/saltpan_brine_feats/brine_leak_probe/`：时间穿越、ECE 校准度与空断流桶安全探测

## 快速运行

```bash
PYTHONPATH=src python3 -m saltpan_brine_feats.cli demo
PYTHONPATH=src python3 -m saltpan_brine_feats.cli degraded
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```
