> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 海峡客滚轮渡配载推荐特征升版兼容与潮位兜底引擎 (`ferry_berth_feats`)

面向轮渡码头调度员的车辆配载特征流处理引擎，纯 Python 3.11 标准库实现（零第三方运行时依赖）。提供严格时序因果防穿越截断、多代吃水/轴载/跳板坡角契约桥接与派生图环路检测、Welford 单趟潮汐遥测归约、三级潮位计断流兜底与 OOD 异常拒判、批不变配载特征帧打包、SQLite WAL 乐观锁契约升版回滚与缓存联动失效、SHA-256 哈希链溯源原子导出，以及离线 PSI/KS 漂移与校准探针。

## 目录结构

```text
├── configs/
│   ├── ferry_contract.json          # 默认吃水契约与分箱配置
│   └── berth_baselines_seed.json    # 航线潮位历史基线与邻近浮标拓扑
├── docs/
│   ├── DESIGN.md                    # 系统设计与工程不变式说明
│   └── SPEC.md                      # 数据契约、数学公式与错误码规范
├── sample_data/
│   ├── dirty_roro_manifest_stream.json
│   ├── outage_tide_telemetry.json
│   └── drift_calibration_eval.json
├── src/ferry_berth_feats/
│   ├── roro_stream_guard/           # 因果时间点截断与未来延误标签隔离
│   ├── draft_schema_bridge/         # v1/v2/v3 吃水/轴载/坡角桥接与派生 DAG 环检
│   ├── tide_welford_stat/           # 单趟 Welford 潮位与涌浪标准化
│   ├── gauge_outage_mux/            # 实测 -> 邻近浮标 -> 航线基线三级兜底与 OOD 门限
│   ├── stow_batch_packer/           # 掩码批不变打包 + 潮位派生对齐 + 紧凑内存路径 + 发布闸门
│   ├── voyage_tide_guard/           # 同航次潮位修订 CAS、SQLite WAL 持久化与哈希链依据
│   ├── release_scope_arbiter/       # 放行范围裁定、证据链台账与分块重算计划
│   ├── ferry_contract_vault/        # WAL 乐观锁契约版本库与缓存失效联动
│   ├── roro_feat_audit/             # SHA-256 哈希链溯源与原子 JSON 导出
│   ├── ferry_drift_probe/           # 离线 PSI/KS 漂移与校准评测探针
│   ├── fault_replay.py              # 确定性对抗故障回放（CLI fuzz/fault-replay）
│   ├── contract_wal_db.py           # SQLite WAL 持久化与阻塞路径降级兜底
│   ├── pipeline.py                  # 端到端编排（含发布闸门/航次 CAS/范围裁定治理尾）
│   ├── cli.py                       # JSON CLI：demo/run、degraded、featurize、contract、probe、bench、fuzz、scope
│   └── server.py                    # 标准库 ThreadingHTTPServer HTTP API
└── tests/                           # unittest 单元测试与端到端回归套件
```

## 快速运行

# 运行全部测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
# 或（仓库根 conftest.py 已把 src 加入路径）
python3 -m pytest -q
```

### CLI 子命令

```bash
# 健康演练场景（完整特征流水线；demo 的 run 为别名）
PYTHONPATH=src python3 -m ferry_berth_feats.cli demo

# 潮位计断流与脏数据退化场景
PYTHONPATH=src python3 -m ferry_berth_feats.cli degraded

# 对指定输入报文执行特征化（支持 --voyage-id/--tide-revision/--tide-correction-input 治理参数）
PYTHONPATH=src python3 -m ferry_berth_feats.cli featurize --input sample_data/dirty_roro_manifest_stream.json

# 查询或升版/回滚吃水与分箱契约
PYTHONPATH=src python3 -m ferry_berth_feats.cli contract --action status

# 运行离线 PSI/KS 漂移与校准探针
PYTHONPATH=src python3 -m ferry_berth_feats.cli probe --input sample_data/drift_calibration_eval.json

# 长短车道混批峰值内存基准（稠密矩形 vs 紧凑分块；--assert-halved 要求峰值减半）
PYTHONPATH=src python3 -m ferry_berth_feats.cli bench --short-lanes 200 --long-slots 2000 --assert-halved

# 确定性对抗回放：乱序/空槽不变性、潮位对齐、航次 CAS、发布闸门、范围裁定、内存减半
PYTHONPATH=src python3 -m ferry_berth_feats.cli fuzz --iterations 24        # 别名 fault-replay

# 裁定潮位更正/契约变更的放行范围并导出哈希链依据
PYTHONPATH=src python3 -m ferry_berth_feats.cli scope --demo --export runtime/scope_evidence.json
```

### 启动 HTTP 服务

```bash
PYTHONPATH=src python3 -m ferry_berth_feats.server
# 或使用容器编排（宿主机端口 20017 -> 容器端口 8000）
docker compose up --build -d
curl -s http://127.0.0.1:20017/healthz
curl -s http://127.0.0.1:20017/routes
```
