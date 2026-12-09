# 海峡客滚轮渡配载推荐特征契约与算法规范 (`SPEC`)

## 1. 数据契约与单位规范

### 1.1 吃水与车辆配载多代 Schema (`v1` / `v2` / `v3`)
- **v1（早期人工港务报单）**：
  - `draft_ft` (float, 英尺) -> 换算公式：`vessel_draft_m = draft_ft * 0.3048`
  - `gross_weight_kg` (float, 千克) + `axle_count` (int >= 1) -> `axle_load_ton = (gross_weight_kg / 1000.0) / axle_count`
  - `apron_delta_cm` (float, 厘米) -> `ramp_slope_deg = atan2(apron_delta_cm / 100.0, ramp_length_m) * 180 / pi`（默认 `ramp_length_m = 14.0`）
- **v2（半自动地磅采集）**：
  - `draft_m` (float, 米), `axle_load_kg` (float, 千克 -> 除 `1000.0` 转吨), `ramp_grade_pct` (float, 坡度百分比 -> `atan(pct / 100.0) * 180 / pi`)
- **v3（标准配载特征帧）**：
  - `vessel_draft_m` (float, 米), `axle_load_ton` (float, 吨), `ramp_slope_deg` (float, 度)
- 所有代际统一输出固定维度结构 `BridgedVehicleFeatures`（float64 数值，单位均归约为米、吨、度、无量纲比率）。

### 1.2 因果时间截断契约
- 所有时间统一解析为 UTC Epoch 秒（`float`），同时支持 `Z`、`+08:00` 及常见 ISO-8601 字符串。
- 严格截断规则：仅保留 `event_ts <= decision_ts` 的观测行；输入载荷中携带的 `actual_departure_ts`、`boarding_delay_min`、`post_sailing_dwell_min`、`actual_ramp_clear_ts` 等未来结果列在特征抽取前一律剥离并计入 `stripped_leak_fields`。

## 2. 核心数学公式与数值容限

### 2.1 Welford 单趟在线归约
给定输入序列 $\{x_1, \dots, x_n\}$（针对潮高基准偏置 `1e5` 量级仍保持精度）：
$$\delta_k = x_k - \mu_{k-1}, \quad \mu_k = \mu_{k-1} + \frac{\delta_k}{k}, \quad S_k = S_{k-1} + \delta_k (x_k - \mu_k)$$
总体方差 $\sigma^2 = \max(0.0, S_n / n)$（样本方差 $S_n / (n - 1)$），标准化输出：
$$z(x) = \frac{x - \mu}{\sqrt{\sigma^2 + \varepsilon}}, \quad \varepsilon = 10^{-8}$$
- 数值容限：在 `1e5 + O(1e-2)` 强偏置与常数零方差通道下，相对 50 位 `Decimal` 参考结果绝对误差 `< 1e-7`，绝不产生 `NaN` 或除零异常。

### 2.2 三级潮位兜底与自由能 OOD 拒判
1. **Tier 1 (`LIVE_SENSOR`)**：主潮位计在线且数据时延 `age_min <= max_stale_minutes`，置信度基线 `0.96`。
2. **Tier 2 (`CORRIDOR_BUOY`)**：主站断流或超时，按航线邻近浮标列表顺序选取有效读数，并叠加物理高程补偿 `corridor_buoy_offset_m[buoy_id]`，置信度基线 `0.81`。
3. **Tier 3 (`ROUTE_BASELINE`)**：实测与全部邻近浮标断流时，回退航线历史均值 `(historical_tide_baseline_m, historical_swell_baseline_m)`，置信度基线 `0.58`。
4. **温度缩放与自由能 OOD 门限**：
   - 将状态向量映射到稳定分箱 logits $l_c$，经温度系数 $T > 0$ 缩放计算平滑概率 $p_c = \text{softmax}(l_c / T)$（先减去 $\max_c l_c / T$ 防溢出）。
   - 计算能量分数 $E = -T \log \sum_c \exp(l_c / T)$ 与水文 Z-范数 $Z_{\text{norm}} = \sqrt{z_{\text{tide}}^2 + z_{\text{swell}}^2}$；当 $E > E_{\max}$ 或 $Z_{\text{norm}} > 4.5$ 时判定 `ood_rejected = true` 并给出降权原因码。

### 2.3 批不变配载帧打包与掩码约定
- 打包维度为 `[batch_size, max_slots, feat_dim]`，配套布尔/二进制 `valid_mask`（`1` 为有效待装车槽位，`0` 为补齐槽位）。
- 任意归约（槽位均值、最大轴载压力、有效加权和）仅在 `valid_mask == 1` 的索引上执行；`valid_mask == 0` 位置在输出帧强制清零。
- 不变量：同一车辆清单在 `batch=1` 与混合补齐 `batch=8` 中对应有效槽位的特征差值 $\max |\Delta| < 10^{-9}$。
- **逐条评分唯一核心**：`StowBatchPackerService.score_item` 是单条与混批共享的评分入口；`PackedBerthFrame.item_results` 按 `vehicle_id` 给出逐条原始/标准化向量、风险分与位置无关的 `feature_digest`。车辆行乱序、车道在批次中的位置变化、以及空槽/补齐噪声均不得改变同一 `vehicle_id` 的评分与摘要。
- **潮位兜底派生对齐**：打包时以请求携带的 `GaugeMuxDecision.resolved_tide_m`（含 `CORRIDOR_BUOY` 高程补偿后或 `ROUTE_BASELINE` 兜底值）与航线 `chart_depth_m` 重算吃水派生链：
  `ukc_margin_m = chart_depth_m + resolved_tide_m - vessel_draft_m`，
  `effective_clearance_ratio = ukc_margin_m / max(0.5, vessel_draft_m)`，
  `stow_stress_index = 0.45·axle_load_ratio + 0.30·(ramp_slope_deg/ramp_angle_limit_deg) + 0.25·max(0, 1-min(1.5, clearance_ratio))`，
  与 `DraftSchemaBridgeService` 的 DAG 公式一致；管线先以同一潮位桥接，打包再对齐为幂等校验。`/api/v1/stow/pack` 必须先解析潮位再桥接车辆，禁止用默认潮位桥接。
- **内存有界紧凑路径**：`pack_compact(requests, chunk_size)` 仅存储有效槽位的 `array('d')` float64 平面数组并按 `chunk_size` 分块；长短车道混批峰值内存相对全局矩形 Python float 路径显著下降（`cli bench` 实测下降 ≥ 50%），且紧凑路径与稠密帧有效槽位逐值一致（容差 `1e-12`）。

### 2.4 离线漂移与校准指标
- **PSI**：对基线与当前分布按分箱占比 $p_i, q_i$ 使用平滑底数 $\epsilon = 10^{-6}$ 计算 $\sum_i (q_i - p_i) \ln(q_i / p_i)$。
- **KS**：两经验分布函数最大垂直距离 $\sup_x |F_1(x) - F_2(x)|$。
- **ECE**：按预测概率分箱计算 $\sum_b \frac{n_b}{N} |\text{acc}_b - \text{conf}_b|$；空分片返回 `EMPTY_SLICE`，全负例分桶返回 `ALL_NEGATIVE_BUCKET` 而不发生除零崩溃。

### 2.5 契约发布闸门、航次修订 CAS 与放行范围裁定
- **失效契约帧禁发**：每个 `PackedBerthFrame` 携带 `(contract_version, config_hash)`。发布前在 WAL 存储序列化锁内重读活动契约快照；任一不匹配即抛 `STALE_FRAME_CONTRACT`（HTTP 409 / CLI 退出码 1），帧不进入 `FramePublicationRegistry`，并写入拒绝证据。批量发布为全或无语义：批次中任一帧过期则整批不登记。契约升版/回滚与发布检查以同一把存储锁线性化，并发切换后旧版本帧不可能发布。
- **同航次潮位修订 CAS**：以 `(route_code, voyage_id)` 为键维护单调 `tide_revision` 与已提交结果 `result_revision`。批次提交 `VoyageBatchCommit(tide_revision, result_digest, contract_version, config_hash)` 时：`tide_revision < result_revision` 一律抛 `STALE_TIDE_REVISION` 且不得覆盖已存结果；完全相同的 `(revision, digest, contract, hash)` 重试返回 `IDEMPOTENT_RETRY`；更新修订或正交的契约重算允许提交。修订、提交与拒绝尝试均写入 SHA-256 哈希链事件台账，可选 SQLite WAL 持久化（`*_voyage.sqlite`，不可写时回退临时目录），保证跨进程/CLI 重试同样受控。
- **放行范围裁定与依据**：`ReleaseScopeArbiterService` 对注册的 `BatchScopeFingerprint` 按显式规则裁定：
  - `TIDE_CORRECTION(route, voyage, revision)`：同航线且同航次且 `batch.tide_revision < change.revision`（或潮位基摘要不一致）→ `RECOMPUTE`（规则 `SCOPE_TIDE_VOYAGE_REVISION_STALE`）；同航次已现行 → `RELEASE_AS_IS`；其他航次/航线 → `RELEASE_AS_IS`（`SCOPE_TIDE_OTHER_VOYAGE_UNAFFECTED` / `SCOPE_TIDE_OTHER_ROUTE_UNAFFECTED`），确保未受影响航次不被整批重算拖累。
  - `CONTRACT_CHANGE(version, hash)`：未发布且契约不匹配 → `BLOCK_PUBLISH`（`SCOPE_CONTRACT_STALE_UNPUBLISHED`，必须重算）；已发布帧为不可变哈希链证据 → `RELEASE_AS_IS`（`SCOPE_PUBLISHED_FRAME_IMMUTABLE`）。
  - 每个 `ScopeDecision` 含逐批 `ScopeItemDecision`（命中规则与比对依据）、`decision_digest`，并追加到 SHA-256 证据链；可经 `GET /api/v1/release/decisions`、`POST /api/v1/release/arbitrate`、`POST /api/v1/release/recompute`、CLI `scope` 与原子 JSON 导出留档。
  - `run_scoped_recompute` 仅重放裁定集合（`RECOMPUTE + BLOCK_PUBLISH`），按 `chunk_size` 分块并逐块 tracemalloc 峰值画像；`unaffected_voyages_replayed` 恒为 0。

## 3. 退化原因码与错误码表
| 状态/错误码 | 触发模块 | 含义 |
|---|---|---|
| `LEAKAGE_FIELDS_STRIPPED` | `roro_stream_guard` | 输入含未来装船延误或实际离泊列，已隔离剥离 |
| `FUTURE_EVENTS_PRUNED` | `roro_stream_guard` | 已截断 `event_ts > decision_ts` 的未来观测行 |
| `DERIVED_GRAPH_CYCLE` | `draft_schema_bridge` | 派生特征依赖图存在自环或有向环，拒绝加载 |
| `ZERO_VARIANCE_CHANNEL` | `tide_welford_stat` | 通道读数恒定零方差，已启用 `eps` 安全地板 |
| `GAUGE_FALLBACK_BUOY` | `gauge_outage_mux` | 主潮位计断流，已切换走廊邻近浮标读数 |
| `GAUGE_FALLBACK_BASELINE` | `gauge_outage_mux` | 实测与浮标均断流，已兜底至航线历史基线 |
| `OOD_SURGE_REJECTED` | `gauge_outage_mux` | 水文自由能或 Z-范数越界，触发 OOD 拒判 |
| `STALE_CONTRACT_VERSION` | `ferry_contract_vault` | 契约升版/回滚 `expected_version` 过期，乐观锁拒绝 |
| `STALE_FRAME_CONTRACT` | `stow_batch_packer.publish` | 配载帧绑定的契约版本/哈希已失效（并发升版或回滚），发布闸门拒绝发布 |
| `STALE_TIDE_REVISION` | `voyage_tide_guard` | 同航次潮位已更正到更新修订，旧批次重试低于已提交结果修订，CAS 拒绝覆盖 |
| `STALE_TIDE_CORRECTION` | `voyage_tide_guard` | 乱序到达的潮位更正修订低于当前航次修订，拒绝入账 |
| `UNWRITABLE_DB_FALLBACK` | `contract_wal_db` | 指定数据库路径不可写，已切换运行时兜底库 |
| `UNWRITABLE_VOYAGE_DB_FALLBACK` | `voyage_tide_guard.storage` | 航次修订 SQLite 路径不可写，已切换临时目录兜底库 |
| `SCOPE_TIDE_VOYAGE_REVISION_STALE` 等 `SCOPE_*` | `release_scope_arbiter` | 放行范围裁定的逐批命中规则与依据码（重算/放行/阻断） |
| `EMPTY_SLICE` / `ALL_NEGATIVE_BUCKET` | `ferry_drift_probe` | 评估切片为空或无正例样本，已安全跳过除零计算 |
