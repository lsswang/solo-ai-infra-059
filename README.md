# 航空货运舱单流消费器 × 口岸货运舱单放行台（ACM/1）

一套**抗任意字节劈分**的定界货运舱单流消费器，以及配套的口岸放行台。
核心安全语义：**单件货项收齐即可在屏上预览，但只有整舱尾签校验闭环，
整舱货项才允许进入放行账；坏校验整舱退回隔离；断链凭偏移标记续读，
不漏项、不重记已确认舱单。**

- 纯 Python 标准库实现（Python ≥ 3.9，开发与验收环境为 Python 3.11 + pytest 8）。
- 一键核验：`bash run_checks.sh`（70 项 pytest + 端到端验收 + stdin 冒烟，约 15 秒）。
- 验收报告：`acceptance_report.json`（由 `python -m aircargo.cli acceptance` 生成）。
- 根级门面：`python solution.py`（等价于 acceptance），也可 `import solution`。

---

## 1. 交付物地图

```
/workspace
├── solution.py                 # 根级统一 API 门面 + `python solution.py` 验收入口
├── run_checks.sh               # 一键：pytest → acceptance → stdin 冒烟（退出码即结论）
├── pyproject.toml              # 包元数据 / pytest pythonpath
├── conftest.py                 # 保证 /workspace 可导入
├── acceptance_report.json      # 最近一次完整验收的机器可读报告（已全部 PASS）
├── aircargo/
│   ├── protocol.py             # ACM/1 报文协议：编解码、尾签摘要、全文直解预言机、语料生成/分片
│   ├── consumer.py             # 流式消费器：增量分帧、跨片拼回、事件、预览/验闭闸门、偏移标记、两种内存策略
│   ├── ledger.py               # 只追加放行账：按舱单号幂等去重
│   ├── desk.py                 # 放行台：禁运表 / 保税仓吨位表 / 舱单验闭状态表 / 不可变凭条快照 / JSONL journal
│   ├── pipeline.py             # 流水线装配、任意分片跑流、断点续接模拟与重扫计量
│   ├── benchmark.py            # 指标采集与验收：穷举切点、负载矩阵、独立进程 RSS 探针、报告
│   ├── cli.py                  # `python -m aircargo`：acceptance / bench / isolated / consume / demo
│   ├── demo.py                 # 中文端到端情景演示
│   └── __main__.py
└── tests/                      # 70 个测试，逐条对应交付指标
    ├── test_protocol.py
    ├── test_consumer_split.py     # 逐字节 / 全切点穷举 / 跨汉字 / 跨定界符 / 32000 段等价
    ├── test_checksum_resume.py    # 坏校验退舱 / 残流 / 去重 / 断点续接（含双策略）
    ├── test_desk.py               # 验闭翻脸 / 读新值 / 禁运 / 库容 / 邻区 / 老条不改 / journal
    └── test_acceptance.py         # 负载契约、36MiB 独立进程 RSS、CLI 子进程端到端
```

---

## 2. 报文协议 ACM/1（定界格式）

字节流是若干舱单的**首尾拼接**，全部为 UTF-8 文本。

- 每条记录以**双字节定界符** `RECORD_DELIM = b"\n\x1f"`（LF + Unit Separator）结尾。
  故意取两字节，使网络分片可以把定界符本身从中间劈开（切点落在 `\n` 与 `\x1f` 之间）。
- 记录字段用 TAB `\t` 分隔；字段值不得含 TAB / LF / CR / `\x1f`（中文品名、生僻字不受限，
  含 U+2A6A5 `𪚥`、U+30EDE `𰻞` 等四字节扩展汉字）。
- 三类记录：

```
HEAD \t <manifest_id> \t <zone> \t <item_count> \n \x1f
ITEM \t <seq> \t <name(中文品名)> \t <category_code> \t <weight_kg> \t <qty> \n \x1f
TAIL \t <manifest_id> \t <item_count> \t <crc32_hex8> \t <sha256_16hex> \n \x1f
```

- **尾签（舱尾完整性校验）**：`crc32`（zlib，流式增量）与 `sha256` 前 16 hex，
  覆盖 `HEAD 记录体+定界符` 与每条 `ITEM 记录体+定界符` 的**原始字节**
  （即 TAIL 之前的整舱体）。编码端 `BodyDigest` 与消费端在每条记录完成时
  调用同一个 `BodyDigest.add_record`，因此无论怎么劈分，重算出的尾签完全一致。
- 品目码与中文标签：`GEN 普通货物 / FRESH 鲜活易腐 / PREC 精密仪器 / MAG 磁性物质 /
  CHEM 普通化工品 / BAT 锂电池 / FWKS 烟花爆竹 / DG 危险化学品`。
- 参考编码器：`aircargo.protocol.build_manifest_bytes(...)`；
  独立预言机：`aircargo.protocol.direct_parse(data)`（先整体按定界符切分再解读，
  与流式状态机互不共享分帧代码，用于交叉验证）。

---

## 3. 核心安全语义（对应题面“整舱验闭前不得放行半件货物”）

消费器对每条记录产出**带绝对字节偏移的事件**（偏移是字节流坐标，与本次 `feed`
给了多少字节无关，因此不同劈分方式的事件字典逐字相等）：

| 事件 | 时机 | 能否进放行账 |
|---|---|---|
| `manifest_head` | HEAD 成帧 | — |
| `item_preview` | 一件 ITEM 的定界符收齐、UTF-8 解码与字段校验通过 | **仅屏上预览**（含 `preview_offset`） |
| `manifest_verified` | TAIL 的舱单号、货项数量、CRC32、SHA256 全部闭环 | 产出 `ConfirmedManifest`，提交 `ReleaseLedger` 并在 `ManifestRegistry` 登记 `VERIFIED_CLOSED` |
| `manifest_rejected` | 尾签不闭环 / 数量不符 / 尾签舱号不符 / 记录非法 / UTF-8 非法 | 整舱进入 `consumer.rejected` 隔离队列（含已见货项），**绝不记账** |
| `manifest_incomplete` / `stream_residual` | 流结束仍有有头无尾舱或不成记录残字节（末段残流） | 不记账，可由续接补读 |

**预览早于尾字节露出**：`item_preview.preview_offset` 是该货项定界符结束的
exclusive 偏移；多货舱中首个预览偏移严格小于 TAIL 起始偏移。单件货舱二者在
偏移坐标上相邻相等，但逐字节喂入时预览在“ITEM 定界符最后一字节”喂完的当刻
发出（第 `preview_offset` 次 feed），TAIL 首字节要下一次 feed 才进入消费器
（测试 `test_preview_emits_before_tail_bytes_are_fed_under_byte_drip` 固化了该次序）。

**幂等与续接**：

- `ReleaseLedger` 按 `manifest_id` 去重；重复投递已确认舱单时流层面仍会验闭发事件，
  但账上 `duplicate_count += 1`、货项不二次入账。
- `ManifestConsumer.checkpoint()` 导出可 JSON 化的 `OffsetMarker`：
  `ack_offset`（已喂入末端）、`resume_offset`（有在途舱时取该舱 HEAD 起点，
  否则取最后验闭舱末端）、`last_confirmed_end`、`confirmed_ids`、在途舱信息、策略。
- 断点恢复有两种形态（均被测试覆盖）：
  1. **同器续读**：连接中断但消费器存活，继续 `feed(data[cut:])`，缓冲与在途状态保留，
     完整事件指纹与全文直解一致（重扫 0 字节）；
  2. **新消费器凭标记恢复**：新消费器以 `initial_offset=resume_offset` 建立同一
     字节坐标系，共享同一本账与状态表，从被打断舱的 HEAD 起重扫补读；
     重叠重扫字节 = `cut - resume_offset`（全量压测中舱内断链为 200 B，
     舱界断链为 0 B），账货项键集合与全文运行**零差异、零重复**，
     新器事件后缀指纹与参考流对应后缀一致。

---

## 4. 抗任意字节劈分的实现要点

1. **增量分帧**：维护 `bytearray` 待决缓冲与 `_buf_base`（缓冲首字节的全局偏移）。
   每次 `feed` 追加后用 C 级 `bytearray.find(RECORD_DELIM)` 循环取完整记录；
   找不到完整定界符时，缓冲末尾可能正是双字节定界符的前缀（如只剩 `\n`），
   原样保留，下一片 `\x1f...` 到达后自然拼合。每块可含任意多条记录，空块直接 no-op。
2. **绝不解码半个字符**：UTF-8 解码只在**整条记录被定界符完整界定后**进行
   （`record.decode("utf-8")` 严格模式；失败转为 `record_decode_error` + 整舱拒收，
   消费器本身不抛异常）。因此汉字被切在任意 UTF-8 字节间隙（含四字节 `𪚥/𰻞`）
   都能在记录收齐后原样还原。
3. **切点无关的事件坐标**：事件偏移全部由 `_buf_base + 帧内位置` 计算，
   不使用“本次 feed 了多少字节”，所以逐字节、全切点、随机多片、4 KB 大块、
   32000 段产出的事件列表/指纹完全相同（70 个测试中的等价性断言）。
4. **独立预言机交叉验证**：`direct_parse` 用 `bytes.split(RECORD_DELIM)` 整体切分，
   独立实现尾签核验；验收还对每条短报文穷举 `k=1..len-1` 全部两切点
   （本次运行覆盖数千个切点，含所有“劈开定界符”和“切进 UTF-8 序列”的切点）。

---

## 5. 内存架构取舍（题面要求在“紧凑存货项”与“偏移+摘要重扫”间做选择）

在 36 MiB 常驻上限下，对**未过尾签的在途舱单**提供两种策略
（`ManifestConsumer(strategy=...)`）：

| 策略 | 在途状态 | 验闭落账延迟 | 续读/验闭重扫字节 | 适用 |
|---|---|---|---|---|
| `compact_items`（**默认，选定**） | 紧凑 `__slots__` 的 `Item` 元组（不含原始字节缓冲）+ 滚动 CRC/SHA 摘要 + 偏移 | 验闭即把已解析货项一次性交账，**零重扫** | 0 | 语料仅约 3.2 MiB、单舱平均 ~8 件；追求验闭即落账低延迟 |
| `offset_digest` | 只留计数、滚动摘要与 `[start,end]` 偏移，不存货项 | 验闭时通过 `rescan_provider(start,end)` 回读该舱原始字节、用 `direct_parse` 补进货项再入账 | 全量压测 = 全流 `3,353,369 B`（每个舱整舱回扫一次） | 超大舱单/极小内存设备，用重扫换更平的在途曲线 |

**实测（同一份 4000 舱单 / 32345 货项 / 3,353,369 B = 3.198 MiB / 32000 段语料，
1 vCPU 容器，独立进程，`VmHWM` 峰值常驻）**：

| 探针 | 峰值 RSS | 36 MiB 判定 | 重扫字节 |
|---|---:|:---:|---:|
| `compact_items` 流式 32000 段消费 + 放行账（4000 舱/32345 项） | **≈ 29.5 MiB** | ✅ | 0 |
| `compact_items` 端到端站点（消费→验闭即过台→凭条 JSONL journal） | **≈ 35.5 MiB** | ✅ | 0 |
| `offset_digest`（持有全流供回扫的对照探针） | ≈ 36.8 MiB | 对照（非选定策略） | 3,353,369 |

工程上另外两处压平内存曲线的措施：

- 解码出的有限取值字段（品目码、舱区号、舱单号）经 `sys.intern` 共享字符串，
  3 万余件货项不再各自持有重复的 `category` 字符串；
- 放行台大批量出单时，凭条完整快照以**单行 JSONL append-only journal** 落盘
  （`slip_journal_path` + `retain_slip_objects=False` + `keep_slip_index=False`），
  进程内不保留 3 万张凭条对象；老凭条“永远留存出条快照”由 journal 与
  内存态 `ReleaseSlip`（小批量场景）共同保证，每条快照带 `snapshot_hash`。

> 说明：`acceptance_report.json` 里 `load.memory.in_process_peak_rss_mib`（约 110 MiB）
> 是**同一个验收进程内连续跑多轮对照**（全文/32k/逐字节/4k/随机/双策略/多次续接）
> 的累计高水位，属于测试编排的聚合数字；36 MiB 合规判定以 CLI 另行拉起的
> **独立探针进程 `VmHWM`** 为准（报告 `memory_strategy_probes` 与
> `load.checks.rss_isolated_within_36mib`）。这也是 `tests/test_acceptance.py`
> 中 RSS 断言一律走子进程的原因。

---

## 6. 口岸货运舱单放行台（`aircargo.desk`）

放行台只消费**验闭通过**的货项，每次决策都实时读取三张活表（不缓存旧值、
不使用快照做判断）：

1. `ManifestRegistry`：舱单当前状态 `VERIFIED_CLOSED / TAIL_DAMAGED / UNKNOWN`
   及版本与变更历史。验闭翻脸（`mark_tail_damaged`）后，下一次 `release/inspect`
   立即返回 `DETAINED_PENDING_INSPECTION`（暂扣待查），不出新条、不扣库容。
2. `EmbargoTable`：危化品禁运表，按品目码或中文品目名匹配（`ban("烟花爆竹")`
   会归一到 `FWKS`）。命中即 `REJECTED_EMBARGO` 并注明命中品目与禁运原因、表版本。
3. `ZoneCapacityTable`：保税仓各库区剩余吨位（内部统一 kg 整数）。
   `remaining < weight` → `REJECTED_CAPACITY`，原因给出需量/剩余/缺口，且**不扣减**；
   通过则原子扣减并把 `before/after` 写入凭条快照。表支持 `set_remaining`
   模拟仓储系统推送最新读值——连续决策永远读到最新值（`test_desk_reads_latest...`
   专门排除“读旧值停滞”）。

决策状态码：`ISSUED`（出凭条）、`READY_TO_ISSUE`（只读查验可出）、
`DETAINED_PENDING_INSPECTION`（验闭翻脸暂扣）、`REJECTED_EMBARGO`、
`REJECTED_CAPACITY`、`REJECTED_MANIFEST`、`REJECTED_ZONE`。

**老放行条不可变**：`ReleaseSlip` 为 frozen slots 对象，出条时固化
`slip_no`、舱单状态/版本、货项全字段、目标区、扣减前后吨位、三张表 revision、
逻辑时钟、规范化 JSON 快照 `snapshot_json` 与 `snapshot_hash`（SHA-256）。
之后增补禁运品目、扣空库容、舱单翻脸都不会改写任何已出凭条
（测试对同一凭条做变更前后的整字典 canonical 比对 + 哈希比对）。
隔壁合规且吨位充裕的仓区在同一轮运行中照常出单（专项测试与演示均覆盖）。

---

## 7. 交付指标实测（本次 `run_checks.sh` / acceptance 运行）

| 指标 | 要求 | 实测 | 结论 |
|---|---|---|:---:|
| 规模 | 32000 段 / 4000 舱单 / 约 3.2 MiB | 32000 段（4000×8 流式源；验收矩阵另用全局均分 32000 段）/ 4000 舱 / 32345 货项 / **3,353,369 B = 3.198 MiB** | ✅ |
| 事件等价 | 单字节、全切点、跨边界、坏校验退舱、断点续接与全文直解等价；预览早于尾字节 | 8 项功能检查全 PASS；5 种喂法指纹同一；短报文数千切点 0 不一致；续接账零差异 | ✅ |
| 首次露出预览字节数 | 需上报且早于尾签 | **117 B**（首舱 `ACM00001` 首件定界符结束偏移；该舱尾签起始远在后） | ✅ |
| 续读重扫字节 | 需上报 | 舱内断链标记恢复重叠 **200 B**；舱界断链 **0 B**；`offset_digest` 验闭重扫 3,353,369 B；默认 compact 验闭重扫 **0 B** | ✅ |
| 慢滴流耗时 | < 6 s | 逐字节喂 3.198 MiB（约 335 万次 `feed`）**≈ 0.71 s** | ✅ |
| 4 KB 大块耗时 | < 1.5 s | **≈ 0.15 s** | ✅ |
| 32000 段连账 | 跑满 | 消费 ≈ 0.17 s + 过台 ≈ 0.43 s；验闭 4000/4000，账 4000 舱/32345 项，0 重复；放行台出条 30073、禁运驳回 2272，journal 30073 行与出条数一致 | ✅ |
| 常驻上限 | ≤ 36 MiB，拒绝整段囤内存 | 独立进程 VmHWM：消费+账 **29.5 MiB**；端到端+journal **35.5 MiB** | ✅ |
| 放行台四场景 | 准确状态、过往条不改 | 翻脸→暂扣、旧条哈希/全文不变；禁运→驳回注因；库容不足→驳回注缺口；读新值后放行；邻区照常出单 | ✅ |
| 自测 | — | `pytest tests/` **70 passed**（约 10 s）；`run_checks.sh` 退出码 0 | ✅ |

> 计时为单 vCPU 容器内 `time.perf_counter` 测量；阈值余量分别约 8 倍（慢滴）
> 与 10 倍（4KB），在更慢的验收机上也有充足裕度。

---

## 8. 如何运行

```bash
# 一键全量核验（推荐验收方执行；退出码 0 即全部指标通过）
bash /workspace/run_checks.sh

# 只跑测试
cd /workspace && python3 -m pytest tests/ -q

# 完整验收并写 JSON 报告（含独立进程 RSS 探针）
python3 -m aircargo.cli acceptance --out /workspace/acceptance_report.json
python3 solution.py            # 等价

# 负载矩阵 JSON（不跑功能场景/子进程探针）
python3 -m aircargo.cli bench

# 中文情景演示（劈分预览→坏舱退运→续接→放行台四场景→老条不变）
python3 -m aircargo.cli demo

# 黑盒：把任意 ACM/1 字节流从 stdin 喂入，stdout 输出 JSONL 事件，stderr 输出摘要
cat manifest.bin | python3 -m aircargo.cli consume

# 单策略独立进程 RSS/重扫探针
python3 -m aircargo.benchmark isolated --strategy compact_items
python3 -m aircargo.benchmark isolated --strategy compact_items --with-desk
python3 -m aircargo.benchmark isolated --strategy offset_digest
```

### 库 API 最小示例

```python
from aircargo import (
    ManifestConsumer, ReleaseLedger, ReleaseDesk, EmbargoTable,
    ZoneCapacityTable, ManifestRegistry, Shipment, build_manifest_bytes, Item,
)

# 1) 构造/接收任意劈分的字节块并消费
ledger, registry = ReleaseLedger(), ManifestRegistry()
desk = ReleaseDesk(EmbargoTable({"FWKS": "禁运"}),
                   ZoneCapacityTable({"Z-A": 10_000}), registry)
consumer = ManifestConsumer(
    on_verified=lambda cm: (ledger.commit(cm), registry.register_verified(cm.manifest_id)),
)
for chunk in chunks:                 # 1 字节 / 任意切点 / 4KB / 空块均可
    for ev in consumer.feed(chunk):
        if ev["type"] == "item_preview":
            show_on_screen(ev)       # 首屏预览（不进账）
events = consumer.finish()

# 2) 验闭舱单的货项逐票过放行台
for mid, item, zone in ledger.all_items():
    decision = desk.release(Shipment(mid, item, zone))
    print(decision.status, decision.reason, decision.slip.slip_no if decision.slip else "")

# 3) 断链续接：marker = consumer.checkpoint()；新消费器 initial_offset=marker.resume_offset
```

---

## 9. 需求条目 → 实现/测试映射

| 题面要求 | 实现位置 | 验证 |
|---|---|---|
| 零长空块 | `consumer.feed` 空块立即返回；`run_checks`/测试插入空块 | `test_empty_chunks_never_perturb`、参数化字节滴测试 |
| 逐字节慢滴 | `feed(bytes([b]))` / `feed_byte`；C 级 find 分帧 | `test_byte_drip_with_empty_blocks_equivalent`、`test_full_scale_32000...`、报告计时 |
| 短报文各切点穷举 | 验收 `exhaustive_cut_check` + pytest 全切点循环 | `test_exhaustive_single_cuts_are_equivalent_to_whole`（参数化 8 条短报文） |
| 汉字跨片腰斩（含四字节） | 记录完整后严格 UTF-8 解码 + `sys.intern` | `test_cut_inside_four_byte_char_restores_name`、`rare_char_boundary_check` |
| 分隔符跨片拆裂 | 双字节 `RECORD_DELIM` + 缓冲前缀拼合 | `test_cut_between_split_two_byte_delimiter...`、`delimiter_split_check` |
| 坏校验整舱拒收 | TAIL CRC/SHA/数量/舱号核验失败 → `manifest_rejected` + 隔离队列 | `test_bad_manifest_rejected_whole_byte_and_all_cuts`（4 种坏法 × 全切点） |
| 末段残流 | `finish()` 产出 `stream_residual/manifest_incomplete` | `test_trailing_residual...`、`test_truncated_inside_item_record...` |
| 单件合法货项收齐即预览、验闭才落账 | `item_preview` 即时发；`ConfirmedManifest` 仅验闭后交账 | 全部等价测试 + `test_preview_offset...` + 报告 `first_preview` |
| 事件等价且预览早于尾字节 | 绝对偏移事件 + 指纹；次序谓词与喂入次序测试 | `test_*_equivalent`、`test_preview_emits_before_tail...` |
| 断链凭偏移标记续读、不漏不重 | `OffsetMarker` + `simulate_break_resume` + 账幂等 | `test_break_resume_*`（7 个场景）、`test_rereading_confirmed...` |
| 各种劈分与全文直解一致 | `direct_parse` 独立预言机 + `trace_digest` | 全套等价测试与报告 `equivalence.all_equal` |
| 36 MiB 上限、拒绝整段囤内存 | 流式分帧、紧凑 slots、intern、journal、独立进程 VmHWM 探针 | `test_isolated_*_under_36mib`、CLI 报告探针 |
| 上报首预览字节数/重扫字节 | `StreamProbe.first_preview_offset`、rescan 计量、`ResumeOutcome` | `acceptance_report.json` 与 `test_load_matrix...` |
| 32000 段/4000 舱/约 3.2MiB 跑满 + 6s/1.5s | `benchmark.load_matrix` | `test_load_matrix_meets_all_contracts_and_metrics` |
| 危化品禁运表核查 | `EmbargoTable`（码/中文名） | `test_embargo_addition_blocks_only_newly_banned_category` |
| 保税仓各区剩余吨位核查 | `ZoneCapacityTable`（kg 整数、原子扣减） | `test_capacity_insufficient...`、`test_happy_issue...` |
| 验闭翻脸→暂扣待查 | `ManifestRegistry.mark_tail_damaged` + 决策首查状态 | `test_manifest_flip_to_tail_damaged...`、`desk_scenario_check` |
| 读旧值停滞 | 决策每次实时读表 + revision | `test_desk_reads_latest_capacity_no_stale_value` |
| 禁运/库容驳回注原因、邻区照常出单 | `Decision.reason/details` | `test_desk.py` 对应用例 |
| 老放行条永远留存出条快照 | frozen `ReleaseSlip` + hash + JSONL journal | `test_old_slips_remain_unchanged...`、`test_journal_mode_persists...` |
| 可运行的放行台/屏幕预览 | CLI `consume` JSONL、`demo`、库 API | `test_cli_consume_stdin_jsonl`、`test_cli_acceptance_subprocess_end_to_end` |

---

## 10. 设计备注与边界

- 协议版本 `ACM/1` 为本次交付自定义的定界文本协议；消费器的分帧机制本身对
  “任意多字节定界符 + TAB/分隔字段”是通用的（`ManifestConsumer` 默认 ACM/1 常量，
  可按需要替换 `RECORD_DELIM` 后复用其增量分帧思路）。
- 核心库**零第三方依赖**；测试仅用已安装的 pytest。
- 验收报告中的绝对耗时/RSS 随机器负载有波动，但阈值裕度充足；
  若验收方自行运行，建议以 `bash run_checks.sh` 的退出码与
  `acceptance_report.json -> overall_ok` 为准。
- 未引入网络服务/Web UI：题面的“屏上预览/放行台”以事件流（JSONL）、
  中文演示控制台与可嵌入的库 API 交付，事件可直接对接任意前端/大屏。
