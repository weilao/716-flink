# Flink 进程内大模型推理算子设计方案

## 716-flink v1.1

[直播部署说明](live/README.md) · [航段与片段清单](live/replay_catalog.json) · [与 v1.0 的代码差异](https://github.com/weilao/716-flink/compare/v1.0...v1.1)

- **全航段回放**支持 USVTrack 的 12 个航段、60 个片段，共 68,822 帧。可按整段或单个片段播放一遍，结束后自动停止。原演示的 1,517 帧对应第 08 航段的 `12_clip030`，完整第 08 航段有 22,228 帧。
- **双节点检测**支持在启动前选择 1 或 2 个检测节点，默认为 2。协调节点先抽帧，再分发实检图像。融合端按顺序处理结果，面板分别展示原图发送帧率、检测进度和跟踪状态。
- **跟踪与恢复**增加了历史船舶身份关联、过期复核补偿和已提交修订的重放校验。Qwen 的 M8 进度存储支持按需分配 Arena、预建 WAL 段和增量恢复。

仓库包含源码、回放清单和测试。运行前需自行准备原始图像、雷达数据、模型权重、运行环境及部署凭据。下文保留原设计与当时的实验数据，当前在线配置以[直播部署说明](live/README.md)为准。

---

> **版本说明**：本方案基于 `716-flink` 项目截至 **2026-12-10** 的最新工程实现重写，完整涵盖 **M8 自适应最优重算门限 $`r^*`$ 混合恢复**、**双通道 `O_DIRECT` Token WAL + Arena 持久化**、**三槽位组异构解耦与进程内热备模型预驻留（`QwenPool` 显存热备 + YOLO ONNX 热备）**、**无界在线流双通道观测与 `LiveAdaptiveFrameGate` 三档动态抽帧**，并同步更新了全周期真机实验数据与**已实现清单**。

---

## 1. 设计目标与总体架构

### 1.1 核心设计目标

在实时流处理作业（如船舶航行态势感知与慢道视觉复核）中接入多模态大模型（VLM/LLM）时，传统“外部 RPC 调用”无法保存生成中间态，而“将 GB 级 KV Cache 绑定在 Flink 全局 Checkpoint Barrier 上同步/异步导出”存在两项固有缺陷：一是恢复粒度受限于全局 Checkpoint 周期（如 30 秒，实测含异步 KV 保存时单次检查点 P95 可达 `130.9 秒`），屏障之间已计算的大量推理进度在故障时仍会丢失；二是大模型算子一旦故障或冷启动加载百亿参数权重（实测冷加载约 `74.5～83 秒`），若阻塞或连带回滚主数据流，会严重打断上游低延迟实时感知链路。

为此，本方案提出 **“轻量检查点存请求 + 推理态自适应混合进度持久化（$`r^*`$ 后缀 KV + 独立 `O_DIRECT` Token WAL）+ 算子级独立 Region 与进程内热备预驻留秒级接管”** 的 Flink 进程内大模型推理算子架构，核心目标如下：

1. **进程内原生执行与多槽连续批处理**：在 GPU TaskManager 的 JVM 进程内通过 PemJa JNI 嵌入 CPython 与 `vLLM 0.18.0`（`UniProc` 单进程模式），支持多请求连续批处理（Continuous Batching）、显存前缀复用（Prefix Caching）与分块预填充（Chunked Prefill）。
2. **检查点屏障与推理进度持久化彻底解耦**：
   - **Checkpoint Barrier 仅保存请求内容**：当 Flink 检查点屏障到达大模型算子时，算子**不暂停等待 KV 导出，也不把 KV 写入 Flink 状态**，仅在托管状态中记录未完成请求的原始输入内容，使全局检查点始终保持轻量（实测 943 帧全量下 35/35 次全成功，P95 仅 `6.50 秒`；在线流 5 秒对齐检查点稳定运行）。
   - **推理态自适应混合持久化（M8）**：将每条请求的逻辑序列按硬件自适应最优重算门限 $`r^*`$ 切分为三段：
     - 前缀 $`[0, r^*)`$ 优先靠故障后 GPU 并行重算，**不落盘 KV**（避免消费级存储被海量短请求 KV 写穿）；
     - 超过 $`r^*`$ 后的长序列后缀 $`[r^*, \text{kvEnd})`$ 按大步长异步写入预分配滚动 Arena；
     - 解码输出 token 序列通过独立 `qwen-token-wal` 线程按全局解码步对齐合批、以 `O_DIRECT | O_DSYNC` 写入预零化 WAL，严格将任意时刻的未持久化输出 token 控制在 **$`\le 4`$ 个**。
3. **三组异构资源池解耦、热备模型预驻留与主备秒级迁移**：将协调融合（`coordinator`）、目标检测（`detector`）与大模型推理（`decoder`）按外部资源槽位组隔离部署，并通过单分区持久化工作日志（Kafka `workTopic`）将大模型子图拆分为独立 Pipelined Region。备用 TaskManager 启动待命时即在进程内固定线程预载模型权重，**待命期不持有进度写入租约、接管瞬间百毫秒级激活**（实测 Qwen GPU 热备将 `open → RUNNING` 从 `74.518 秒` 降至 **`0.315 秒`**，停机至首新 token 从 `83.276 秒` 降至 **`9.213 秒`**；YOLO 检测热备认领仅 **`27～30 ms`**，切换期间原图流与另一侧 Region 零中断）。

### 1.2 总体架构：三槽位组异构拓扑与双区域（Region）隔离

系统在物理部署上划分为三类异构资源池（`.189` x86 协调融合池、ARM RK3568 `detector` 检测池、`.189` 多卡 `decoder` 推理池），在流图拓扑上利用 Kafka `workTopic` 切断实时快道与慢道大模型算子之间的直接 Flink Shuffle 网络边，形成故障域与背压域完全隔离的双 Pipelined Region：

```mermaid
flowchart TB
    subgraph R1["Pipelined Region 1：实时感知与融合主作业区域"]
        subgraph COORD["协调与融合槽位组 (x86 CPU TM · coordinator)"]
            SRC["传感器接入源 · 相机 (nav.image.v1) 与雷达 (nav.radar.v1)"]
            GATE["LiveAdaptiveFrameGate · 按帧龄三档动态抽帧 + LiveFramePair"]
            RPREP["独立雷达点云预处理 (RadarPreparation)"]
            FAST["快道权威融合与防撞告警 (FastLaneFusionFunction)"]
            OUTBOX["权威日志与事务提交 (KafkaCommitOutbox · 带检查点游标免全扫)"]
            AGENT["慢道证据桥接与修订闭环 (DesktopEvidenceIO + NavigationReviewAgent)"]
        end
        subgraph DETPOOL["目标检测热备池 (ARM RK3568 .76/.77/.73 · detector 1主+2热备)"]
            DET["进程内无状态检测 · YOLO11n (预载 ONNX 会话 · 27~30ms 认领)"]
        end
        SRC --> GATE --> DET --> FAST
        SRC --> RPREP --> FAST
        FAST -->|"主流实时轨迹与告警"| OUTBOX
        FAST -->|"非阻塞有界门控触发复核"| AGENT
    end

    subgraph JOURNAL["跨区域持久化异步解耦层 + 在线双通道态势网关"]
        WTOPIC["单分区 Kafka 工作日志 (workTopic · 请求投递与事务终态回执)"]
        GW["LiveBus + SSE 态势网关 · 原图输入流与检测/复核输出流双通道解耦"]
    end

    subgraph R2["Pipelined Region 2：大模型局部恢复区域 (GPU TM .189 多卡 · decoder 1主+2热备)"]
        WSRC["WorkJournalSource · 记录消费偏移与已完结账本"]
        TASK["QwenOperator 任务主线程 · Barrier 到达仅快照未完成请求内容 (input)"]
        POOL["QwenPool (-javaagent 进程常驻单线程) · 待命预载 vLLM 权重 (progressOwner=false)"]
        WORK["qwen-inference 激活推理 · Continuous Batching + Prefix Cache"]
        WSRC -->|"按 requestId 分发"| TASK
        TASK <-->|"0.315s 激活认领 / Mailbox 回调"| WORK
        POOL -.->|"接管时 activate() 绑定租约"| WORK
    end

    subgraph STORE["双轨解耦持久化存储 (M8)"]
        FCKPT["Flink 共享 Checkpoint · 仅存轻量请求内容与 Kafka 游标位点"]
        TWAL["独立 Token WAL 通道 (qwen-token-wal · 2 MiB首段/16 MiB常规 · O_DIRECT|O_DSYNC)"]
        ARENA["滚动 Arena KV 通道 (qwen-arena · 仅对 L > r* 后缀按块持久化)"]
    end

    SRC -.->|"1.0x 原图直通 ① 原始实拍"| GW
    OUTBOX -.->|"轨迹与修订驱动 ②③④"| GW
    AGENT <--> WTOPIC
    WTOPIC <--> WSRC
    TASK -->|"Checkpoint Barrier 轻量快照"| FCKPT
    WORK -->|"每 2 全局解码步合批落盘输出 Token (max lag <= 4)"| TWAL
    WORK -->|"长序列 L > r* 时异步双缓冲导出 [r*, kvEnd) KV"| ARENA
    TWAL -.->|"局部故障热备接管：合并双 WAL 恢复已确认 Token 前缀"| WORK
    ARENA -.->|"长序列恢复：两阶段前缀重算 [0, r*) + 导入 [r*, kvEnd) KV"| WORK
    WORK -->|"Kafka 事务幂等提交终态"| WTOPIC
```

---

## 2. 进程内算子执行模型、连续批处理与热备预驻留

### 2.1 双线程职责隔离与 Mailbox 协同

Flink 算子任务主线程必须随时响应网络输入与 Checkpoint Barrier，不能阻塞在漫长的 GPU 原生推理调用上；而 CUDA 上下文、PemJa 解释器及 vLLM `EngineCore` 要求严格的固定 OS 线程亲和性（`VllmDecoder._owned()` 强制核验 `(threading.get_ident(), os.getpid())`）。核心算子 `QwenOperator` 采用双线程解耦模型：

- **Flink 任务主线程**：
  - 实现 `OneInputStreamOperator`、`BoundedOneInput` 与 `YieldingOperatorFactory`，独占维护 Flink Keyed State。在 `independent_kv` 模式下，托管状态仅持久化未完成请求的原始内容 `qwen-input-v1` 与交付标记 `qwen-published-v1`。
  - 新请求到达时先落入托管状态再提交给推理队列；当活跃并发达到 `batchSlots` 上限或有界输入结束排空时，通过 `mail.yield()` 让出主线程以处理完成回调邮件与 Checkpoint Barrier。
- **固定亲和推理线程（`qwen-inference` / `resident-qwen`）**：
  - 启动时校验并绑定当前 TaskManager PID、原生线程 ID 与独占物理显卡 `FLINK_DECODER_GPU_UUID`（多卡部署通过一卡一 TaskManager 实例严格隔离）。
  - 循环驱动 `before_step()` → `engine.step()` → `after_step()` 推进活跃批次，在**相邻两个完整调度步之间**接纳新请求、执行两阶段混合恢复切换、合批提交 Token WAL 与触发超长序列的后缀 KV 冻结，并在请求完成时通过 `MailboxExecutor` 通知任务主线程。

### 2.2 连续批处理与防抢占物理页预算准入

单个 vLLM 实例在一次前向计算中可混合调度多条请求的解码步与新请求的分块预填充（最大活跃请求数由 `batchSlots` 控制，单步最大批处理 token 数由 `vllmPrefillTokens` 控制），并启用 `enable_prefix_caching=True` 自动复用本实例显存中驻留的公共前缀与混合恢复预热前缀。

为确保已冻结或待续算的 KV 物理页绝不因显存耗尽被 vLLM 抢占清空（Preemption），算子在接纳新请求前执行**全生命周期物理页预留准入（`can_reserve_pages`）**：
- vLLM 物理页大小固定为 `block_size = 16`（覆盖连续 16 个 token 位置；在 `Qwen2.5-VL-7B-Instruct` BF16 精度下，单个满页跨全部 28 层的 K/V 合计 **`896 KiB` / `0.875 MiB`**，单个位置约 `56 KiB`）。
- 新请求准备入槽时，算子核算该请求完整 `promptLength + maxTokens` 所需总页数，并加上**当前所有在途活跃请求跑满各自剩余 `maxTokens` 仍需新分配的页数**（同时扣除后台异步 D2H 尚未释放引用的物理页）。对于 M8 两阶段混合恢复中的前缀预热请求，同样按完整请求的 `promptLength + maxTokens` 预留页预算，确保预热写入 Prefix Cache 的 $`[0, r^*)`$ 物理页绝不会被驱逐。

### 2.3 进程内热备模型预驻留与延迟租约激活（`QwenPool` & ONNX 热备池）

在冷备模式下，备用 TaskManager 虽提前注册了空闲槽位，但算子未调度前处于空壳状态：一旦主 TM 故障，备机在 `DEPLOYING` 阶段跨网下载 `220.7 MiB` 作业 JAR（实测 ARM 侧约 `21.8 秒`），并在 `INITIALIZING` 阶段冷加载模型权重（YOLO ONNX 约 `1.9 秒`，Qwen2.5-VL-7B vLLM 高达 **`74.5 秒`**）。为此，系统实现了**零 Blob 传输 + 进程内热备预驻留 + 延迟租约绑定**机制：

1. **本地类路径直载消除 BlobServer 跨网传输**：各节点预先就位作业构件并通过本地类路径加载，省去首次接管时跨网拉取 `220.7 MiB` JAR 的 `21.8 秒` `DEPLOYING` 等待。
2. **JVM `-javaagent` 固定单线程预载与跨 ClassLoader 桥接**：
   - 备用 GPU TaskManager 启动时通过 `-javaagent` 触发系统类加载器中的 `lab716.warm.QwenPool.premain`，在进程级唯一守护线程 `resident-qwen` 内初始化 PemJa `PythonInterpreter` 与 `resident_qwen.Resident.preload()`，后台静默完成模型 SHA-256 校验、`LLMEngine` 构建、15 GiB 权重驻留显存及 KV 物理页池分配；ARM 检测备机同理在启动时预载 `maritime_yolo11n_640.onnx` 会话。
   - 当 Flink 将子任务调度至备机执行 `open()` 时，`NativeSession` 通过 `ClassLoader.getSystemClassLoader()` 反射调用 `QwenPool.acquire()` / 检测热备池认领会话，后续所有 `call()` 均投递回同一 `resident-qwen` 线程执行，100% 满足 PemJa `PyThreadState` 与 CUDA 上下文单线程亲和性。
3. **主备进度写入租约严格隔离（`progressOwner=false` → `activate()`）**：
   - **待命期零外部副作用**：`preload()` 以 `standby=True` 创建 `VllmDecoder`，强制 `assert self.engine.progress is None` 并标记状态文件 `state="warm", progressOwner=False`。待命备卡**不打开 `ArenaProgressStore`、不递增 `writer epoch`、不初始化 Kafka 事务生产者**，绝不干扰正在运行的主卡（真机核验备卡预载前后主卡进度与 Token WAL 的 `writer epoch` 恒保持为 `1`）。
   - **接管期百毫秒级激活**：仅当主卡退出、备卡算子执行 `QwenOperator.open()` 时，`Resident.activate()` 核对 `ENGINE_FIELDS` 一致性后调用 `bind_request_runtime(cfg)` 创建 `IndependentProgress` 抢占 `epoch = 2` 租约，算子 `open() → RUNNING` 耗时从 **`74.518 秒` 骤降至 `0.315 秒`**；任务释放时 `release()` 自动回收租约并异步重触发 `preload()` 回到热备态。

### 2.4 核心参数配置（M8 + 热备 + 在线流最新基线）

| 参数类别 | 参数名 | 推荐设置 | 作用与约束说明 |
| :--- | :--- | :--- | :--- |
| **拓扑与局部容错** | `jobmanager.execution.failover-strategy` | `region` | Flink 区域级故障恢复；快道与慢道 Region 故障互不连坐。 |
| | `visualRecoveryMode` / `recoveryMode` | `independent_kv` | 启用检查点轻量存请求 + 独立进度存储（兼容 `request`、`token_kv` 对照）。 |
| | `qwenProgressArenaMode` | `m8` | 启用 M8 自适应 $`r^*`$ 混合恢复 + 双线程 `O_DIRECT` Token WAL（向下兼容 `m4..m7`）。 |
| | `checkpointMs` | 离线 `30000` / 在线 `5000` | M8 检查点与 KV 彻底解耦，在线流采用 `5 s` 对齐检查点缩小故障回滚窗口。 |
| **引擎、批处理与热备** | `modelRoute / inferenceBackend` | `embedded / vllm` | TaskManager 进程内通过 PemJa 调用 `vLLM 0.18.0` `UniProc` 引擎。 |
| | `qwenParallelism / batchSlots` | `1..N` / `11` | GPU 解码子任务并行度（一卡一实例）与单实例连续批处理并发槽位数。 |
| | `vllmPrefillTokens` / `vllmPrefixCaching` | `2048` / `true` | 分块预填充预算与显存前缀缓存开关（M8 两阶段混合恢复依赖前缀缓存）。 |
| | `lab716.qwen.pool`（`-javaagent`） | `true`（常驻池） | 启用备机进程内单线程模型预驻留与 `activate()` 延迟租约绑定。 |
| **M8 自适应与双通道** | `qwenProgressRecomputeTokens` | `"auto"`（或 16 倍数） | 最优重算门限 $`r^*`$；`"auto"` 按实测带宽在 SATA 盘默认 `4096`、NVMe 盘默认 `1024`，且强制 $`\ge \text{align}_{16}(\text{visual\_end})`$。 |
| | `qwenProgressKvStepTokens` | `256` | 序列超过 $`r^*`$ 后触发一次后缀增量 KV 落盘的逻辑步长。 |
| | `qwenProgressTokenStep` | `2` | 全局解码步对齐合批刷 Token WAL 的步长，配合 `before_step` 严格保证 `outputLag max <= 4`。 |
| | `qwenProgressInitialTokenWalBytes / WalBytes` | `2 MiB` / `16 MiB` | Token WAL 首段预零化体积缩至 `2 MiB` 加速激活，用满后后台滚动分配 `16 MiB` 常规段。 |
| **在线流自适应抽帧** | `mediaMode` / `bounded` | `"live"` / `false` | 切换无界在线流模式；有界离线评测（`bounded=true`）自动关闭抽帧保证逐帧全检。 |
| | `LiveAdaptiveFrameGate` 帧龄阈值 | `0.5 s` / `1.8 s` | `< 0.5 s` 常态约 2 抽 1（奇数帧 `COAST` 外推）；`0.5~1.8 s` 4 抽 1 追赶；`>= 1.8 s` `EXPIRED` 跳过。 |

---

## 3. 检查点轻量化与 M8 自适应混合进度持久化

### 3.1 Flink Checkpoint 屏障行为：仅快照请求内容与游标位点

当 Flink Checkpoint Barrier 流经各区域算子时：
1. **大模型算子零引擎停顿、零 KV 状态写入**：`QwenOperator.prepareSnapshotPreBarrier` 不暂停 `qwen-inference` 推理线程，也不导出任何 KV 字节。托管状态仅快照尚未完成外部终态交付的**原始请求内容（`qwen-input-v1`）**（含 `requestId`、模型与生成配置签名、原提示词文本及图像校验引用）。
2. **工作日志与权威提交游标协同**：`WorkJournalSource` 快照单分区 Kafka `workTopic` 消费偏移量与已完结账本；快道融合与 `KafkaCommitOutbox` 同步保存已确认的 Kafka 日志位点（恢复时直接精准 `seek`，例如真机恢复仅需从 offset `136668` 追至 `136685`，彻底避免随运行时间线性膨胀的全表历史重扫）。即使在 943 帧满载压测下，全局 Checkpoint 仍保持 35/35 次 **100% 成功**、P95 仅 **`6.50 秒`**（对比 `token_kv` 检查点 P95 高达 `130.86 秒` 且仅完成 20/35 次）。

### 3.2 自适应最优重算门限 $`r^*`$ 与三段式序列切分

迭代实验（M4 → M7）揭示了推理态持久化的核心物理矛盾：
- **KV 磁盘 I/O 开销呈线性增长 $`O(L)`$**，而 **Transformer 注意力重算开销呈二次增长 $`O(L^2)`$**；
- 在消费级 SATA 盘（持续落盘实测 `41.9 MB/s`，软件 SHA-256 单份 158 MB 耗时 `508 ms`）+ RTX A6000 / RTX 3090 环境下，常规单帧图文请求（Prompt 约 2,730～2,750 token + 输出约 58～68 token）的 GPU 并行重算反而快于从磁盘读回并校验百 MB 级 KV（热备接管实测也再次印证：2,746 位置请求走 M8 Token WAL 重算至首个新 token 仅需 **`9.213 秒`**，比直接导入已落盘 2,746 位置 KV 的 **`12.638 秒`** 快 **`3.425 秒`**）；若强行落盘全部短请求 KV（如 M7 写入 `59.97 GiB`），还会击穿 SSD 的 SLC 缓存引发严重队头阻塞。

为此，M8 将每条请求的逻辑位置 $`[0, N)`$ 按**自适应最优重算门限 $`r^*`$** 统一划分为三段：

1. **前缀重算区 $`[0, r^*)`$（零 KV 落盘）**：
   - 门限计算公式：

     $`\displaystyle r^* = \text{align}_{16}\!\Big(\max\big(r_{\text{floor}}(B_{\text{disk}}),\; L_{\text{visual\_end}}\big)\Big)`$

   - 其中 $`L_{\text{visual\_end}}`$ 为请求中最后一张多模态图像 `visualRanges` 的结束位置，确保所有 `<|image_pad|>` 完整落在 $`[0, r^*)`$ 内，绝不切碎图像块；$`r_{\text{floor}}`$ 根据后台 `ArenaWriter` 实测 EWMA 写入带宽自动选档（SATA 盘 `< 500 MiB/s` 时取 `4096`，NVMe 高速盘取 `1024`；若磁盘队列排队预计超过 `kv_deadline`，则动态抬高至 `context` 前置跳过冻结）。
   - 对于常规单帧请求（最大长度 `2,820 < 4,096`），自动落入 $`L \le r^*`$ 区间，**实现 `0 GiB` KV 落盘**；对于超长上下文/多轮长推理请求（$`L > r^*`$），自动只持久化 $`[r^*, \text{kvEnd})`$ 后缀，省去前 $`r^*`$ 段写放大。
2. **后缀 KV 持久化区 $`[r^*, \text{kvEnd})`$（按大块增量落盘）**：
   - 当 $`L > r^*`$ 且新增未持久化后缀满 `qwenProgressKvStepTokens`（默认 `256` 位置）时，异步冻结并导出 $`[\max(r^*, \text{prev\_kvEnd}), \text{kvEnd})`$，在元数据中显式记录 `"recomputeEnd": r*`，保证有序分片链从 `recomputeEnd` 到 `kvEnd` 严格连续。
3. **尾部输出 Token 强持久区 $`[\text{kvEnd}, N)`$（独立 Token WAL）**：
   - 无论是否落盘 KV，所有请求已生成的输出 token 序列均由独立高频通道持久保护，故障时最多重算 **$`\le 4`$ 个输出 token**。

### 3.3 双通道解耦持久化流水线（`qwen-token-wal` + `qwen-arena`）

M8 在存储与线程层将“KB 级低延迟 Token 进度”与“百 MB 级大吞吐 KV 后缀”彻底解耦为两个独立的 `ArenaProgressStore` 实例与后台工作线程（均通过长驻 `owner_fd` 独占锁防脑裂）：

```mermaid
flowchart LR
    subgraph OWNER["推理主线程 (qwen-inference / resident-qwen)"]
        PRE["before_step() · 校验 len(selected)-durable < 4<br/>超限时等待 token_writer 追平"]
        STEP["engine.step() · 11 槽连续批处理前向"]
        POST["after_step() · 全局解码步计数 decode_steps++"]
        PRE --> STEP --> POST
    end

    subgraph TCHAN["通道 A：高频 Token WAL (qwen-token-wal 线程)"]
        TBOX["全局步对齐合批 (每 2 步或 urgent>=3 合并全部活跃槽位 + 终态前缀)"]
        TDIO["mmap 4 KiB 页对齐缓冲 · O_DIRECT | O_DSYNC 覆写预零化 WAL<br/>(2 MiB 首段加速启动 / 16 MiB 常规段滚动)"]
        TBOX --> TDIO
    end

    subgraph KCHAN["通道 B：大块后缀 Arena KV (仅 L > r* 触发)"]
        FREEZE["合批 Freeze [r*, kvEnd) · 双缓冲 D2H (96页/批) + 全内存 SHA-256 (0 回读)"]
        AWRITE["qwen-arena 线程：预分配 512 MiB 滚动 Arena 顺序写 + 单次 fdatasync + WAL 发布"]
        FREEZE --> AWRITE
    end

    POST -->|"1 次批量提交 (submit_tokens_batch)"| TBOX
    POST -->|"仅当 end - max(r*, frozen) >= 256"| FREEZE
    TDIO -.->|"更新内存 heads 推进 durable 计数"| PRE
```

关键工程优化点：
1. **全局解码步对齐合批**：由 `decode_steps % 2 == 0`（或任意槽位落后 $`\ge 3`$）统一将所有活跃槽位及 `record_terminal` 终态前缀合并为 **1 个 WAL 帧**提交，消除 11 槽奇偶步错相刷盘（943 帧刷盘次数从 M7 的 `4,267` 次降至 `2,888` 次）。
2. **页对齐 `O_DIRECT | O_DSYNC` 原地覆写与 `2 MiB` 快速首段**：对预零化 `wal-*.log` 使用 `mmap` 4096 字节对齐缓冲并以 `O_DIRECT | O_DSYNC` 覆写，绕开 Page Cache 脏页阻塞；首段预零化从 `16 MiB` 缩至 `2 MiB`，初始化耗时从 `0.728s` 降至 `0.422s`。
3. **死 KV 剪枝与全内存零回读**：已收到 Kafka 终态确认的请求通过 `mark_finished()` 在落盘前直接剪除排队 KV；主机内存直接完成组装与 SHA-256 校验，运行时磁盘回读恒为 **0 字节**。

---

## 4. 局部故障恢复、两阶段混合续算与热备秒级接管

### 4.1 故障域与背压域双重隔离

1. **故障域隔离（Pipelined Region 局部重启）**：实时感知融合主作业（Region 1）与大模型推理子图（Region 2）之间无直接 Flink Shuffle 数据边。任一侧进程或硬件故障时，JobManager 仅重调度受损 Region，健康侧子任务 Attempt 编号保持不变。
2. **背压域隔离（非阻塞有界门控）**：快道向慢道派发复核请求采用非阻塞有界门控与超时降级（超时记 `ABSTAIN`），确保慢道 GPU 切换期间快道实时轨迹输出零阻塞。

### 4.2 热备激活、双 Store 合并与两阶段混合恢复流程

当主 GPU TaskManager 故障退出、JobManager 将 Region 2 子任务调度至已预载模型的备份 GPU TaskManager 时，备卡在 **`0.315 秒`** 内完成会话认领与租约激活，并按 $`r^*`$ 执行纯重算或两阶段混合导入续算：

```mermaid
sequenceDiagram
    participant JM as Flink JobManager
    participant OP as QwenOperator (热备 GPU TM)
    participant POOL as QwenPool (resident-qwen 已驻留引擎)
    participant KFK as Kafka workTopic (事务账本)
    participant WAL as 独立双 Store (Arena + Token WAL)

    Note over POOL: 待命期：模型已驻留显存，progressOwner=false，epoch 不变
    JM->>OP: 1. 仅调度受损 Region 至空闲热备 decoder 槽位，注入 qwen-input-v1
    OP->>KFK: 2. ResultJournal 事务隔离旧实例，read_committed 跳过已提交终态请求
    OP->>POOL: 3. acquire() -> activate() -> bind_request_runtime() (open->RUNNING 仅 0.315s)
    POOL->>WAL: 4. 独占锁将 writer epoch 从 1 递增至 2，重放并合并 Arena WAL 与 Token WAL
    alt 情形 A：短请求无 KV 分片 (tokenOnly) 或切片损坏回退
        POOL->>POOL: 5a. 提交 prompt + 已确认 selected Token，恢复 xgrammar，并行 Prefill 重建上下文
    else 情形 B：长序列混合恢复 (0 < recomputeEnd < kvEnd)
        POOL->>WAL: 5b. 读取并校验 [r*, kvEnd) Arena 分片 (损坏则立刻回退情形 A)
        POOL->>POOL: 5c. 提交前缀预热请求 #hybrid-seed (长度 r*+1)，将 [0, r*) 写入 GPU Prefix Cache
        WAL-->>POOL: 5d. 正式请求命中 [0, r*) 前缀缓存，MarineCheckpointConnector 仅导入 [r*, kvEnd)
    end
    POOL->>POOL: 6. 吸收剩余未覆盖已确认 Token (<= 4 步内)，精确续算下一个新 Token
    OP->>KFK: 7. 生成完毕，通过 Kafka 事务原子提交 VISUAL_REPLY
```

---

## 5. 无界在线流双通道架构、自适应抽帧与交互式容错演练

面向真实航段连续在线接入与现场硬件故障演练，系统在离线有界回放底座之上构建了完整的无界在线流（`bounded=false, mediaMode="live"`）运行态与四宫格实时态势控制台：

### 5.1 原图输入流与检测输出流双通道解耦

1. **双通道独立驱动**：相机与雷达源按录制真实时钟节奏写入 Kafka `nav.image.v1` 与 `nav.radar.v1`。态势网关（`LiveBus` + `gateway.py` SSE）同时订阅上游 `nav.image.v1` 原图流与下游快慢道结果流：
   - **① 原始实拍（左上）**：由上游相机原图流独立驱动按真实帧率连续播放。当停止目标检测 TaskManager 时，**① 原始实拍持续推进零卡顿**（实测检测停机切换窗口内连续推进 `556～633` 帧新原图），直观呈现传感器源头不断流；
   - **② 目标识别（右上）/ ③ 雷达图像（左下）/ ④ 航行结果（右下）**：由 Flink 快道融合轨迹与慢道大模型视觉复核回执驱动；支持实时跟随模式与暂停逐帧同步回看模式无缝切换。
2. **协调与检测槽位分离**：相机/雷达 Source、自适应抽帧、雷达预处理、快道权威融合、事务 Sink 与 `NavigationReviewAgent` 统一运行在 `.189` 的 `coordinator` CPU TaskManager 上，ARM RK3568 节点（`.76 / .77 / .73`）**仅运行纯粹无状态的 `In-process camera YOLO11n` 算子**，避免检测节点切换时 12 个有状态算子在 ARM 小核上争抢初始化与跨网重扫 Kafka。

### 5.2 `LiveAdaptiveFrameGate` 推理前按帧龄三档动态抽帧

录像原始帧率为 **25 帧/秒**（1× 回放实测送入约 `23.6～23.9 帧/秒`），而单台 ARM RK3568 CPU 执行单次 `YOLO11n`（ONNX 推理 + 检测框解码）平均耗时约 **`115.8～116.7 ms`（持续检测上限约 `5.1～5.4 帧/秒`）**。为防止常态过载排队及故障恢复后把算力浪费在陈旧积压帧上，系统在 **YOLO 检测之前** 部署了 `LiveAdaptiveFrameGate`，相机仍按录制节奏发送，检测入口根据每帧到达 YOLO 前的实时落后时间 `lag` 动态分流：

| 帧到达 YOLO 前的落后时间 | `LiveAdaptiveFrameGate` 实际行为 | 下游融合与画面效果 |
| :--- | :--- | :--- |
| **`lag < 0.5 秒`（常态档）** | 偶数帧执行真实 YOLO 检测；奇数帧若上一条输出有有效检测，则跳过本帧 YOLO，以 **`COAST`** 状态交给跟踪融合；若缺少有效检测，则本帧仍做 YOLO。 | 节省约一半检测算力，奇数帧利用短时外推平滑更新画面，且 `detectionMissingFrames` 不连续累积（实测 `1,168` 条异常记录中 `detection_skipped` 误告警为 **`0` 条**）。 |
| **`0.5 秒 ≤ lag < 1.8 秒`（追赶档）** | 仅对 `frameIndex % 4 == 0` 的帧执行真实 YOLO 检测（1× 输入下约算 `5.9 帧/秒`），其余相机帧直接跳过。 | 自动匹配 RK3568 实测检测吞吐（`5.1～5.4 帧/秒`），抑制算子前排队膨胀（故障前轨迹落后原图由 `26 / 30 帧` 压降至 **`10 / 12 帧`**）。 |
| **`lag ≥ 1.8 秒`（过期跳过档）** | 将该帧记为 **`EXPIRED`**，跳过 YOLO，也不把该相机帧送入后续融合。 | 备机接管瞬间快速舍弃停机积压旧帧（真机实测首次运行 YOLO 前即跳过 **`532 帧`** 过期输入，首检帧进入推理时帧龄 `1.724 s`）。 |

关键语义保障：
- **新片段首帧优先建轨例外**：识别到新片段（Clip）的第一帧时，即使已超过时限也优先执行一次真实 YOLO 检测，为后续航迹跟踪建立初始真实观测。
- **按帧龄逐帧平滑换挡与高上屏率**：恢复后每取出一帧均重新计算实时 `lag`，依次经历 `EXPIRED` 过期跳过 → `4 抽 1` 追赶 → 常态约 `2 抽 1`；未选中做新 YOLO 检测的帧仍可由短时航迹外推更新，因此**右侧画面更新速率可高于模型实际检测速率**。
- **有界离线评测严格隔离**：有界模式（`bounded=true`）下不启用抽帧，第 06 航段 4 个 clip 共 **`943/943` 帧** 100% 逐帧执行 YOLO 检测，无漏检、无重复。

### 5.3 主备硬件池状态监控、受控故障注入与自动回池

在线控制台左侧集成 `3 + 3` 主备硬件状态卡片（目标检测 `.76 / .77 / .73` + 大模型推理 `.189` 多张 `RTX 3090 / A6000`），通过 `hardware.py` 融合 Flink REST 拓扑放置、GPU 显存容量与热备状态文件（区分 `运行中`、`热备就绪 · 模型已预载`、`正在分配 / 初始化`、`已离线`）。通过 `stop_tm.py` 基于 Linux `pidfd_open + pidfd_send_signal` 精确校验进程目录与启动时间戳后安全停止目标 TaskManager，并由独立会话守护进程 `tm_rejoin.py` 在备机接管后自动将原节点重新拉起注册回热备池，支持连续循环故障切换演练。

---

## 6. 真机实验验证与性能演进汇总

### 6.1 核心机制真机验收汇总

| 验证维度 | 实验设置 | 真机实测结果 |
| :--- | :--- | :--- |
| **连续批处理加速** | RTX A6000，943 帧逐帧视觉复核：单槽同步 vs 11 槽异步增量 | 整作业耗时从 `2,553.370 s` 降至 **`1,044.919 s`（缩短 59.08%）**，单帧 P95 从 `59.981 s` 降至 **`25.134 s`**，逐帧判定完全一致。 |
| **双缓冲 D2H 与页式加载** | 11 槽导出 `1,232 MiB` KV（96 页/批）；恢复加载 `856.625 MiB` 后缀（46 页/批） | 导出中位耗时 **`529.234 ms`**；双缓冲后缀加载中位耗时**降低 63.89%**；11 请求各 2,048 位置混合恢复选出 `r = 448`，续算逐 token 吻合。 |
| **预填充分块与在途增量依赖** | 2,759 位置图文请求按 `1024+1024+711` 分块 5 类故障 × 2 轮；C2 引用在途 C1 增量 `280 KiB` | **10/10 次**从预期下标（`1024` / `2048`）精确续算；C1 成功则从 C2 续算，C1 超时则拒绝 C2 回退至 C0，107 个输出 token 100% 一致。 |
| **M8 多模态混合恢复与损坏回退** | 31 项单元与真机回归：受控图文请求强杀重启；翻转共享 Arena 单字节重启；双进程脑裂竞争 | 受控图文请求**重算 `[0, 160)`、导入 `[160, 164)` 的 4 个 KV 位置并从下标 `164` 续算**；受损分片自动回退 Token 重放；旧进程迟到提交 100% 被拦截；11/11 请求逐 token 与 JSON 一致。 |

### 6.2 943 帧全量对照与 M0 → M8 迭代实测

在 `.189` 同一张 RTX A6000、第 06 航段全部 **943 帧**逐帧调用 Qwen2.5-VL-7B-Instruct、11 槽、22 条在途上限、30 秒对齐 Checkpoint 条件下，完整对照结果如下（均交付 943 份有效回复、无重复、943 条 `verdict` 判定逐条一致）：

| 方案与阶段 | 整作业耗时 | 943 份回复交齐 | 单帧 P95 | 快道 P95 | KV 写入量 | Checkpoint 成功数 / P95 | 未持久化输出 token (P95 / Max) |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: | :---: |
| **`request`（仅请求级重算）** | **937.772 秒** | **842.831 秒** | **21.460 秒** | **2.148 秒** | 0 GiB | 30/30 · **5.068 秒** | 无（全重算） |
| **`token_kv`（随检查点保存）** | 1,100.687 秒 | 936.421 秒（尾拖 63.3s） | 25.078 秒 | 2.702 秒 | 22.546 GiB（另回读 22.5 GiB） | 20/35 · **130.860 秒** | 随 30s~131s 检查点 |
| **M0 · 早期独立保存原型** | ~13,685 秒 | 13,586.5 秒 | 355.49 秒 | 47.700 秒 | ~141.80 GiB | — | P95 = 5（等待占 91%） |
| **M5 · 合并刷盘 + 队列满降级** | 1,107.465 秒 | 1,001.383 秒 | 27.560 秒 | — | 34.542 GiB | — | P95 = **56**（50 帧测） |
| **M6 · 512 KiB 切片 + Token 邮箱** | 1,553.487 秒 | 1,451.262 秒 | 36.944 秒 | 4.561 秒 | 1.876 GiB（剪枝 18.1 GiB） | 50/50 · 9.629 秒 | **4 / 4**（等待 527.8s） |
| **M7 · 双线程 + 全量 Prefill KV** | 2,294.317 秒 | 2,197.263 秒 | 59.526 秒 | 8.117 秒 | 59.971 GiB | 75/75 · 16.193 秒 | **4 / 4**（等待 1,032.4s） |
| **M8 · 自适应 $`r^*`$ + 步对齐 `O_DIRECT` WAL** | **1,100.798 秒** | **995.152 秒（尾拖 1.9s）** | **26.244 秒** | **3.747 秒** | **0 GiB（总 WAL 32.9 MiB）** | **35/35 · 6.498 秒** | **4 / 4**（等待 131.1s） |

### 6.3 M5 vs M8 冷启恢复速度九轮交错对照

在 `.189` 同一张 RTX A6000 上，对同一批 11 条 152-token 图文请求持久化至第 17 个输出 token 后强杀替换进程（冷启动加载模型），三组交错各跑 3 轮（99/99 份回复逐 token 一致），中位数如下：

| 计时区间（3 轮中位数） | M5（导入 1,848 KV 位置 = 106 MB） | M8 · 16 MiB 首段 | **M8 · 2 MiB 首段** | 对比结论 |
| :--- | ---: | ---: | ---: | :--- |
| Token WAL 首段预写零及同步 | — | 0.728 秒 | **0.422 秒** | 首段缩至 2 MiB 节省 `0.307 秒` |
| 替换进程启动 → 引擎就绪（冷载） | **82.113 秒** | 83.842 秒 | 83.329 秒 | 82s 大头为 JVM + vLLM 权重冷加载 |
| **引擎就绪 → 批量生成第 18 个 token** | 5.043 秒 | 3.971 秒 | **3.956 秒** | **M8 快 1.087 秒（21.6%）**；纯上下文重建 `0.427s` vs `1.298s`（**快 3 倍**） |
| **故障 → 批量生成第 18 个 token** | **89.623 秒** | 90.271 秒 | **89.889 秒** | 截至恢复点持平（仅差 `0.266 秒`） |
| **故障 → 11 份完整回复全部可见** | **90.951 秒** | 92.859 秒 | **92.895 秒** | 换取全量 `max <= 4`（对比 M5 P95 = 56）与 0 KV 写放大 |

### 6.4 Qwen GPU 热备预驻留 vs 冷备真机接管对照（`RTX 3090 #0 → #3`）

在 `.189` 的 0 号（主）与 3 号（备）RTX 3090 上均提前注册 Flink TaskManager，提交同图同提示词视觉请求并在前 16 个输出 token 持久化后向主 TM 发送 `SIGKILL`，实测热备（`QwenPool` 预载模型、接管时 `activate()` 拿租约）相对冷备的提速如下：

| 进度恢复路径 | 接管方式 | 备机算子 `open → RUNNING` | 停主 TM → 首个新 token（第 17 个） | 耗时降幅 | 停主 TM → 完整回复可见 | 租约与逐 token 一致性核验 |
| :--- | :---: | ---: | ---: | ---: | ---: | :--- |
| **M8 默认自动策略（Token WAL 重建）** | 冷备 | 74.518 秒 | 83.276 秒 | — | 84.718 秒 | 恢复前 16 token，第 17 token ID 均为 `66`，仅交付 1 次 |
| **M8 默认自动策略（Token WAL 重建）** | **热备** | **0.315 秒** | **9.213 秒** | **-74.062 秒（-88.94%）** | **11.511 秒** | `reused=true`，待命期 `epoch=1`，接管后升至 `2`；冷热备 66 token 完全一致 |
| **固定完整 KV 边界（导入 2,746 位置）** | 冷备 | 74.190 秒 | 84.045 秒 | — | 88.040 秒 | 导入 `2,731` 提示词 + `15` 输出位置，逐 token 与不中断基准 100% 一致 |
| **固定完整 KV 边界（导入 2,746 位置）** | **热备** | **3.028 秒** | **12.638 秒** | **-71.407 秒（-84.96%）** | **17.336 秒** | `reused=true`，首次前向仅输入第 16 个 token（ID `33821`），68 token **100% 逐一吻合** |

> **关键实证结论**：① `QwenPool` 热备将备机算子 `open → RUNNING` 从 `74.518 秒` 压缩至 **`0.315 秒`（快 236 倍）**，端到端生成首个新 token 缩短 **88.94%**；② 剥离模型冷加载噪声后，在 2,746 位置请求上 M8 默认 Token WAL 重算（`9.213 秒`）仍比磁盘导入 KV（`12.638 秒`）快 **`3.425 秒`**，从恢复端直接验证了自适应门限 $`r^*`$ 的有效性。

### 6.5 在线流自适应抽帧吞吐与检测主备热切演进实测

1. **不同倍速下的在线自适应抽帧实测（RK3568 `YOLO11n`）**：

| 在线回放场景 | 原图输入速率 | YOLO11n 实际检测速率 | 单次检测平均耗时 | 抽帧与画面外推表现 |
| :--- | ---: | ---: | ---: | :--- |
| **第 08 航段 · 1× 实时（1,517 帧）** | **23.9 帧/秒** | **5.4 帧/秒**（实检 352 帧） | **116.7 ms** | 常态/追赶动态切换，未实检帧经短时外推平滑更新画面 |
| **第 06 航段 · 2× 倍速（943 帧）** | **47.2 帧/秒** | **5.1 帧/秒**（实检 109 帧） | **115.8 ms** | 输入翻倍下检测算力恒定受控、不积压崩溃 |

2. **检测节点（`.77 ↔ .73`）在线故障切换三轮架构演进对照**：

| 优化阶段 | 故障前轨迹落后原图 (P50 / P95) | 备机 YOLO `INITIALIZING` | 备机 `RUNNING` → 首条新轨迹可见 | 停止检测 TM → 首条新输入检测轨迹可见 | 关键瓶颈突破 |
| :--- | :---: | ---: | ---: | ---: | :--- |
| **阶段 1：三档抽帧初版（全算子驻 ARM + 30s CKPT）** | 26 / 30 帧 | ~2.0 秒 | 25.981 秒 | 51.644 秒 | 原图持续推进 `556` 帧不卡，跳过 `532` 帧旧输入 |
| **阶段 2：`.189` 协调拆组 + 5s CKPT + Kafka 游标** | **10 / 12 帧** | ~2.0 秒 | **1.182 秒**（实检帧 `2.433 秒`） | 28.366 秒 | 消除融合在 ARM 重启与全扫 Kafka，`RUNNING` 后提速 **95.5%** |
| **阶段 3：本地类路径免传 220.7 MiB JAR + ONNX 热备池** | **10 / 12 帧** | **0.450 ～ 0.466 秒**（认领 `27.2～30.0 ms`） | ~1.2 秒 | **5.694 ～ 6.321 秒** | 砍掉 `21.8s` Blob 下载与 `1.4s` 模型冷载，总耗时较初版**缩短 88%+** |

---

## 7. 已实现清单（截至 2026-12-10）

### 7.1 进程内多模态执行与连续批处理
- [x] **三类模型均在 Flink TaskManager 进程内运行**：CPU 侧按帧类型同步调用 `YOLO11n`（ONNX Runtime）与 `FCOS-Polar`（PyTorch）；GPU 侧通过 PemJa 在 JVM 进程内嵌入 CPython + `vLLM 0.18.0`（`UniProc`）运行 `Qwen2.5-VL-7B-Instruct`（BF16），核验推理 PID 与 TaskManager PID 一致。
- [x] **双线程解耦、Mailbox 协同与连续批处理**：独立固定亲和推理线程连续推进多槽位混合前向（`batchSlots = 11`），完成/异常经 `MailboxExecutor` 回调 Flink 任务主线程；943 帧实测相比单槽同步将整作业耗时缩短 **59.08%**（`2,553.4 s → 1,044.9 s`）。
- [x] **公共前缀复用与全生命周期防抢占页预算准入（`can_reserve_pages`）**：开启 vLLM 显存前缀缓存，并在新请求入槽前预留全部活跃请求跑满 `maxTokens` 所需的物理页，杜绝推理中途抢占清空。

### 7.2 Flink 检查点、异步增量 KV 与双缓冲搬运
- [x] **检测中断按帧重算与最终报告按 `requestId` 幂等落库**：验证 YOLO11n / FCOS-Polar 重启重算框坐标与置信度完全一致，验证数据库回滚重试与回执丢失重试均只落库一行。
- [x] **Checkpoint 边界 Token+KV 对齐保存与主动续算**：完成全量异步 KV 快照（A1.0）、增量异步 KV 快照（`280 KiB` 净载荷逐层一致）、预填充分块恢复（`10/10` 次从 `1024/2048` 精确续算）及在途父检查点依赖（C2 引用在途 C1，C1 成功续算 / 超时拒绝回退 C0）。
- [x] **双缓冲 D2H 搬运与页式双缓冲 H2D 后缀加载**：GPU→主机 96 块/批（`84 MiB`）双缓冲搬运 `1,232 MiB` 中位仅 `529.2 ms`；主机→GPU 46 页/批（`40.25 MiB`）双缓冲加载中位耗时降低 **63.89%**；页式混合恢复 11 请求各 2,048 位置选出 `r = 448` 逐 token 吻合。
- [x] **KV 损坏自动降级按已确认 Token 续算**：单槽增量分片损坏、双槽整份 KV 损坏与共享 Arena 单切片比特翻转后，均能自动回退为原始输入 + 已确认 Token 重建上下文续算，同批健康请求不受影响。

### 7.3 独立进度持久化与 M8 自适应混合恢复
- [x] **轻量检查点存请求 + 独立进度目录（M3 → M8 全链路演进）**：Flink Checkpoint 彻底脱离 KV 导出（35/35 次全成功，P95 `6.50 s`），独立进度存储演进至 `ArenaProgressStore`（预分配滚动 Arena + 全内存 SHA-256 零磁盘回读 + `epoch` 独占锁防脑裂 + 终态死 KV 剪枝）。
- [x] **双通道解耦与全局步对齐 `O_DIRECT | O_DSYNC` Token WAL**：独立 `qwen-token-wal` 线程按全局解码步对齐合批落盘（`2 MiB` 预零化首段 + `16 MiB` 常规段，`2,888/2,888` 次全部走 `O_DIRECT`），严格保证未持久化输出 token **最大值 $`\le 4`$**。
- [x] **自适应最优重算门限 $`r^*`$ 与零侵入两阶段混合恢复（M8）**：自动按存储带宽与多模态 `visualRanges` 边界计算 $`r^*`$；943 帧常规短请求（最大 2,820 位置）零 KV 落盘整作业达 `1,100.8 s`（较 M7 缩短 **52.02%**，磁盘落盘较 `token_kv` 减少 **99.86%**）；受控图文重启验证 **`[0, 160)` 前缀预热重算 + `[160, 164)` KV 精确导入 + `164` 续算**，31 项回归测试全部通过。

### 7.4 异构主备自动迁移、进程内热备预驻留与无界在线流演示系统（最新成果）
- [x] **双 Region 故障隔离与 `1 主 + 2 备` 连续自动迁移**：在 943 帧相机 + 564 次雷达全量回放中完成检测节点 `.76 → .77 → .73` 与 GPU `.189` `0 → 2 → 3` 号 RTX 3090 连续自动迁移，双向切换互不连坐。
- [x] **三组异构槽位拆解（`coordinator` / `detector` / `decoder`）与本地类路径零 Blob 部署**：将协调融合与事务 Sink 迁至 `.189` x86 节点并配合 Kafka 游标位点恢复，消除备机 `220.7 MiB` 作业 JAR 跨网重传，使检测备机 `RUNNING` 后首条新轨迹可见时间从 `25.981 s` 降至 **`1.182 s`**。
- [x] **YOLO11n 与 Qwen2.5-VL 双池进程内热备预驻留（`QwenPool` 延迟租约激活）**：检测备机 ONNX 会话认领仅 **`27.2～30.0 ms`**，端到端切换从 `51.644 s` 压降至 **`5.694～6.321 s`**；Qwen GPU 热备待命期严格保持 `progressOwner=false` 不抢租约，接管时 `open → RUNNING` 从 `74.518 s` 降至 **`0.315 s`**，停主卡至首个新 token 从 `83.276 s` 降至 **`9.213 s`（缩短 88.94%）**，2,746 位置完整 KV 热备导入组 `12.638 s` 续算 68 token 逐一吻合，常驻池 `2 / 4 / 5` 号 GPU 全部热备就绪。
- [x] **无界在线流双通道解耦、`LiveAdaptiveFrameGate` 三档动态抽帧与四宫格实时容错控制台**：上线原图与检测双通道 SSE 网关、`0.5s / 1.8s` 三档动态抽帧与 `COAST` 外推（`0` 跳检误告警、离线 `943/943` 全检回归不变）、四宫格态势观测界面及基于 `pidfd` 的节点受控停机与 `tm_rejoin.py` 自动回池闭环。

---

## 8. 远期架构演进：大模型算子三层容错体系

面向更大参数规模（如多卡张量并行 `TP = 4`）与多实例高吞吐集群部署（如算子并行度 `P = 3`，每个子任务对应 1 台 4-GPU 节点上的独立模型实例），在现有“轻量检查点 + M8 独立混合进度 + Region 局部恢复 + 进程内热备池”底座之上，系统远期演进为**由底向上的三层递进式容错架构**，按故障半径将状态正交分层：**显存态（L1）、进度态（L2）、契约态（L3）**，尽量在最低层级原地消化故障。

### 8.1 三层容错总览与状态分层

| 容错层级 | 典型故障场景（以 `P=3, TP=4` 为例） | 保护的状态层 | 核心容错与恢复机制 | 目标 RTO | 进度损失 (RPO) | 波及范围 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **L1：GPU 设备层** | 单节点 4 卡 TP 中坏了 1 张 GPU（ECC 错误 / Xid 掉卡） | **显存态**（VRAM KV 分片） | 卡级独立 Worker 子进程隔离 + 温备 GPU 顶替 + `4+1` 跨卡 XOR 奇偶校验原地重建 KV | **百毫秒 ～ 2 秒** | **0 Token**（仅重试当前步） | 仅当前实例单步微抖动，**Flink 零感知** |
| **L2：子任务/实例层** | 单台 4-GPU 节点整机宕机或单个子任务 JVM 崩溃 | **进度态**（共享 Arena KV + Token WAL） | **实例级独立 Flink Region** + **热备实例秒级激活 / 存活实例进度窃取（Work Stealing）** | **1 ～ 9 秒**（热备/存活接管） | **0 ～ 4 Tokens**（最近 1 个 Token WAL 步） | 仅故障的 1/3 实例，**其余健康实例与主作业零中断** |
| **L3：算子全局层** | 多实例雪崩 / 进度存储损坏 / 算子与模型版本升级 | **契约态**（Flink Checkpoint 请求） | 全局 Checkpoint 回滚请求内容 + 终态账本幂等跳过 + 择机复用外置进度或洁净硬重置 | **十秒 ～ 分钟级** | 零（账本+可用进度）至最近一次 Checkpoint | 算子全局或整作业一致性回退 |

### 8.2 L1（最底层）：实例内单卡 GPU 热备容错

在 `TP = 4` 节点内配置同机备用 GPU（`4 + 1` 卡架构），单卡故障时在算子子任务内部直接换卡续算，不触发 Flink TaskManager 重启：
1. **控制面与卡级 Worker 子进程解耦**：将 Flink TaskManager（JVM + EngineCore 控制面）与 GPU 上下文解耦，4 张活跃卡各自运行在独立本地 CUDA Worker 子进程中。单卡发生不可纠正硬件错误时仅退出对应 Worker，其余 3 张健康卡的显存权重与 3/4 KV 分片保持完好。
2. **温备权重与 `4+1` 跨卡 XOR 奇偶校验原地重建 KV**：备用卡预驻留权重分片消除冷加载延迟；每完成 1 个满物理页（16 tokens），4 张活跃卡通过 NVLink/PCIe 异或生成校验页 $`P = K_0 \oplus K_1 \oplus K_2 \oplus K_3`$ 存入备用卡显存或主机内存（额外开销 25%）。切卡重构通信组后直接异或 $`K_k = \bigoplus_{i \ne k} K_i \oplus P`$（或结合 M8 前缀重算），**无需读盘即可百毫秒级原地还原丢失的 1/4 显存分片**。

### 8.3 L2（中间层）：大模型算子子任务级隔离与存活实例接管

1. **多分区直连独立 Pipelined Region**：将工作日志拆分为多分区（如 `workTopic` 3 分区），在 Flink 作业图中构建 3 条无跨实例 `keyBy` 交叉边的独立子流（`Source_i -> Qwen_i -> Publish_i`），使 3 个模型实例成为 3 个互不连通的 Pipelined Region，单节点宕机绝不连坐其余健康实例；同时上游路由层可实施**前缀感知路由（Prefix-Aware Routing）**最大化显存 Prefix Cache 命中率。
2. **存活实例“进度窃取（Work Stealing）”与热备补位协同**：依托共享目录中的 M8 Token WAL 与 Arena KV，某实例失联后，既可由已预载权重的热备 GPU 节点在秒级（实测 `9.2 秒`）直接认领分区续算，也可由存活健康实例利用空闲 `batchSlots` 抢占 `epoch` 锁在 **1～5 秒内**先行接管未完结请求。

### 8.4 L3（最上层）：算子全局 Checkpoint 兜底与三级故障升级熔断

```mermaid
flowchart TD
    ERR["捕获异常或节点心跳超时"] --> J1{"是否单卡硬件故障且同机备卡就绪？"}
    J1 -->|"是 (且时间窗内切卡 <= 1 次)"| L1["L1 设备层热切：备用卡顶替 + 4+1 XOR 校验原地重建 KV"]
    J1 -->|"否 / 多卡同挂 / 无同机备卡"| J2{"是否单条“毒丸请求”连续致崩？"}
    J2 -->|"同一 requestId 连续致崩 >= 2 次"| POISON["毒丸熔断：隔离该请求记为 FAILED/ABSTAIN，保护其余请求与实例"]
    J2 -->|"节点或单子任务故障 (其余实例或热备池健康)"| L2["L2 子任务层恢复：热备实例 0.3s 激活 / 存活实例窃取进度续算"]
    L1 -.->|"切卡或通信组重建失败升级"| L2
    L2 -.->|"多实例雪崩 / 共享存储异常 / 版本升级"| L3["L3 算子全局恢复：回滚至最新 Flink Checkpoint (轻量请求契约)"]
    L3 --> L3A["L3a 加速全局恢复：跳过事务账本已完结请求 + 复用校验完好的外置 WAL/KV"]
    L3 --> L3B["L3b 洁净硬重置 (Clean-Slate)：丢弃外置进度，纯凭 Checkpoint 请求从头重算"]
```

- **毒丸请求隔离（Poison Pill Isolation）**：在共享元数据记录每条 `requestId` 的原生崩溃计数 `attemptCrashes`，连续致崩 2 次直接熔断跳过，防止畸形输入在实例间扩散并将整套算子拖入 L3 重启死循环。
- **L3a / L3b 双模全局恢复**：L3a 面向集群网络抖动/多节点重启，回滚全局 Checkpoint 后跳过事务账本已完结请求并复用校验完好的外置 WAL/KV；L3b 面向模型换权重、引擎升级或进度存储彻底损坏，一键丢弃外置进度，100% 依靠 Flink Checkpoint 保存的原始请求内容从零重算。
- **三层演进现状**：目前**阶段一（L3 轻量契约底座 + M8 单实例混合进度存储 + `1 主 + 2 热备` 进程内预驻留秒级接管）已全部落地并完成真机验收**；后续按需推进**阶段二（L2 多实例独立 Region + 存活窃取 + 毒丸熔断）**与**阶段三（L1 `TP=4` 卡级 Worker + `4+1` XOR 校验页）**。

---

## 9. 开放架构问题与后续优化清单

除上述三层容错主线外，其余围绕缓存复用与弹性调度的长期开放问题详见同目录《[Flink进程内大模型推理算子开放问题清单.md](Flink进程内大模型推理算子开放问题清单.md)》。结合最新真机验收与在线观测运行表现，下一阶段重点工程优化项如下：

1. **检测算子独立 Region 彻底解耦与热备尾段冷态消除**：
   - 目前停检测 TM 仍会带动 `.189` 同 Region 的协调融合算子执行一次约 `2.2 秒` 的状态重建（使检测切换停留在 `5.7～6.3 秒`）；下一步可仿照大模型 `WorkJournal` 模式引入中间检测流（`nav.image.v1 → [独立 Region: YOLO11n] → nav.detection.v1 → 协调融合`），实现检测 TM 切换时协调融合算子 **0 重启**、切换耗时压向 **`1.5～2 秒`**，并调大 `.189` 协调 TM 的 `taskmanager.memory.jvm-metaspace.size`（如 `512m`）防止多次类加载耗尽 Metaspace。
   - 在 `QwenPool.preload()` 预热末尾追加一次不落盘的极短 `xgrammar` 结构化输出哑请求热身，提前完成语法状态机与首次前向算子编译，进一步压缩 `9.213 秒` 中除 `open → RUNNING (0.315 秒)` 外的首次生成冷态耗时。
2. **在线观测控制台稳定性闭环与可视化交互打磨**：
   - 修复 `.76` 检测节点控制心跳接入以完整呈现 `3 + 3` 对称热备池；在 `/api/hardware` 透出 Flink `/jobs/<id>/exceptions` 根因摘要并提供作业 `FAILED` 时的一键重开与终态卡片状态收口；
   - 消除前端空态裂图图标、补齐面板空态提示与实时“原图/检测帧差 + 最近一次主备接管耗时战绩”可视化徽章。
3. **独立物理盘隔离 Token WAL 残余 `131.1 秒` 同盘等待**：将仅 `32.9 MiB` 的 `qwenTokenWalDirectory` 挂载至不与 Kafka Broker 共用的独立 SSD/NVMe，消除共享 SATA 盘 `SYNCHRONIZE CACHE` 底噪，使 M8 常态整作业耗时进一步逼近 `request` 无持久化基线。
4. **单请求超时/主动取消、LMCache 多级前缀缓存与异构资源池弹性伸缩**：支持对单条 `requestId` 发出超时/取消指令并在安全步边界释放显存页；评估跨请求/跨实例主机内存二级前缀缓存（LMCache）与前缀感知路由的协同收益；结合单槽完成率与积压指标实现检测池与 GPU 推理池的解耦弹性扩缩。
