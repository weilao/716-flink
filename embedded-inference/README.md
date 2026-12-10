# 716 进程内观测推理作业 · v1.1

`FastSlowEmbeddedJob` 接入相机和毫米波雷达，快道发布实时结果，GPU TaskManager 内的一份 Qwen 权重生成报告并处理异常复核。原三流数据也可通过 `legacy_replay` 接入。构建、Kafka 主题、作业提交及恢复配置见[快慢双路运行说明](k8s/fastslow/README.md)。

五节点三流回放使用 `FusedReplayJob`。CPU TaskManager 执行双检测与导航融合，GPU TaskManager 为每份快照生成评估与建议。部署参数和启动顺序见[Standalone 运行说明](standalone/README.md)。

Java 17、Flink 2.3.0。独立入口 `org.example.marine.embedded.EmbeddedJob` 用于离线帧回放。光电和声呐分支各自加载一次现有检测器，同一 TaskManager 内的 PemJa JNI、CPython、ONNX Runtime 或 PyTorch 执行推理。每份单帧检测结果连同观测摘要交给 Qwen 生成说明。三路融合和现有集群 Agent 作业仍有各自的入口。

## 准备

1. 在 Linux TaskManager 上安装与其架构匹配的 Java 17、CPython 3.11 或 3.12（带共享库）、PemJa 0.5.7。将对应的 pemja-0.5.7.jar 置于 Flink 的 lib 中，并确保同版本 PemJa 的本地动态库可加载。所有节点使用兼容的环境。FileSource/FileSink 需要匹配的 Flink files connector。
2. 在配置指定的 Python 环境中安装本模块 requirements.txt 中的依赖。仓库原始 YOLO 权重使用 ONNX opset 22，本模块固定使用 ONNX Runtime 1.25.1。两个检测器复用项目 CPU 版适配器。Qwen 默认 CPU；使用 GPU 时为对应后端构建 llama-cpp-python 并配置 gpuLayers，在调度侧分配设备。
3. 将本模块的 marine_native.py、同级部署目录 runtime/polar_pooling.py（放在算子模块目录）、项目的 05_本地联调（含 models）、相邻的 02_多模态算子层，以及 Qwen GGUF 分发到各节点。模型和输入按摘要校验。示例配置中的 GGUF 摘要对应本项目使用的 qwen2.5:3b 权重。多机时输入文件、帧文件、输出及 checkpoint 存储应在恢复节点可读，示例 file URI 适用于本机或同路径挂载的共享存储。
4. 复制 config.example.json 并填写实际路径与并行度。在本目录执行 `mvn package`，提交 `flink run -c org.example.marine.embedded.EmbeddedJob target/embedded-inference-1.1.0.jar /path/to/config.json`。配置文件在提交端读取，各节点按其中的路径加载模型。专属设备须在集群端落实，例如独立推理集群和设备可见性限制。

## 输入输出

默认读取有界 JSONL 文件。将 input 设为目录并配置 discoveryMs（例如 1000）即可持续发现新增的不可变文件，空闲期间仍可做 checkpoint；中途故障实验使用此模式。每行一个 UTF-8 JSON 对象。可选字段 revision 和 eventTime 随结果保留。image 指向 frames 根目录下预处理完成的普通图像，imageSha256 是该文件的实际 SHA-256；声呐分支接收可解码的单通道强度图。上游的 NPZ 深度归档和原始声呐二进制需要先转换为约定的帧格式。

```json
{"snapshotId":"S042","modality":"sonar","imageId":"sonar-42","image":"frames042.png","imageSha256":"替换为64位小写十六进制摘要","summary":{"quality":"可用"}}
```

modality 取 optical 或 sonar。结果含 requestId、原快照和图像标识、检测框、类别、置信度、模型信息、说明及输入证据标识。无效输入或模型生成结构错误记录为 failed。设备或模型运行库故障按 restartAttempts 限制重试，默认三次，每次间隔五秒。cpuThreads 控制每个 Qwen 实例的 CPU 线程数，默认四个。每个新独立回放使用独立输出目录；同一恢复链路使用相同输出目录和 checkpoint。稳定 UID、按请求保存的完成标志和 FileSink 的 checkpoint 提交共同处理恢复后的重复发布。

## 数据库交付

示例配置的 resultEndpoint 指向已有 Sink 服务的新路由 /embedded-report。服务节点需要部署本版本 runtime/services.py，并将 var 保存在持久磁盘。所有写入子任务和作业重放使用同一服务和数据库文件 var/embedded-reports.sqlite。可用 `SELECT request_id, payload FROM embedded_reports` 检查首份报告。数据库模式下 output 不参与交付；旧配置省略 resultEndpoint 时仍写 FileSink。

接收端以 request_id 为主键，原子插入完整报告并在提交后返回 inserted；同一 ID 的后续报告返回 exists，保留第一份内容，包括失败报告。Flink 同步等待包含相同 requestId 的响应。每次等待上限 deliveryTimeoutMs（默认 5000），总尝试次数 deliveryAttempts（默认 3）。未确认时重发相同请求，耗尽后抛出异常，交给作业重启策略。算子内部 published 标记记录向下游发出；数据库提交或确认已有记录才完成外部交付。从已有 FileSink 切换后，若需将历史报告写入数据库，应从原始输入重新回放。

## 解码和故障验证

用作业 JSON 的 `recoveryMode` 选择大模型的恢复粒度。Standalone 配置生成器支持 `--recovery-mode request` 和 `--recovery-mode token_kv`。已有作业省略此项时沿用 `token_kv`。

| recoveryMode | 活跃报告随 checkpoint 保存的内容 | TaskManager 恢复后的行为 |
| --- | --- | --- |
| `request` | 原始请求、输入快照和可重读媒体引用、入槽时冻结的历史摘要、模型与生成配置标识 | 先按 requestId 查询已提交报告。未提交时从 assessment 开始，校验通过后重新生成 advice。整个过程可在数据源空闲时启动。 |
| `token_kv` | 当前阶段、已完成阶段结果、已选 token 前缀；启用 saveKv 时也保存 KV 边界及数据或引用 | 先查询已提交报告。未提交时在保存的阶段恢复，导入可用 KV，回放尚未进入缓存的已知 token。配置 saveKv=false 时使用已确认的 token 重建上下文。 |

两种模式沿用相同的报告 ID 和落库去重。尚未入槽的请求保存在 Flink 等待队列，首次入槽时固定该流最近五份已提交报告的摘要。请求级恢复时，生成中使用的 KV 和阶段结果仅随当前进程存活。即使原作业配置启用了 `saveKv`、`incrementalKv` 或 `asyncKvSnapshot`，选 `request` 后也可直接取 checkpoint，无需等待推理线程或提供 KV 存储目录。概率采样重跑一份尚未提交的报告时，生成内容可能变化。

Qwen 每个子任务加载一份模型，使用一个原生上下文和一个推理线程。`batchSlots` 控制同时生成的请求数，`context` 是每条请求的上下文预算，KV 容量随槽位数增加。第一条请求到达即可推理。新请求进入空闲槽位后可复用驻留的公共 token 前缀。两个活跃序列就绪时，推理线程将每个序列的下一步输入放入同一次 `llama_decode`，按返回行分别采样。配置 `greedy` 时选最高概率的 token，`probability` 时按采样分布选取 token。报告生成同时使用对应阶段的 JSON 语法约束。

内嵌 vLLM 文本报告可配置多个槽位，例如 `batchSlots=15`。llama.cpp 文本报告支持一槽或双槽，照片报告使用单槽。每个阶段向推理线程提交一次生成任务，阶段完成时通过 mailbox 返回评估或建议。同一平台、同一回放中的报告可以在不同槽位并行。每份报告占用槽位时固定当时已提交的最近五份摘要，保存在 `history_at_start`。每条请求独立校验评估、生成建议，结果库按 `requestId` 首次持久化后，算子把该报告的摘要加入流历史。较晚输入的请求可以先完成。

在 `token_kv` 模式下，checkpoint 到来时，推理线程在同一批解码步结束后为每个活跃槽位记录进度。启用 `saveKv` 时导出对应的 KV。`checkpointPauseTimeoutMs` 默认 120000 毫秒。有界输入结束时，算子等所有报告交付后结束。

在 `token_kv` 模式下，`saveKv=false` 保存输入和已选 token。`saveKv=true` 时每次本地调用推进一个解码步。完整 KV 模式使用 `incrementalKv=false`。导出前，算子核对已选 token，并通过原生接口同步设备。每条快照含前缀摘要、格式和 `kvCoveredOutputTokens`，覆盖数从提示词之后计数。配置 `kvSnapshotDirectory` 后，每条序列的完整 KV 写入独立对象，Flink 状态保存引用和 token 进度。省略该目录时，完整 KV 字节直接保存在 Flink 状态里。恢复使用已全局完成的 checkpoint。

vLLM 后端使用 `saveKv=true` 恢复时，先核对模型、输入、阶段和已确认的 token 前缀。若外部 KV 对象缺失、截断或内容校验失败，受影响的请求从原始输入和已确认的 token ID 重建上下文，接着生成下一个 token。双槽中的另一条请求可继续导入自己的有效 KV。增量模式在降级后首次导出 KV 时从位置 0 建立新基线。请求身份或前缀不匹配、设备执行异常仍会报错。[真机故障验收记录](experiments/vllm-a1/corrupt-kv-recovery.json)

`python verify_recovery.py config.json` 使用真实 GGUF，对照连续生成、token 回放、较旧 KV 加尾部 token 和损坏 KV 回退。它验证原生解码边界。集群故障验收另需在成功 checkpoint 后终止测试 TaskManager，从该 checkpoint 重启，并核对 FileSink 结果的 requestId、已提交前缀、checkpoint 字节数和恢复时延。测试 1→2→1 应当保留相同算子 UID、最大并行度和生成版本。

## Qwen 全量 KV 异步快照

A1.0 的单 GPU、vLLM 0.18.0 全注意力后端可在解码步之间冻结当前请求的完整 KV。启用时设置 `saveKv=true`、`incrementalKv=false`、`asyncKvSnapshot=true`，并提供 `kvSnapshotDirectory` 作为跨 TaskManager 可访问的持久化目录。默认 `asyncKvSnapshot=false`。A1.0 报告入口支持一槽和两槽。

对于结构化文本输入，同时启用 `saveKv=true`、`asyncKvSnapshot=true` 和 `incrementalKv=true` 可使用异步增量 KV。每个请求的每个生成阶段单独保存基线，后续屏障从最近一次已知全局成功的同阶段边界搬运并上传新增位置。覆盖位置相同时只发布清单。若上轮仍在途，两轮都从同一份已确认的基线派生。若父链超过分片上限，下一次需要追加数据时重新保存基线。托管状态在每次取点时保留完整的已选 token ID。

例如，上轮已选出第 50 个 token，KV 覆盖至第 49 个；本轮已选出第 55 个，KV 覆盖至第 54 个。若上轮已全局成功，本轮会保存第 50～54 个输出 token 的 KV。恢复器从当前清单加载基线和增量，把第 55 个已知 token 送回模型，生成第 56 个。旧格式恢复后首次异步增量取点建立新基线。如果已确认的分片损坏并走 token 重建，新的基线从重建后的 KV 生成。

冻结时为已写满的物理页登记引用，把尾页的有效位置复制到独立显存，并记录各阶段的 token ID、KV 覆盖位置、执行尝试和清单地址。推理线程随即可以继续生成或复用槽位。复制流将冻结内容搬到锁页内存，后台写盘、上传并核对对象字节数和 SHA-256，最后发布清单。Flink 在托管状态和清单上传都完成后确认本子任务的 checkpoint。恢复会校验请求、阶段、模型及 token 前缀，从已完成的清单导入，遇到损坏的 KV 时按已确认 token 重建。

| 配置项 | 默认值及含义 |
|---|---|
| `kvSnapshotStagingDirectory` | JVM 临时目录。可设为运行节点上的专用可写目录，例如 `/home/wyh/716-flink/data/kv-stage`。 |
| `kvSnapshotCopyBatchBlocks` | 每批默认 96 个物理块。省略该项时受主机缓冲和 GPU 暂存预算约束。 |
| `kvUploadVerifyMode` | 异步全量和异步增量 KV 写入 S3 时默认使用 `server-sha256`。显式选择 `readback` 可逐个上传并完整回读 KV。其他存储默认使用 `readback`。 |
| `kvServerSha256Capability` | 可选，用于指定 GPU TaskManager 上验收记录的绝对路径。省略时从 Flink 配置目录的 `kv-server-sha256/capability.json` 读取。启动时核对实际端点、桶及已验证的大小上限。 |
| `kvUploadFileConcurrency` | 每个子任务同时上传和验证的 KV 文件数。默认 2，设置为 1 可做串行对照。 |
| `kvSnapshotMaxParts` | 异步增量模式下，每条请求、每个阶段的基线和增量对象合计上限。默认 64，可设为 1～256。 |
| `kvSnapshotHostBufferBytes` | 每块锁页主机缓冲默认 96 MiB，共两块，所有在途 checkpoint 共用。 |
| `kvSnapshotDeviceStagingBytes` | GPU 搬运暂存上限。默认每个设备暂存缓冲可用单块主机缓冲的等量空间，开启双缓冲时默认合计 192 MiB。 |
| `kvSnapshotTailBytes` | 所有在途 checkpoint 的尾部副本合计上限，默认 128 MiB。 |
| `kvSnapshotDiskBytes` | 所有暂存中 KV 文件的合计上限，默认 16 GiB。 |
| `kvSnapshotMaxPinnedBlocks` | 快照引用的不同完整物理块上限，默认采用当前引擎可用块数。 |
| `kvSnapshotTimingAudit` | 默认关闭。设为 `true` 并提供 `auditDirectory` 可保留每次冻结、各批 D2H 完成和文件写入计时。每步生成时戳另外写入已配置的 `batchAuditFile`。 |

启动时按实际模型的层数、KV 形状和精度验证搬运预算。Qwen2.5-VL-7B-Instruct BF16 的 96 个物理块占 84 MiB，双设备缓冲实际分配 168 MiB。显式指定的批大小超出预算时，启动会报告所需空间。生成请求按设备空闲块准入，为正在解码的请求保留后续输出空间。预算不足的快照会失败，并遵循 Flink 配置的 checkpoint 失败处理策略。

上传临时文件按作业、算子、子任务、执行尝试和 checkpoint 隔离。保留的 checkpoint 或 savepoint 引用某份清单时，须一并保留清单及其全部 KV 对象。崩溃后，可在原暂存文件系统上运行 `org.example.marine.embedded.AsyncKvCheckpointLease <本地执行尝试目录> <远端执行尝试URI> <保留清单URI列表.json>` 盘点未发布的孤立对象。末尾加 `--apply` 清理确认可回收的对象和本地暂存。列表是 JSON 字符串数组。执行尝试的锁仍被持有时工具会退出，已发布或发布状态不确定的清单及对象受到保护。实验结束后再按作业前缀核对保留引用、删除已淘汰快照，并记录剩余数量和释放空间。

要回收已发布的异步 KV，先停用可派生新恢复点的整个作业链，盘点仍保留的 checkpoint、savepoint、归档副本及恢复分支，从它们的托管状态导出所有异步清单地址。增量快照使用独立的 `async-incremental-v2` 命名空间。只要任一保留清单仍引用早期基线或增量对象，都须保留该对象，即使它属于另一个执行尝试。指定原执行尝试的本地目录、远端 URI 和完整盘点文件，追加 `--complete-inventory` 即可预览。核对 `unreferenced` 和 `protectedOrUncertain` 后追加 `--apply` 执行。没有完整盘点时沿用上述未发布对象清理方式。

完整盘点文件的格式如下。`metadataSha256` 为该恢复点 `_metadata` 文件的真实 SHA-256。工具会在取得执行尝试独占锁后重新读取各份元数据核对摘要。盘点方须涵盖外部留存的所有恢复点，并保证清理期间没有新的归档或恢复分支。已列引用、未知文件和其他执行尝试均受保护。

```json
{
  "schema": 1,
  "attemptUri": "s3://checkpoints/job/kv/async-v1/job/operator/0/attempt",
  "lineageQuiesced": true,
  "allRestorePointsIncluded": true,
  "restorePoints": [
    {
      "metadataUri": "s3://checkpoints/job/flink/chk-42/_metadata",
      "metadataSha256": "<64 位十六进制 SHA-256>",
      "manifestUris": ["s3://checkpoints/job/kv/async-v1/job/operator/0/attempt/cp-42-<UUID>/manifest.json"]
    }
  ]
}
```

## Qwen 按位置保存增量 KV

单请求文本生成可设置 `saveKv=true`、`incrementalKv=true`、`batchSlots=1`，并将 `kvSnapshotDirectory` 指向所有恢复节点都能访问的独立作业目录。默认采用原有完整快照。增量模式适用于结构化快照输入、进程内 llama-cpp-python 0.3.16 和统一 KV 缓存。

每个生成阶段的第一个 checkpoint 导出完整序列。一个 checkpoint 全局完成后，后续 checkpoint 可以复用它的清单。算子在完整解码步结束并同步设备后，使用专用临时序列导出新增位置的各层 K 和 V。Flink keyed state 保存已选 token、KV 覆盖数及有序文件清单。评估和建议各自建立基线。相同覆盖位置可直接复用清单。找不到匹配的已完成前缀时，会重新保存完整序列。

恢复时依次校验文件大小、SHA-256 和逻辑位置，先导入基线，再逐段合并增量。随后将已选但尚未写入 KV 的 token 送入引擎。增量文件缺失或损坏会导致恢复失败。旧格式完整快照仍可在启用增量时读取。

外部 KV 文件按唯一对象名持久化。保留任何 checkpoint 或 savepoint 时都要保留其清单引用的全部文件，包括早先 checkpoint 创建的基线。当前实现保留这些对象，清理前需要核对所有保留清单。
