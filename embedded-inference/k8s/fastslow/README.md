# 第 06 航段相机与雷达复核作业

`FastSlowEmbeddedJob` 逐帧运行 YOLO 和桌面融合器。快道发布轨迹和碰撞预警。慢道使用桌面发行版的 `Phase2AsyncReviewFunction`、`NavigationReviewAgent`、修订通道和回执。几何证据、本地视觉特征和质量门控沿用桌面代码。只有进入原视觉模型调用点才向 Qwen 投递工作。有界回放在桌面序列结束、复核及必要回执处理完毕、已提交的视觉工作收到终态回复后结束。

## 构建

使用 JDK 17、Flink 2.3.0、Flink Agents 0.4.0、PemJa 0.5.7 和 vLLM 0.18.0。从 embedded-inference 目录运行以下命令。第一个参数指向桌面项目的 `03_功能代码`。

```sh
python k8s/build_fast_slow.py "$DESKTOP_SOURCE" "$MAVEN_REPOSITORY"
```

## 部署

使用 `inputProfile=camera_radar`、`inferenceBackend=vllm`、`modelRoute=embedded`。作业配置指定 `desktopVisualUrl`，指向桌面证据服务。证据服务和作业使用同一份 job.json。证据服务将首次模型回复保存在 job.json 同目录的 SQLite 索引中，可用 `desktopVisualReplyDb` 指定位置。服务重启时也会重读工作主题。每轮新作业使用独立的单分区 `workTopic`。所有恢复尝试沿用原主题和回放身份。相机清单登记 `frames` 和 `frameManifest`，以及检测器权重路径和摘要。

将构建产物中的 python 目录和 JAR 放在证据节点。设置 `VISUAL_BACKEND=vlm_hybrid`、`VISUAL_VLM_MODEL=qwen2.5vl:7b`、`VISUAL_PORT`、`VISUAL_HOST` 和帧根目录或允许读取的 `VISUAL_HTTP_PREFIX`。启动服务。Java classpath 包含作业 JAR 和 Flink lib。

```sh
python desktop_visual_service.py "$RUN/job.json" --java "$JAVA_HOME/bin/java" --classpath "$JOB_JAR:$FLINK_HOME/lib/*"
```

提交 `org.example.marine.embedded.FastSlowEmbeddedJob job.json fusion.json`。每个 decoder TM 注册一份 decoder 资源，设置 `FLINK_DECODER_GPU_UUID` 并仅暴露已分配的卡。`qwenParallelism=3` 时，三个子任务按视觉请求 ID 分发。本轮帧、融合与历史轨迹仍按桌面业务键关联。等 decoder 完成模型加载后开始输入可避免首批请求耗尽桌面复核时限。

桌面视觉复核用作业 JSON 的 `batchSlots` 配置每个模型实例最多同时处理几条请求。填正整数，`1` 时逐条执行，`2` 及以上使用连续批处理，桌面 vLLM 入口省略此项时取 `1`。例如 `batchSlots=11` 允许同一推理线程在预算充足时把最多 11 条独立请求提交给 vLLM。一条请求内部的拼版图或有序候选图集合始终占用一个请求槽。GPU 块预算和 vLLM 每次可调度的 token 数决定每个调度步的实际宽度。槽满后算子产生背压；已有请求结束时可接纳下一条。桌面复核仍由业务事件触发，`fusion.slowConcurrency` 限制上游可同时执行的复核数。

同一批次中，每条请求以自己的 `requestId` 接收输出和记录状态。`request` 恢复使用该请求的原始提示词和 JPEG 重新执行；`token_kv` 恢复使用该请求的已保存前缀和 KV。尚在等待空间的请求同样保留输入，恢复时按可用槽位重新准入。

结构化比较使用桌面的 JPEG 拼版和五字段模式。评分按查询图、候选图原顺序处理 1 至 32 个候选。Kafka 请求携带稳定 ID、触发证据、原提示词和 JPEG。vLLM 只接受原消息的文本和图像，结果经 Java 校验后返回发起调用的桌面证据函数。桌面代码执行低置信、超时、本地评分融合及修订处理。应把 `desktopVisualUrl` 绑定到本次构建的证据服务；原桌面 HTTP 大模型服务另有自己的调用路径。

`visualRecoveryMode` 优先，未提供时采用 `recoveryMode`。支持 `request` 和 `token_kv`。按 token 续算并保存视觉 KV 时配置 `saveKv=true` 和可恢复的 KV 目录。已提交的 JPEG 字节随请求保存。工作主题的保留期须覆盖保留的 checkpoint。新作业使用独立状态目录和新算子 UID。

视觉复核使用异步增量 KV 时，将 `visualRecoveryMode` 设为 `token_kv`，并设置 `saveKv=true`、`asyncKvSnapshot=true`、`incrementalKv=true` 和 `kvSnapshotDirectory`。首次取点写完整基线。后续取点校验同一请求和阶段的提示词、有序图像、处理器、模型、token 前缀及 KV 位置，只复制新增范围。

当两个 checkpoint 重叠时，后一个可以引用前一个已冻结的独立完整基线。算子在各自的推理步边界取点，后台可先上传增量。收到其实际依赖的每个父 checkpoint 的全局成功通知，并校验本次全部分片后，算子才发布本次清单、完成异步快照。任一所依赖的父 checkpoint 中止会使整个子 checkpoint 失败。恢复所用清单直接列全基线和增量；清理旧 checkpoint 时，只要保留的恢复点还引用基线，该基线就继续保留。生成阶段恢复后，算子将已选出且尚未进入 KV 的 token 送回模型，继续生成。

预填充分块也可作为恢复点。使用 `token_kv`、`saveKv=true` 和 `asyncKvSnapshot=true`，通过 `incrementalKv=false` 选择每次写完整前缀。屏障到达时，算子保存已完成的解码器 KV 及其绝对结束位置 `kvEnd`。此时清单记为 `phase=prefill`，回答 token 列表为空。故障恢复后，算子用原始请求和 JPEG 重建相同的位置序列，vLLM 加载已存 KV，从 `kvEnd` 开始处理余下输入。如果这个位置在图像内部，视觉编码器可以重新计算特征。对恰好完成提示词但尚未选出首个回答 token 的边界，算子保留最后一个输入位置供恢复时重算 logits。

# Qwen 请求独立进度恢复

在完整快慢道作业的 JSON 中设置 `visualRecoveryMode=independent_kv`，并为 `qwenProgressDirectory` 指定本次作业专用、已创建的 POSIX 持久化目录。原 GPU TaskManager 和替换进程须访问同一目录。当前入口支持单个内嵌 vLLM 子任务，可同时使用 `qwenParallelism=1` 和 `batchSlots=11`。作业使用 `jobmanager.execution.failover-strategy=region` 时，视觉区域可以独立恢复。

Flink checkpoint 保存未完成的请求。vLLM 在实际预填充分块完成和解码每新增四个 KV 位置时异步冻结新增区间。首次保存建立基线，随后各分片按逻辑位置追加。分片落盘后才原子发布该请求的 `latest.json`。恢复优先读取该记录，并校验输入、模型、生成配置、图像位置和已选 token。若 KV 内容不可用，沿用已验证 token 前缀进行重算。新进程接管后，旧进程的发布会被拒绝。

`request` 与 `token_kv` 仍可通过 `visualRecoveryMode` 选择。独立模式的视觉终态由 Kafka 事务按原请求 ID 提交。进度目录与本次作业的 checkpoint、Kafka 复核记录应覆盖同一段恢复窗口。需要保留恢复点时，保留其可能恢复的请求进度及已提交终态。结束实验并完成核验后，可以清理该作业的进度目录和检查点。
