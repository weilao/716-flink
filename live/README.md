# 直播部署说明

`job/` 保存线上使用的 Python 模块。`local-classpath/src/` 是相对于基础作业的 JVM 和检测模块覆盖层。`warm-standby/` 和 `qwen-warm/` 分别包含检测及 Qwen 的 Java agent 和预载逻辑。生成后的 `live.html` 可直接由会话服务读取。

1. 在 Linux 实验节点准备独立的运行目录，按 `arm.py`、`pool_services.py` 和 `lifecycle.py` 中的部署路径设置 Flink、Kafka、Java/Python 环境、节点清单、模型和媒体路径。生成该环境专用的 TLS、节点控制和对象存储凭据。
2. 将应用 JAR 作为运行目录的 `coordinator-live/base.jar`，以 `local-classpath/build.py` 构建在线覆盖 JAR。各 TaskManager 使用同一份 JAR，`local-classpath/release.json` 中的 `file` 指向该 JAR 文件名。
3. 将 `warm-standby/FastSlowInputs.java` 编译到启动覆盖 JAR，编译 `DetectorPool.java` 并为检测 agent 声明 `Premain-Class: lab716.warm.DetectorPool`。将 `local-classpath/src/fastslow_camera.py` 同步到检测预载目录。运行 `qwen-warm/build.py` 编译 Qwen agent 和启动覆盖 JAR，并为获分配的备卡填写 `qwen-warm/enabled.json`。
4. 将 `LiveBus.java`、`FeedContinuation.java`、`LiveFrameWindow.java` 编译到运行目录的 `live-classes/`。在准备好的 Flink Session 资源池上启动 `session_server.py`。原控制服务监听回环端口 42634。需要局域网入口时，从同一主机启动 `share_console.py --bind <实验网IPv4地址> --port 18751`，共享端口允许实验网用户控制作业。

启动脚本包含实验节点目录和网络布局示例。替换这些值后，再用本地模型与录像验证部署。v1.0 的 `live.html` 已包含航段选择、单次回放和热备状态修正。
