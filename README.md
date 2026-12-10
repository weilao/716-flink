# 716-flink · v1.0

基于 Apache Flink、Kafka 和 Flink Agents 的无人艇相机与毫米波雷达融合应用。在线回放使用 YOLO11n 检测船只，Qwen2.5-VL 参与慢道视觉复核，控制台展示轨迹、修订结果和节点接管情况。

## v1.0 内容

- 06、08 航段均支持单次回放，到末帧后自动卸载 Flink 作业。
- 控制台支持实验室局域网免登录访问和作业控制。部署时应将控制入口限定在有权操作的实验网段。
- 检测与 Qwen TaskManager 可预载模型。Qwen 热备接管时再取得 M8 独立进度写入租约。
- M8 支持已确认 token 重放、完整 KV 导入、前缀重算与 KV 后缀加载。直播版本按存储写入状态和视觉输入边界估算重算区间。

## 源码布局

| 目录 | 内容 |
| --- | --- |
| `desktop/` | 应用 Maven 工程，包括回放、检测服务、融合跟踪、复核和 Kafka 集群入口 |
| `embedded-inference/` | Flink 内嵌推理、桌面复核适配和构建脚本 |
| `fa-job/` | 供内嵌构建使用的融合与报告契约源码 |
| `live/` | 当前上线的 Session 控制服务、网页、局域网入口、回放和热备覆盖层 |

## 构建与部署

使用 JDK 17、Maven、Python 3.12、Flink 2.3.0、Flink Agents 0.4.0 和 PemJa 0.5.7。GPU 路径使用项目锁定的 vLLM 0.18.0。

```sh
mvn -f desktop/pom.xml -DskipTests package
mvn -f embedded-inference/pom.xml -DskipTests package
python embedded-inference/k8s/build_job.py "$HOME/.m2/repository"
python embedded-inference/k8s/build_fast_slow.py desktop "$HOME/.m2/repository"
```

上面的构建生成基础作业。现网启动顺序和覆盖关系见 [直播部署说明](live/README.md)。另行准备录像、YOLO/Qwen 模型、Kafka 与对象存储配置、设备和节点清单及部署凭据。仓库提供源码，部署环境和数据由现场维护。
