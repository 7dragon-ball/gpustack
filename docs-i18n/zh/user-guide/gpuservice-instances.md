---
translation_status: translated
---

# GPU 服务实例 { #gpu-service-instances }

GPU 服务实例让你能在几分钟内启动可通过 SSH 访问的 GPU 实例。

它提供类似虚拟机的环境，包含单块或多块设备，可用于学习、推理、测试和微调等任务。

底层每个 GPU 服务实例都由 Kubernetes Pod 支撑，因此混合使用 GPU 实例和纯 CPU 实例，有助于提高整台机器（虚拟机或裸金属）的资源利用率。

GPUStack 可管理多个 Kubernetes 集群，并提供统一界面，在其中任意集群上启动 GPU 服务实例。

!!! note "从 GPUStack 2.2 升级？"

    GPUStack 2.3 搭载最新 GPUStack Operator，可自行完成原地升级的状态收敛：Worker Deployment 采用替换而非重叠运行的方式（`Recreate`），Worker 的启动时间预算为 900s，并会接管 v0.5.x 遗留的按应用划分的 Helm release。

    升级后的 Worker 状态正常后，请使用 Operator 的清理脚本移除孤立的 v0.5.x 调度对象：

    ```bash
    curl -fsSLO https://raw.githubusercontent.com/gpustack/gpustack-operator/main/docs/operate/migration/cleanup-v0.5-orphans.sh
    bash cleanup-v0.5-orphans.sh --dry-run   # preview, changes nothing
    bash cleanup-v0.5-orphans.sh             # delete the orphans
    ```

    如果之前的升级尝试已陷入卡死状态（Kueue CRD 一直处于 `Terminating`，Worker 始终无法变为 Ready），参见 Operator 的[迁移故障排查](https://docs.gpustack.ai/gpustack-operator/main/docs/operate/migration/troubleshooting/)。完整流程参见 Operator 的[迁移指南](https://docs.gpustack.ai/gpustack-operator/main/docs/operate/migration/from-v0.5/)。

## 前提条件 { #prerequisites }

要使用 GPU 服务实例，至少需要一个 Kubernetes 集群。

尚未添加集群时，首次打开 `GPU Service` > `GPU Instances` 页面会提示添加集群。

![截图：空的 GPU 实例页面提示添加 Kubernetes 集群](../assets/gpuservice/instances/cluster-no-item.png)

单击 `Add a Kubernetes Cluster` 进入 `Resources` > `Clusters` 页面。

![截图：创建集群表单](../assets/gpuservice/instances/cluster-add.png)

创建集群向导依次经过 `Select Provider`（选择 `Kubernetes`）→ `Configure` → `Complete`。在 `Configure` 步骤中填写集群 `Name` 和可选的 `Description`，将 `Cluster Type` 选择为 `GPU Service`，然后单击 `Save`。

!!! warning

    一个 Kubernetes 集群只能用于一种用途：`Model Service` 或 `GPU Service`。

### 高级选项 { #advanced-options }

添加用于 `GPU Service` 的集群时，展开 `Advanced` 选项可以配置更多设置。

#### 从节点派生实例类型 { #derive-instance-types-from-nodes }

默认启用。Operator 会发现各节点的设备，按产品预设的单位 CPU/RAM 自动派生匹配的实例类型：每种加速器型号一个类型，另加一个纯 CPU 类型。如果希望自行定义每个实例类型，请设置为 `Disabled`；Operator 随后会停止创建类型，已有派生类型也可以永久删除。

![截图：从节点派生实例类型的设置，默认启用](../assets/gpuservice/instances/cluster-instance-type-derived.png)

派生类型的管理方法参见 [GPU 服务实例类型](gpuservice-instance-types.md)。

#### 允许节点混用实例类型 { #allow-mixed-instance-types-on-a-node }

默认启用。它允许节点同时提供不同的实例类型，例如 GPU 节点可以同时承载 GPU 实例和纯 CPU 实例。设置为 `Disabled` 后，每个节点将专用于单一实例类型。

![截图：允许单个节点使用混合实例类型的设置，默认启用](../assets/gpuservice/instances/cluster-instance-type-mixed.png)

#### 允许访问 GPU 服务实例 { #allow-gpu-service-instances-to-be-accessed }

Kubernetes 节点通常位于 NAT 或防火墙之后，因此节点 IP 可能无法从集群外访问：

```bash
$ kubectl get nodes -o wide
NAME                                 STATUS   ROLES    AGE   VERSION   INTERNAL-IP   EXTERNAL-IP   OS-IMAGE              KERNEL-VERSION         CONTAINER-RUNTIME
computeinstance-e00agjsc8n3yhxqkh6   Ready    <none>   2h    v1.33.7   10.0.51.32    <none>        Ubuntu 24.04.4 LTS   6.11.0-1016-nvidia     containerd://1.7.34
computeinstance-e00bemd340vg9ypxrv   Ready    <none>   2h    v1.33.7   10.0.51.13    <none>        Ubuntu 24.04.4 LTS   6.11.0-1016-nvidia     containerd://1.7.34
computeinstance-e00g7g0y04ga384xj7   Ready    <none>   2h    v1.33.7   10.2.0.0      <none>        Ubuntu 24.04.4 LTS   6.11.0-1016-nvidia     containerd://1.7.34
computeinstance-e00prd70dh2mne0ajb   Ready    <none>   2h    v1.33.7   10.0.0.57     <none>        Ubuntu 24.04.4 LTS   6.11.0-1016-nvidia     containerd://1.7.34
```

此时，请在 `GPU Service Static Access Address` 中设置地址（例如 LoadBalancer VIP），使 GPU 服务实例能够被访问。

![截图：配置 GPU 服务静态访问地址](../assets/gpuservice/instances/cluster-access-address-configure.png)

#### 确保 GPUStack Worker 可达 { #ensure-the-gpustack-worker-is-reachable }

大多数情况下，GPU 服务需要（反向）访问 Kubernetes 集群，才能创建、删除和监控实例。

如果 GPUStack Server 部署在 Kubernetes 集群之外，请在 `Worker Configuration` 中设置 `proxy_mode=tunnel`，启用 GPUStack Worker 的 **Tunnel** 模式。该模式会保持从 Worker 到 GPUStack Server 的长连接，并为 GPU 服务提供访问集群的隧道。

![截图：在 Worker 配置中将 proxy_mode 设置为 tunnel](../assets/gpuservice/instances/cluster-worker-proxy-mode-configure.png)

可以在 `Resources` > `Workers` 页面查看 Worker 的 `Status` 列，验证 GPUStack Server 与 Worker 之间的连接。

![截图：检查 Worker 连接状态](../assets/gpuservice/instances/cluster-worker-connectivity-state-check.png)

## 自动发现实例类型 { #automatic-discovery-of-instance-types }

添加启用 `GPU Service` 的 Kubernetes 集群后，[GPUStack Operator](https://github.com/gpustack/gpustack-operator) 会自动发现集群中的 GPU 设备，收集其信息，并生成相应的 GPU 服务实例类型。

实例类型管理参见 [GPU 服务实例类型](gpuservice-instance-types.md)。本页其余部分介绍实例的部署和管理。

## 添加实例 { #adding-an-instance }

在 `GPU Service` > `GPU Instances` 页面，单击 `Add GPU Instance` 打开创建表单。

![截图：添加 GPU 实例表单](../assets/gpuservice/instances/add.png)

### 选择实例类型 { #instance-type-selection }

最左侧的 `Instance Types` 列显示从 Kubernetes 集群发现的所有实例类型。

每张实例类型卡片包含以下信息：

![截图：实例类型卡片](../assets/gpuservice/instances/type-item.png)

- **Name**：实例类型的产品名称，例如 `NVIDIA-H100-80GB-HBM3`。包含特殊字符的产品名称会被转换为符合 Kubernetes 命名规则的形式。
- **Manufacturer/Vendor**：右上角显示厂商标签，例如 `NVIDIA`，或纯 CPU 类型的 `GENERIC`。
- **RAM/VRAM/CPU**：该类型每单位分配的主机 RAM、设备内存容量和 CPU 核数。
- **Arch**：CPU 架构，例如 `AMD64` 或 `ARM64`，用于选择兼容镜像。
- **Max**：一次最多可选择的设备数量。**Max** 为 0 时，表示该实例类型的所有设备都已分配，释放部分设备前无法选择。
- **Sliceable**：该类型设备的拆分方式，包括逻辑切片配额（百分比），以及支持分区的设备上仍可用的硬件分区数量。

#### 实例类型的单位资源 { #unit-resources-of-an-instance-type }

单位资源指该类型每单位分配的主机 CPU 和 RAM；对于加速器类型，一单位指一块完整设备。从节点派生的类型使用 Operator 维护的各产品预设资源大小（参见[单位资源参考](https://docs.gpustack.ai/gpustack-operator/main/docs/reference/instance-type-unit-resources/)）；逻辑切片或物理分区再按其 VRAM 占比从预设中计算资源。也可以[定义自己的类型](gpuservice-instance-types.md#adding-an-instance-type)，使用自定义单位资源。

#### 选择完整设备、逻辑切片或物理分区 { #selecting-a-whole-sliced-or-partitioned-device }

对于加速器类型，`Configuration` 面板最多提供三种分配模式：

- **Full GPU**——独占使用完整设备。
- **By Ratio**——逻辑切片：选择 `VRAM Percentage` 和 `Compute Percentage`。设备保持完整，同时提供其他切片，各配额在运行时强制执行。

![截图：按 VRAM 和计算比例选择逻辑切片](../assets/gpuservice/instances/type-select-sliced.png)

- **By Profile**——从已启用 MIG 的设备中分配物理分区：选择 `Partition Profile`（例如 H100 上的 `1g.10gb`）。Operator 会为你创建 MIG 实例。仅当集群中有节点启用 MIG 时，此选项卡才会出现；启用 MIG 是管理员按节点执行的操作，参见 [GPU 服务实例类型](gpuservice-instance-types.md#physical-partitioning-mig)。

![截图：按 MIG 规格选择物理分区](../assets/gpuservice/instances/type-select-partitioned.png)

#### 纯 CPU 实例类型 { #cpu-only-instance-type }

为提高整体资源利用率，GPU 服务也支持纯 CPU 实例类型。

初始情况下，GPUStack Operator 为纯 CPU 实例类型提供固定规格：`1 CPU + 2 GB RAM`。自定义方法参见 [GPU 服务实例类型](gpuservice-instance-types.md)。

### 选择实例模板 { #instance-template-selection }

中间的 `Instance Templates` 列显示可用模板，选择不同实例类型时，列表会随之更新。

模板在 `GPU Service` > `Instance Templates` 页面管理，参见 [GPU 服务实例模板](gpuservice-instance-templates.md)。

### 实例配置 { #instance-configuration }

最右侧的 `Configuration` 表单用于设置新实例的详细信息，分为五个部分：`Basic`、`Instance Type`、`Instance Template`、`Storage` 和 `SSH Access`。

- **Basic**：实例名称和显示名称。
- **Instance Type**：实例类型和分配模式，即完整设备、逻辑切片或物理分区。
- **Instance Template**：要继承的模板（镜像、命令、环境变量等）。选择模板后仍可调整配置。
- **Storage**：选择 `Ephemeral` 存储或 [`Persistent` 存储](gpuservice-storage.md)。
- **SSH Access**：分配给实例的 [SSH 公钥](gpuservice-ssh-public-keys.md)，或禁用 SSH 访问。

填写表单后，单击 `Save` 创建实例。

## 浏览实例 { #browse-instances }

创建后会返回 `GPU Service` > `GPU Instances` 页面，列出所有实例。列包括 `Name`（如设置显示名称则显示它）、`Connect`、`Status`、`Instance Type`、`GPU`、`VRAM`、`CPU`、`RAM`、`Storage`、`Cluster`、`Creator`、`Created` 和 `Operations`。

![截图：GPU 实例列表](../assets/gpuservice/instances/list.png)

可以按显示名称或名称筛选实例，即 `Name` 列可能显示的任意一个值。对 `Name` 列排序时，按实际显示的标签排序。

### 访问实例 { #accessing-an-instance }

`Connect` 列根据实例的端口配置显示访问地址，可以是可复制粘贴的 SSH 命令，和/或可单击访问 Web 页面的链接。

例如，将 SSH 命令粘贴到终端，即可直接连接实例。

![截图：从连接列复制 SSH 命令](../assets/gpuservice/instances/list-item-ssh-access.png)

### 指标 { #metrics }

`GPU`、`VRAM`、`CPU`、`RAM` 和 `Storage` 列显示每个运行中实例的实时利用率仪表，页面可见时每隔几秒刷新一次。无论采用哪种分配模式，仪表显示的都是实例**自身**用量相对于**自身**配额的比例：独占实例读取完整设备，切片读取分配给它的份额，物理分区读取该分区自身的容量。

无法测量的指标显示为空，而不是零。例如，MIG 分区不报告 GPU 核心利用率（驱动无法测量），因此其 `GPU` 仪表显示 `--`，而 `VRAM` 仪表仍正常工作。

这些数值来自 Operator 的实例指标子资源和 node exporter；各字段、来源及限制参见[实例指标参考](https://docs.gpustack.ai/gpustack-operator/main/docs/reference/instance-metrics/)。

!!! note "关于上方的仪表"

    列表截图中的三个演示实例处于人工负载之下：每个实例都运行 Python/PyTorch 循环，分配主机 RAM，并在设备上重复执行 8192×8192 矩阵乘法（循环执行 `a = a @ a`）。因此，独占 L40S 和 50% 切片 H100 的 `GPU` 仪表都显示 100%（切片用满自身计算配额时显示 100%），而 MIG 实例的 `GPU` 仪表显示 `--`，`CPU` 显示 100%。

## 编辑实例 { #editing-an-instance }

单击实例上的 `Edit` 打开配置。

![截图：编辑实例表单](../assets/gpuservice/instances/edit.png)

目前大部分字段不可编辑，只能修改显示名称和 SSH 访问配置。你可以添加或移除 SSH 公钥，也可以禁用 SSH 访问。

!!! note

    后续版本计划支持编辑更多实例配置。

## 实例操作 { #operating-an-instance }

GPU 服务提供查看日志、查看事件、停止/启动和删除等实例操作。

### 查看日志 { #view-logs }

单击 `View Logs` 查看实例日志，便于观察 Jupyter Notebook 或 TensorBoard 等应用的输出。

![截图：查看实例日志](../assets/gpuservice/instances/view-logs.png)

### 查看事件 { #view-events }

单击 `View Events` 查看实例事件，帮助追踪状态变化，例如实例停留在 `Pending`、`Running` 或 `Failed` 状态。

![截图：查看实例事件](../assets/gpuservice/instances/view-events.png)

### 停止/启动/删除 { #stopstartdelete }

单击 `Stop` 停止实例，单击 `Start` 重新启动，可用于临时释放资源并在稍后继续工作。

!!! warning

    停止实例会释放其计算资源，重新启动时会重新创建实例。实例将分配到新的 IP 地址，临时存储中的所有数据都会丢失。

单击 `Delete` 删除实例并释放其全部资源。

## ComputeMaster Worker 隧道 { #computemaster-worker-tunnel }

本仓库为 Kubernetes GPU Service Linux 实例提供可选的 SSH 通道，默认关闭。支持从源码构建，也支持为 GPUStack v2.3.1 镜像安装离线扩展。ComputeMaster 负责用户认证、密码重置、租期、WebShell 和审计。网关连接 GPUStack 的私有 WebSocket，Worker 复用已有的 `/connect` 回连，访问指定 Pod 的 22 端口。无需宿主机 SSH 账号、Pod 公网端口或每台节点单独部署 Relay。

### 维护 fork { #maintaining-the-fork }

新增功能放在独立文件中。ComputeMaster 需要改变上游方法的行为时，只把需要定制的方法复制到 `gpustack/fork/` 的子类中修改，普通请求继续调用上游实现。在接入点保留注释掉的原导入，并说明切换原因。上游自身的小缺陷可在原处做最小修改，用注释说明需要保证的行为。问题单和 PR 链接统一放在合并请求说明中。

源码版在 `websocket_proxy/message_client.py` 和 `websocket_proxy/message_server.py` 引用 `gpustack/fork/connection_manager.py` 中的连接管理器，保留原生心跳、注册校验和 Worker 删除流程。替换或释放连接时，在核对连接归属后立即撤销对应的 SSH 会话。普通会话沿用原有分发和清理逻辑。私有路由在 `routes/routes.py` 注册。

仅 v2.3.1 镜像的离线扩展使用 `fork/message_client.py` 和 `fork/message_server.py`。安装脚本在 `server/app.py`、`worker/worker.py` 切换导入，在 `routes/workers.py` 增加删除成功后的释放回调，保留原版传输模块。导入或回调位置缺失、重复时，构建会在写入文件前停止。请勿在源码版上叠加此扩展。

升级时检查两处连接管理器导入、重连替换、强制释放、正常断开时的路由归属，以及 Worker 的 `close_all` 清理逻辑。重新运行隧道和离线安装测试。

### 构建和部署方式 { #build-and-choose-a-deployment }

在本仓库根目录为各目标架构分别构建镜像。使用未安装此扩展的 GPUStack v2.3.1 基础镜像。构建时保留原启动入口与 API 路由，安装隧道模块并追加两条私有 WebSocket 路由。离线构建时提前准备对应架构的基础镜像和 Dockerfile 前端，通过 `--build-arg GPUSTACK_IMAGE=...` 指定本地基础镜像。

```sh
docker build -f pack/Dockerfile.instance-ssh -t gpustack-instance-ssh:v2.3.1 .
```

实例池的 Worker 使用这个镜像。服务端选择以下一种方式。

- **独立入口**保留原有 GPUStack Server。在同一台主机运行单进程入口，经 `127.0.0.1:80` 访问原服务。只将实例池 Worker 的 Server 地址切到独立入口。入口按白名单转发 Worker 请求和原有协议。ComputeMaster 的管理 API 地址继续指向原 Server。
- **内嵌方式**需要 Server 也使用该镜像。在 Server 挂载策略文件，设置 `GPUSTACK_INSTANCE_SSH_POLICY_FILE`，限制下文两条 WebSocket 路径只允许网关访问。目标 Worker 和网关连接必须落在同一个进程，当前不支持跨 Server 转发。

入口和上游 Server 应使用相同的 GPUStack 版本。独立入口和多集群共享入口都按当前版本的 Worker 接口清单（`SYSTEM_ROUTES`）核对 HTTP 方法和目标接口，使用 Worker 自身凭据转发，由 Server 校验资源权限。注册时校验注册令牌，后续请求校验 Worker 所属实例池。允许的 Worker 来源只有访问 `GET /version` 时可以免凭据。管理接口和集群专用接口仍由原 Server 提供。

入口仅在对应接口保留端口预留令牌、模型更新前置条件和 OTLP 载荷请求头。PD/Motor 配置读取和 OTLP 链路上报需要底座版本提供对应接口。在 v2.3.1 上安装 SSH 扩展不会新增这三个接口。

### 策略和 Worker 配置 { #policy-and-worker-setup }

单独生成 32 字节随机数，转成 64 位小写十六进制字符串，原文仅存放在网关的 `keys/instance-tunnel` 中，权限为 `0600`。对该字符串计算 SHA-256，不计换行。将下面模板中的占位符替换为小写十六进制摘要，填写实际集群 ID 和归属主体 ID，文件只读挂载到 `/keys/policy.json`。

```json
{
  "token_sha256": "<sha256-of-tunnel-credential>",
  "cluster_id": 1,
  "owner_principal_id": 1,
  "namespace": "gpustack-default",
  "prefix": "cm-test-"
}
```

在各 Worker 配置 `GPUSTACK_PROXY_MODE=tunnel`、`GPUSTACK_INSTANCE_SSH_NAMESPACE=gpustack-default` 和 `GPUSTACK_INSTANCE_SSH_PREFIX=cm-test-`。通过 Downward API 将 `spec.nodeName` 注入 `GPUSTACK_RUNTIME_KUBERNETES_NODE_NAME`。策略、准入规则和 ComputeMaster 交付配置的命名空间与前缀必须一致。

Worker 需要 Kubernetes ServiceAccount 令牌、集群 CA 和该命名空间内 Pod 的 `get` 权限。这项权限能按名称读取命名空间内任意 Pod，名称前缀由应用校验。应用前请核对 ComputeMaster 的 `deploy/cluster-k3s/computemaster-ssh-identity/` 清单。新 Pod 需要 Pod 级 CPU 和内存限制、名称为 `sshd` 的 `quay.io/gpustack/ssh-server:v1.4.0` 辅助容器，以及通过终止消息上报 Ed25519 主机公钥的 `cm-ssh-identity` 初始化容器。实例必须只引用一把托管公钥，名称为 `cm-` 后接 32 位小写十六进制字符。

内嵌方式下，ComputeMaster 保留主集群策略 `/run/cm-policy/ssh.json`。接入第二个独立 K3s 集群后，交付服务在同一卷中自动生成 `ssh-pools.json`。第一项须与主集群策略一致，集群 ID、令牌摘要不能重复，实例名前缀不能重叠。附加策略无效时，主集群仍可独立核验。各凭据只对应一个集群，内嵌就绪响应返回对应的 `clusterId`。接入第二个集群前请先升级 Server。独立 Worker 入口和自定义策略路径继续使用原单策略。

### 独立入口示例 { #separate-ingress-example }

准备独立的受限目录，只放 `policy.json`、`management`（GPUStack 专用管理密钥）和 `registration.sha256`（集群注册令牌去掉换行后的 SHA-256 十六进制摘要）。管理密钥不得下发到 Worker。将 `edge.env` 中的示例地址替换为**入口实际看到的来源 IP**。网关来源与 Worker 来源不能重叠。节点表填写 Worker 名称和注册的 IPv4 地址。

```text
GPUSTACK_INSTANCE_SSH_POLICY_FILE=/keys/policy.json
INSTANCE_GATEWAY_SOURCE=10.70.0.10
WORKER_SOURCES=10.70.0.21,10.70.0.22
INSTANCE_NODES={"worker-a":"10.70.0.21","worker-b":"10.70.0.22"}
```

Linux 上选择网关和 Worker 均能访问的受保护网卡，将其 IP 赋给 `EDGE_BIND_IP`，将密钥目录绝对路径赋给 `EDGE_KEYS`。示例在受保护网络内使用 HTTP/WS，8443 端口本身不提供加密。经过不可信网络时使用加密专网或校验对端身份的 TLS。请勿依靠转发头或共享 NAT 地址辨别客户端身份。

```sh
docker run --network host --env-file edge.env \
  --mount "type=bind,src=${EDGE_KEYS:?},dst=/keys,readonly" \
  --entrypoint python3 gpustack-instance-ssh:v2.3.1 \
  -m uvicorn gpustack.websocket_proxy.instance_edge:app \
  --host "${EDGE_BIND_IP:?}" --port 8443 --workers 1 --no-proxy-headers --no-access-log
```

### 多集群共用入口 { #shared-ingress-for-multiple-clusters }

同一 GPUStack Server 下的多个独立 Kubernetes 集群可以共用一个端口。沿用上面的独立入口命令，将应用换成 `gpustack.websocket_proxy.instance_pools:app`。保留 `--workers 1 --no-proxy-headers`，确保同一进程维护所有连接，并使用实际 TCP 来源做校验。将环境文件中的单池配置替换为 `GPUSTACK_INSTANCE_POOLS_FILE=/keys/pools.json`，按实际环境修改下例后只读挂载到 `/keys/pools.json`。

```json
{"gateway":"192.168.1.3","pools":[
  {"cluster":4,"nodes":{"worker-a":"10.0.0.4"},"sources":["10.0.0.4"]},
  {"cluster":5,"nodes":{"worker-b":"10.0.0.5"},"sources":["10.0.0.5"]}
]}
```

* `nodes` 将 Worker 名称映射到注册的 IPv4 地址，`sources` 填入口在 NAT 后看到的来源地址。一个来源只能属于一个集群，网关需要独立来源。若多个集群共用一个出口地址，应分开监听。
* 管理密钥仍放在 `/keys/management`。每个 `/keys/<集群 ID>/` 目录只读挂载匹配的 `policy.json` 和 `registration.sha256`。同一 Server 下各池的 Worker 名称和注册 IPv4 地址都必须唯一，实例名前缀不得重叠。各池的注册令牌和网关凭据均须独立，网关按目标集群使用对应凭据。
* 按上文保护 HTTP/WS 传输。修改策略或轮换凭据前先等会话结束，重启入口后逐池探测 `/v2/gpu-instances/ssh-ready`。确认原有实例可用后再开放新交付。

### 重连和超时 { #reconnection-and-timeouts }

每个 Worker 池只使用一个入口进程。入口先核对凭据所属 Worker 的 UUID，再关闭旧连接。同一 UUID 重连时，入口等 Server 清空旧的 `proxy_address` 后才建立新的上游连接。Server 登记新地址后，入口才接受 Worker 连接。每次等待路由确认最多 4 秒，未确认时由 Worker 退避重试。若持续重试，请检查 Server 的连接回调和 Worker 查询接口。

内嵌 Server 删除 Worker 成功后立即撤销本进程的隧道。独立入口和共享入口每 8 秒核对一次现有连接，包括没有 SSH 会话的空闲连接。Worker 被删除或身份核对失败时，入口关闭对应的上游连接，让原版 Server 释放该地址。更换连接后，请重新打开 SSH 或 WebShell。

两个私有 WebSocket 入口的首次查询限时 5 秒，超时会在升级为 WebSocket 前拒绝连接。SSH 或 WebShell 会话建立后，Server 每次间隔 8 秒发起身份复核，每轮限时 11 秒。复核超时只关闭对应会话，同一条 Worker 连接上的其他会话仍可使用。

网关有 6 秒确认 Pod 身份，随后 Server 有 11 秒复查实例和 Worker 并转发 `start`。Worker 为这两个步骤合计预留 18 秒，在连接 SSH 前再次核对 Pod。握手后，终端空闲或单向传输不会触发隧道读超时，身份复核和网关租期限制仍然生效。正常结束时最多保留 5 秒发送剩余输出。断开通知的发送和等待确认各限 0.5 秒，单个会话阻塞时保留共享的 Worker 连接。

### 验证和回退 { #verify-and-roll-back }

1. 执行 `uv run pytest -q tests/websocket_proxy/test_instance_*.py tests/pack/test_instance_ssh_overlay.py tests/routers/test_workers.py` 进行内存协议测试。
2. 从原管理 API 核对目标 Worker 为 Ready 且代理模式为 tunnel。网关用独立 Bearer 凭据访问 `/v2/gpu-instances/ssh-ready`。探测通过仅代表有一条 Worker 通道可用。
3. 网关访问测试实例的 `/v2/gpu-instances/{id}/ssh-tunnel`，核对 Pod UID、地址、镜像、资源限制和 SSH 主机公钥，再发送二进制 `start`。GPUStack 复核目标，Worker 再查 Pod 后才连接。双方每 8 秒重新校验。分别验证 CPU 和整卡实例的 SSH 密码登录、WebShell、身份变更后拒绝连接、到期断连和回收。
4. 回退时先暂停新交付，撤销授权并等待会话退出。恢复 Worker 原镜像和 Server 地址，再停独立入口，或恢复内嵌 Server 原镜像并撤下策略变量。确认没有依赖实例后，再移除专用凭据与准入规则。
