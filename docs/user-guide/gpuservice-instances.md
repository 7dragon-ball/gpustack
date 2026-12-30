# GPU Service Instances

GPU Service Instances let you launch an SSH-accessible GPU instance within minutes.

This gives you a virtual-machine-like environment — containing a single device or multiple devices — for tasks such as learning, inference, testing, and fine-tuning.

Under the hood, each GPU Service Instance is backed by a Kubernetes Pod, so mixing GPU instances and CPU-only instances improves the resource utilization of the whole machine (VM or bare metal).

GPUStack manages multiple Kubernetes clusters and provides a unified interface for launching GPU Service Instances on any of them.

!!! note "Upgrading from GPUStack 2.2?"

    GPUStack 2.3 ships the latest GPUStack Operator, which converges the in-place upgrade itself: the worker Deployment is replaced rather than overlapped (`Recreate`), the worker gets a 900s startup budget, and the worker adopts the legacy per-application Helm releases left behind by v0.5.x.

    After the upgraded worker is healthy, remove the orphaned v0.5.x scheduling objects with the operator's cleanup script:

    ```bash
    curl -fsSLO https://raw.githubusercontent.com/gpustack/gpustack-operator/main/docs/operate/migration/cleanup-v0.5-orphans.sh
    bash cleanup-v0.5-orphans.sh --dry-run   # preview, changes nothing
    bash cleanup-v0.5-orphans.sh             # delete the orphans
    ```

    If an earlier upgrade attempt already wedged (Kueue CRDs stuck `Terminating`, the worker never becoming Ready), see the operator's [migration troubleshooting](https://docs.gpustack.ai/gpustack-operator/main/docs/operate/migration/troubleshooting/). For the full procedure, follow the operator's [migration guide](https://docs.gpustack.ai/gpustack-operator/main/docs/operate/migration/from-v0.5/).

## Prerequisites

To use GPU Service Instances, you need at least one Kubernetes cluster.

The first time you open the `GPU Service` > `GPU Instances` page without any cluster added, you are prompted to add one.

![Screenshot: Empty GPU Instances page prompting to add a Kubernetes cluster](../assets/gpuservice/instances/cluster-no-item.png)

Click `Add a Kubernetes Cluster` to go to the `Resources` > `Clusters` page.

![Screenshot: Create Cluster form](../assets/gpuservice/instances/cluster-add.png)

The Create Cluster wizard walks through `Select Provider` (choose `Kubernetes`) → `Configure` → `Complete`. On the `Configure` step, fill in the cluster `Name` and optional `Description`, select the `GPU Service` `Cluster Type`, then click `Save`.

!!! warning

    A Kubernetes cluster can serve a single purpose only — either `Model Service` or `GPU Service`.

### Advanced Options

When adding a cluster for `GPU Service`, expand the `Advanced` options to configure more settings.

#### Derive Instance Types from Nodes

Enabled by default. The operator discovers every node's devices and derives the matching instance types automatically — one per accelerator model, plus a CPU-only type — with per-product unit CPU/RAM presets. Set it to `Disabled` if you prefer to author every instance type yourself; the operator then stops creating types, and the derived ones can be deleted permanently.

![Screenshot: Derive Instance Types from Nodes setting, default Enabled](../assets/gpuservice/instances/cluster-instance-type-derived.png)

See [GPU Service Instance Types](gpuservice-instance-types.md) for managing the derived types.

#### Allow Mixed Instance Types on a Node

Enabled by default. It lets a node serve different instance types at the same time — for example, a GPU node can host both GPU instances and CPU-only instances. Set it to `Disabled` to dedicate each node to a single instance type.

![Screenshot: Allow Mixed Instance Types on a Node setting, default Enabled](../assets/gpuservice/instances/cluster-instance-type-mixed.png)

#### Allow GPU Service Instances to Be Accessed

Usually all Kubernetes nodes sit behind a NAT or firewall, so the node IPs may not be reachable from outside the cluster:

```bash
$ kubectl get nodes -o wide
NAME                                 STATUS   ROLES    AGE   VERSION   INTERNAL-IP   EXTERNAL-IP   OS-IMAGE              KERNEL-VERSION         CONTAINER-RUNTIME
computeinstance-e00agjsc8n3yhxqkh6   Ready    <none>   2h    v1.33.7   10.0.51.32    <none>        Ubuntu 24.04.4 LTS   6.11.0-1016-nvidia     containerd://1.7.34
computeinstance-e00bemd340vg9ypxrv   Ready    <none>   2h    v1.33.7   10.0.51.13    <none>        Ubuntu 24.04.4 LTS   6.11.0-1016-nvidia     containerd://1.7.34
computeinstance-e00g7g0y04ga384xj7   Ready    <none>   2h    v1.33.7   10.2.0.0      <none>        Ubuntu 24.04.4 LTS   6.11.0-1016-nvidia     containerd://1.7.34
computeinstance-e00prd70dh2mne0ajb   Ready    <none>   2h    v1.33.7   10.0.0.57     <none>        Ubuntu 24.04.4 LTS   6.11.0-1016-nvidia     containerd://1.7.34
```

In this case, set an address in `GPU Service Static Access Address` (for example, a LoadBalancer VIP) so the GPU Service Instances can be reached.

![Screenshot: Configuring the GPU Service static access address](../assets/gpuservice/instances/cluster-access-address-configure.png)

#### Ensure the GPUStack Worker Is Reachable

Most of the time, GPU Service needs to (reverse-)reach the Kubernetes cluster to manage instances — creating, deleting, and monitoring them.

If the GPUStack server is deployed outside the Kubernetes cluster, set `proxy_mode=tunnel` in the `Worker Configuration` to enable the GPUStack Worker **Tunnel** mode. This keeps a long-lived connection from the worker to the GPUStack server and provides a tunnel for GPU Service to reach the cluster.

![Screenshot: Setting proxy_mode to tunnel in the Worker Configuration](../assets/gpuservice/instances/cluster-worker-proxy-mode-configure.png)

You can verify connectivity between the GPUStack server and worker on the `Resources` > `Workers` page by checking the worker's `Status` column.

![Screenshot: Checking worker connectivity status](../assets/gpuservice/instances/cluster-worker-connectivity-state-check.png)

## Automatic Discovery of Instance Types

After you add a `GPU Service`-enabled Kubernetes cluster, the [GPUStack Operator](https://github.com/gpustack/gpustack-operator) automatically discovers the GPU devices in the cluster, gathers their information, and generates the corresponding instance types for GPU Service.

To manage instance types, see [GPU Service Instance Types](gpuservice-instance-types.md). The rest of this page covers deploying and managing instances.

## Adding an Instance

On the `GPU Service` > `GPU Instances` page, click `Add GPU Instance` to open the creation form.

![Screenshot: Add GPU Instance form](../assets/gpuservice/instances/add.png)

### Instance Type Selection

The leftmost `Instance Types` column lists all instance types discovered from the Kubernetes clusters.

Each instance type card shows the following information:

![Screenshot: An instance type card](../assets/gpuservice/instances/type-item.png)

- **Name**: The product name of the instance type, such as `NVIDIA-H100-80GB-HBM3`. Products that contain special characters are sanitized to be Kubernetes-safe.
- **Manufacturer/Vendor**: A top-right label showing the manufacturer or vendor (for example, `NVIDIA`, or `GENERIC` for CPU-only).
- **RAM/VRAM/CPU**: The host RAM, device memory capacity, and CPU cores granted per unit of this type.
- **Arch**: The CPU architecture, such as `AMD64` or `ARM64` — useful when choosing a compatible image.
- **Max**: The maximum number of devices you can select at once. When **Max** is 0, all devices of that instance type are allocated, and you cannot select it until some are released.
- **Sliceable**: How the devices of this type can be split — the logical-slice budget (as a percentage) and, on partition-capable devices, the number of hardware partitions still available.

#### Unit Resources of an Instance Type

The unit resources are the host CPU and RAM granted per unit of a type — for an accelerator type, per whole device. Types derived from nodes are sized from per-product presets maintained by the operator (see the [unit resources reference](https://docs.gpustack.ai/gpustack-operator/main/docs/reference/instance-type-unit-resources/)); a logical slice or physical partition is then sized from the preset by its VRAM share. You can also [author your own types](gpuservice-instance-types.md#adding-an-instance-type) with custom unit resources.

#### Selecting a Whole, Sliced, or Partitioned Device

For an accelerator type, the `Configuration` panel offers up to three allocation modes:

- **Full GPU** — exclusive use of the whole device.
- **By Ratio** — a logical slice: pick a `VRAM Percentage` and a `Compute Percentage`. The device stays whole and serves other slices at the same time, each budget enforced at runtime.

![Screenshot: selecting a logical slice by VRAM and compute ratio](../assets/gpuservice/instances/type-select-sliced.png)

- **By Profile** — a physical partition of a MIG-enabled device: pick a `Partition Profile` (for example `1g.10gb` on an H100). The operator materializes the MIG instance for you. This tab appears only when a node in the cluster has MIG enabled; enabling MIG is a per-node administrator operation, see [GPU Service Instance Types](gpuservice-instance-types.md#physical-partitioning-mig).

![Screenshot: selecting a physical partition by MIG profile](../assets/gpuservice/instances/type-select-partitioned.png)

#### CPU-Only Instance Type

To improve overall resource utilization, GPU Service also supports CPU-only instance types.

Initially, the GPUStack Operator provides a fixed profile for the CPU-only instance type: `1 CPU + 2 GB RAM`. To customize it, see [GPU Service Instance Types](gpuservice-instance-types.md).

### Instance Template Selection

The middle `Instance Templates` column lists the available templates, and the list updates as you select different instance types.

Templates are managed on the `GPU Service` > `Instance Templates` page; see [GPU Service Instance Templates](gpuservice-instance-templates.md).

### Instance Configuration

The rightmost `Configuration` form lets you set the details of the new instance. It is divided into five sections: `Basic`, `Instance Type`, `Instance Template`, `Storage`, and `SSH Access`.

- **Basic**: The instance name and display name.
- **Instance Type**: The instance type and the allocation mode — whole device, logical slice, or physical partition.
- **Instance Template**: The template to inherit from (image, command, environment variables, and so on). You can still adjust the configuration after selecting a template.
- **Storage**: Either `Ephemeral` storage or [`Persistent` storage](gpuservice-storage.md).
- **SSH Access**: The [SSH public keys](gpuservice-ssh-public-keys.md) to assign to the instance, or the option to disable SSH access.

After completing the form, click `Save` to create the instance.

## Browse Instances

After creation, you return to the `GPU Service` > `GPU Instances` page, where all instances are listed with columns such as `Name` (display name if set), `Connect`, `Status`, `Instance Type`, `GPU`, `VRAM`, `CPU`, `RAM`, `Storage`, `Cluster`, `Creator`, `Created`, and `Operations`.

![Screenshot: GPU Instances list](../assets/gpuservice/instances/list.png)

You can filter instances by display name or name — either value the `Name` column may show. Sorting the `Name` column orders by the label it displays.

### Accessing an Instance

The `Connect` column shows the instance's access addresses — a copy-paste SSH command and/or clickable links to web pages — depending on the instance's port configuration.

For example, paste the SSH command into your terminal to connect to the instance directly.

![Screenshot: Copying the SSH command from the Connect column](../assets/gpuservice/instances/list-item-ssh-access.png)

### Metrics

The `GPU`, `VRAM`, `CPU`, `RAM`, and `Storage` columns show live utilization gauges for each running instance, refreshed every few seconds while the page is visible. Each gauge reports the instance's **own** usage against its **own** quota, whatever the allocation mode: an exclusive instance reads the whole device, a slice reads its share, and a physical partition reads the partition's own capacity.

A figure that cannot be measured is shown as empty rather than zero — for example, a MIG partition reports no GPU core utilization (the driver cannot measure it), so its `GPU` gauge stays `--` while its `VRAM` gauge still works.

The figures come from the operator's instance metrics subresource and node exporter; see the [Instance Metrics reference](https://docs.gpustack.ai/gpustack-operator/main/docs/reference/instance-metrics/) for every field, its source, and its limits.

!!! note "About the gauges above"

    The list screenshot shows three demo instances under an artificial load: each ran a Python/PyTorch loop allocating host RAM plus repeating an 8192×8192 matrix multiplication on its device (`a = a @ a` in a loop). That is why the `GPU` gauge reads 100% on the exclusive L40S and on the 50%-sliced H100 (a slice saturating its own compute allowance reads 100%), and why the MIG instance's `GPU` gauge shows `--` while its `CPU` reads 100%.

## Editing an Instance

Click `Edit` on an instance to open its configuration.

![Screenshot: Edit instance form](../assets/gpuservice/instances/edit.png)

Most fields are not editable yet — only the display name and the SSH access configuration can be changed. You can add or remove SSH public keys, or disable SSH access.

!!! note

    Editing more of the instance configuration is planned for a future release.

## Operating an Instance

GPU Service provides several operations on instances: view logs, view events, stop/start, and delete.

### View Logs

Click `View Logs` to see the instance's logs. This is handy for watching the output of applications such as Jupyter Notebook or TensorBoard.

![Screenshot: Viewing instance logs](../assets/gpuservice/instances/view-logs.png)

### View Events

Click `View Events` to see the instance's events. This helps you track status changes — for example, an instance stuck in `Pending`, `Running`, or `Failed`.

![Screenshot: Viewing instance events](../assets/gpuservice/instances/view-events.png)

### Stop/Start/Delete

Click `Stop` to stop an instance and `Start` to start it again — useful for temporarily freeing resources and resuming work later.

!!! warning

    Stopping an instance releases its compute resources, and starting it re-creates the instance. The instance is then assigned a new IP address, and any data in ephemeral storage is lost.

Click `Delete` to delete an instance and release all of its resources.

## ComputeMaster Worker tunnel

This fork provides an optional SSH transport for Kubernetes GPU Service instances. It supports a source build and an offline extension for the GPUStack v2.3.1 image. ComputeMaster owns user authentication, password rotation, lease expiry, WebShell and audit. Its gateway connects to a private WebSocket on GPUStack. The Worker reuses its outbound `/connect` session to reach port 22 on the selected Pod. This path needs no node SSH account, public Pod port or per-node relay.

### Maintaining the fork

Keep new behavior in dedicated modules. When ComputeMaster needs different behavior from an upstream method, override that method in `gpustack/fork/` and delegate ordinary operations to the upstream class. Keep the original import commented out at the integration point and explain why the override is needed. For a small upstream defect, make a minimal inline fix and explain the behavior it protects. Put issue and PR links in the pull request description.

The source build selects the connection managers in `gpustack/fork/connection_manager.py` from `websocket_proxy/message_client.py` and `websocket_proxy/message_server.py`. It keeps the native heartbeat, registration guard and Worker deletion flow. Replacing or releasing a link immediately revokes its SSH streams under the same ownership check. Ordinary sessions use the original dispatch and teardown. The private routes are registered in `routes/routes.py`.

Only the v2.3.1 image overlay uses `fork/message_client.py` and `fork/message_server.py`. Its installer switches the imports in `server/app.py` and `worker/worker.py` and adds a post-delete callback in `routes/workers.py`. It leaves the release transport modules intact. Missing or ambiguous hooks stop the build before any files are written. Do not apply this overlay to a source build.

When upgrading, check both connection manager imports, route ownership during replacement, forced release and normal disconnect, and the Worker's `close_all` hook. Rerun the tunnel and overlay tests.

### Build and choose a deployment

Build for each target architecture from the root of the fork. Use an unmodified GPUStack v2.3.1 image as the base. The overlay retains its entrypoint and API routes, installs the tunnel modules and registers only the two private WebSocket routes. For an offline build, preload the Dockerfile frontend and matching base image. Pass the local base image reference with `--build-arg GPUSTACK_IMAGE=...`.

```sh
docker build -f pack/Dockerfile.instance-ssh -t gpustack-instance-ssh:v2.3.1 .
```

Use the image on the instance Workers and choose one server layout.

- **Separate ingress** keeps the original GPUStack Server running. Run one ingress process on its host with access to `127.0.0.1:80`. Point only the instance Workers at that ingress. It forwards allowlisted Worker calls and the original protocol to GPUStack. Keep ComputeMaster's management API address on the original Server.
- **Embedded** uses the image on the GPUStack Server too. Mount the policy file and set `GPUSTACK_INSTANCE_SSH_POLICY_FILE` on the Server. Restrict the two WebSocket routes below to the gateway. A Worker and its gateway connection must reach the same process. There is no cross-server fallback.

Use the same GPUStack release for the ingress and its upstream Server. Both ingress modes forward the installed release's Worker HTTP methods and endpoints (`SYSTEM_ROUTES`) using the Worker's credentials. The Server checks resource permissions. The ingress checks the registration token for registration and verifies pool membership for subsequent calls. Only `GET /version` is available without a credential from an allowed Worker source. Management and cluster-only routes stay on the original Server.

The ingress preserves port reservation tokens, model update preconditions and OTLP payload headers only on the corresponding routes. PD/Motor configuration reads and OTLP trace ingestion require a release that includes those endpoints. Installing the SSH extension on v2.3.1 does not add them.

### Policy and Worker setup

Generate a separate tunnel credential with 32 random bytes encoded as 64 lowercase hex characters. Store it only in the gateway's `keys/instance-tunnel` with mode `0600`. In the following policy template, replace the placeholder with the lowercase SHA-256 hex digest of the encoded credential without a newline. Use the actual cluster ID and owning principal ID. Mount the file read-only at `/keys/policy.json`.

```json
{
  "token_sha256": "<sha256-of-tunnel-credential>",
  "cluster_id": 1,
  "owner_principal_id": 1,
  "namespace": "gpustack-default",
  "prefix": "cm-test-"
}
```

Set `GPUSTACK_PROXY_MODE=tunnel`, `GPUSTACK_INSTANCE_SSH_NAMESPACE=gpustack-default` and `GPUSTACK_INSTANCE_SSH_PREFIX=cm-test-` on each Worker. Set `GPUSTACK_RUNTIME_KUBERNETES_NODE_NAME` from `spec.nodeName` via the Downward API. Match the namespace and prefix in the policy, admission rules and ComputeMaster delivery configuration.

The Worker needs its Kubernetes ServiceAccount token, cluster CA and `get` on Pods in that namespace. This grant allows reading any named Pod there. The application checks the prefix. Review ComputeMaster's `deploy/cluster-k3s/computemaster-ssh-identity/` manifests before applying them. New Pods need CPU and memory limits at Pod level, the `quay.io/gpustack/ssh-server:v1.4.0` sidecar named `sshd`, and the `cm-ssh-identity` init container reporting the Ed25519 host public key. The instance must reference exactly one managed SSH key named `cm-` followed by 32 lowercase hex characters.

In embedded mode ComputeMaster keeps the primary policy in `/run/cm-policy/ssh.json`. When a second K3s cluster joins, the delivery service writes `ssh-pools.json` in the same volume. Its first entry must match the primary policy. Duplicate cluster IDs, reused token digests or overlapping prefixes invalidate the additional routes. The primary credential continues to work independently. Each credential selects one cluster, and the embedded readiness response includes its `clusterId`. Upgrade the Server before attaching another cluster. Standalone Worker ingress and custom policy paths continue to use a single policy.

### Separate ingress example

Use an isolated host directory containing only `policy.json`, `management` (a dedicated GPUStack management API key) and `registration.sha256` (the hex SHA-256 digest of the cluster registration token, excluding the newline). Restrict file permissions. Keep management credentials off Workers. Replace these example private addresses in `edge.env`. Use the source IPs **seen by the ingress**. Worker sources and the gateway source must be disjoint. The node map uses Worker names and their registered IPv4 addresses.

```text
GPUSTACK_INSTANCE_SSH_POLICY_FILE=/keys/policy.json
INSTANCE_GATEWAY_SOURCE=10.70.0.10
WORKER_SOURCES=10.70.0.21,10.70.0.22
INSTANCE_NODES={"worker-a":"10.70.0.21","worker-b":"10.70.0.22"}
```

On Linux, bind to a protected interface shared with the gateway and Workers. Set `EDGE_BIND_IP` to its IP and `EDGE_KEYS` to the absolute path of the directory above. This example uses HTTP/WS inside a protected network. Port 8443 alone provides no encryption. Use a private encrypted network or TLS with verified peers over untrusted links. Do not rely on forwarded headers or shared NAT for identity.

```sh
docker run --network host --env-file edge.env \
  --mount "type=bind,src=${EDGE_KEYS:?},dst=/keys,readonly" \
  --entrypoint python3 gpustack-instance-ssh:v2.3.1 \
  -m uvicorn gpustack.websocket_proxy.instance_edge:app \
  --host "${EDGE_BIND_IP:?}" --port 8443 --workers 1 --no-proxy-headers --no-access-log
```

### Shared ingress for multiple clusters

For independent Kubernetes clusters on one GPUStack Server, use the separate ingress command above with `gpustack.websocket_proxy.instance_pools:app`. Keep `--workers 1 --no-proxy-headers` so the process owns every live link and checks the TCP peer. In the environment file, replace the single-pool settings with `GPUSTACK_INSTANCE_POOLS_FILE=/keys/pools.json`. Mount this example as `/keys/pools.json` after substituting your own values.

```json
{"gateway":"192.168.1.3","pools":[
  {"cluster":4,"nodes":{"worker-a":"10.0.0.4"},"sources":["10.0.0.4"]},
  {"cluster":5,"nodes":{"worker-b":"10.0.0.5"},"sources":["10.0.0.5"]}
]}
```

* `nodes` maps Worker names to registered IPv4 addresses. `sources` lists the IPv4 peers seen after NAT. A source can belong to only one cluster. The gateway must have a separate address. If several pools share one translated source, use separate listeners.
* Keep the management key in `/keys/management`. Under each `/keys/<cluster>/`, mount the matching `policy.json` and `registration.sha256` read-only. Worker names and registered IPv4 addresses must each be unique across all pools on the same Server. Give every pool non-overlapping instance prefixes, a separate registration token and a separate gateway credential. The gateway uses the matching credential on each connection.
* Protect HTTP/WS in transit as described above. Drain sessions before updating policies or rotating credentials, restart the ingress and probe `/v2/gpu-instances/ssh-ready` separately for each pool. Test the original instances before enabling new deliveries.

### Reconnection and timeouts

Use one ingress process per Worker pool. The ingress verifies the authenticated Worker's UUID before retiring a connection. For a reconnect with the same UUID, it waits for the Server to clear the old `proxy_address` before opening another upstream connection. The Server must then publish the new address before the ingress accepts the Worker. Each route check has a four-second deadline. If confirmation fails, the Worker retries with backoff. Check the Server's tunnel callbacks and the Worker API if retries persist.

The embedded Server revokes the local tunnel after a Worker deletion succeeds. A standalone or shared ingress checks active links every eight seconds, including links with no SSH sessions. On deletion or failed verification, it closes that Worker's upstream socket so the original Server can release the address. Reconnect SSH and WebShell after a link change.

The Server allows five seconds for the initial lookup on both private WebSocket routes. A timeout rejects the connection before the WebSocket upgrade. During an SSH or WebShell session, the Server waits eight seconds between identity checks and allows eleven seconds for each check. If a check times out, the Server closes only that session. Other sessions can continue using the same Worker connection.

The gateway has six seconds to reply to the Pod identity challenge. The Server then has eleven seconds to recheck the instance and Worker and forward `start`. The Worker allows eighteen seconds for both steps and checks the Pod again before dialing SSH. Once connected, idle and one-way terminals have no tunnel read timeout. Identity checks and gateway lease limits still apply. Normal EOF allows five seconds to drain output. Each disconnect send and acknowledgment wait is bounded to half a second. A stalled session does not require closing the shared Worker socket.

### Verify and roll back

1. Run `uv run pytest -q tests/websocket_proxy/test_instance_*.py tests/pack/test_instance_ssh_overlay.py tests/routers/test_workers.py` for the in-memory checks.
2. Check that the original API shows the expected Workers as Ready in tunnel mode. The gateway sends its own bearer credential to `/v2/gpu-instances/ssh-ready`. A positive probe confirms one Worker channel only.
3. For a test instance, the gateway opens `/v2/gpu-instances/{id}/ssh-tunnel`, verifies the Pod UID, address, image, limits and SSH host key, then sends binary `start`. GPUStack rechecks the target and the Worker rechecks the Pod before dialing. Both revalidate every eight seconds. Test CPU and whole-device access, WebShell, SSH password login, rejection after identity changes, expiry and cleanup.
4. To roll back, stop new deliveries, revoke access and drain sessions. Restore Worker images and the previous Server URL, then stop the separate ingress or restore the embedded Server image and unset the policy variable. Remove dedicated credentials and admission rules only after confirming no dependent instances remain.
