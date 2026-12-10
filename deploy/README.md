# Kubernetes manifests

`deployment-plan.xml` 是符合 `context/开发/deployment-plan.xsd` 的执行计划，按下述顺序使用 `apply` 部署全部 YAML。计划中的路径相对于仓库根目录解析，执行器的工作目录应设置为仓库根目录。

按以下顺序创建资源：

```bash
kubectl apply -f deploy/0010-namespace.yaml
kubectl apply -f deploy/0020-account-role.yaml
kubectl apply -f deploy/0030-configmap.yaml
kubectl apply -f deploy/0035-callers-secret.yaml
kubectl apply -f deploy/0040-kubernetes.yaml
```

`api/mcp.yaml` 定义所有 MCP 工具的输入输出 schema 和 MTAP 元数据，每个工具定义均按 `models/mtap-tool.schema.yaml` 校验。服务通过 MCP Streamable HTTP 发布只读 kubectl 工具 `list_kubernetes_api_resources`、`get_kubernetes_resources`、`describe_kubernetes_resource`、`get_kubernetes_container_logs`；其参数值校验和受限 kubectl 命令构造位于 `poddebug/kubectl_tools.py`。这些工具同样使用 `MCP_CALLERS_JSON` 授权，需在调用方 `tools` 列表中列出工具名或配置 `ALL`。kubectl 工具需要 `0020-account-role.yaml` 中的集群范围只读 RBAC。MCP YAML 不是 Kubernetes 资源，不能用 `kubectl apply`。生产环境请将 `0035-callers-secret.yaml` 中的示例 token 替换为长随机值，避免将生产 token 提交到版本库。集群外访问时应配置 TLS Ingress/Gateway，并把 `PODDEBUG_PUBLIC_URL` 与 `api/mcp.yaml` 中的 URL 改成外部 HTTPS 地址。

`get_kubernetes_container_logs` 返回简短摘要和符合 `models/tool_resource_schema.yaml` 的内嵌文本资源；日志同时在服务内存中保留 15 分钟，且只允许原调用方通过资源 URI 读取。

MCP endpoint 为 `http://pod-debug-service.pod-debug.svc.cluster.local:8000/pod-debug-service/api/v1/mcp`。集群内客户端使用 `Authorization: Bearer <token>` 请求。

`0040-kubernetes.yaml` 包含单副本 Deployment 和 ClusterIP Service。将其中的镜像占位符替换为已推送的服务镜像。

`0020-account-role.yaml` 为服务账号授予 `pod-debug` 中 Pod 的查询、创建、更新、删除和 Exec 权限，读取 Node 的权限，以及 kubectl 工具所需的集群范围资源 `get`、`list`、`watch` 权限。若在 `PODDEBUG_ALLOWED_NAMESPACES` 中增加其他 Namespace，必须在此文件中为该 Namespace 增加一组 Role 和 RoleBinding。

服务和诊断 Pod 统一使用 `pod-debug` Namespace。
