"""MCP entry point for Kubernetes network diagnostics."""

from __future__ import annotations

from contextlib import asynccontextmanager
import asyncio
import logging
import os
import re
import time
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from importlib.resources import files
from typing import Any

from kubernetes import client, config
from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.auth.settings import AuthSettings
from mcp.server.fastmcp import FastMCP
from mcp.types import CallToolResult, EmbeddedResource, TextContent, TextResourceContents
from starlette.applications import Starlette
from starlette.types import ASGIApp
from pydantic import BaseModel, ConfigDict, Field, create_model
import yaml
from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError

from .auth import CallerTokenVerifier
from .access_logging import AccessLogMiddleware
from .config import Settings
from .executor import ValidationError, build_command, execute
from .logging_utils import configure_logging, log_event
from .pool import DebugPodPool
from . import kubectl_tools

LOG = logging.getLogger("poddebug")
settings = Settings.from_env()
pool: DebugPodPool | None = None
core_api: Any = None
token_verifier = CallerTokenVerifier(settings.mcp_callers_json)
_LOG_RESOURCE_TTL_SECONDS = 900
_LOG_RESOURCE_MAX_ENTRIES = 100
_log_resources: dict[str, tuple[float, str, str]] = {}


class ExecCommandOutput(BaseModel):
    """MCP 工具对外返回的结构化诊断结果。"""

    model_config = ConfigDict(populate_by_name=True, extra="forbid")

    #: 命令执行及 HTTP 状态检查是否成功。
    success: bool
    #: 命令进程退出码。
    exit_code: int = Field(alias="exitCode")
    #: 命令标准输出。
    stdout: str
    #: 命令标准错误。
    stderr: str
    #: 命令是否超时。
    timed_out: bool = Field(alias="timedOut")
    #: 实际执行命令的 Pod 名称；未分配 Pod 时为 None。
    pod_name: str | None = Field(alias="podName")
    #: 实际执行的命名空间。
    namespace: str
    #: Pod 实际所在节点；未调度或未分配时为 None。
    node_name: str | None = Field(alias="nodeName")
    #: 是否复用了池中已有 Pod。
    reused: bool
    #: 命令耗时，单位为毫秒。
    duration_ms: int = Field(alias="durationMs")
    #: HTTP 操作响应状态码；其他操作时为 None。
    http_status_code: int | None = Field(default=None, alias="httpStatusCode")


def _load_tool_contract() -> tuple[dict[str, Any], dict[str, Any]]:
    """加载并校验 MCP YAML 契约与服务实现的字段一致性。

    参数：
        无；可通过 PODDEBUG_MCP_CONFIG 指定契约文件路径。
    返回：
        (完整契约, diagnose_network_connectivity 工具定义)。
    异常：
        RuntimeError: 文件无法读取或 YAML 无法解析时抛出。
        ValueError: 工具定义、安全元数据或输入输出结构不匹配时抛出。
    """
    configured_path = os.getenv("PODDEBUG_MCP_CONFIG")
    path = Path(configured_path) if configured_path else None
    try:
        contract_text = (
            path.read_text(encoding="utf-8")
            if path is not None
            else files("poddebug").joinpath("mcp.yaml").read_text(encoding="utf-8")
        )
        contract = yaml.safe_load(contract_text)
    except (OSError, yaml.YAMLError) as exc:
        source = str(path) if path is not None else "poddebug/mcp.yaml"
        raise RuntimeError(f"could not load MCP contract from {source}: {exc}") from exc
    if not isinstance(contract, dict) or not isinstance(contract.get("tools"), list):
        raise ValueError("MCP contract must define a tools array")
    tools = contract["tools"]
    if not tools or any(not isinstance(item, dict) for item in tools):
        raise ValueError("MCP contract must define one or more tool objects")
    tool_names = [item.get("name") for item in tools]
    if any(not isinstance(name, str) or not name for name in tool_names):
        raise ValueError("every MCP tool must have a non-empty name")
    if len(set(tool_names)) != len(tool_names):
        raise ValueError("MCP tool names must be unique")
    schema_path = Path(__file__).resolve().parent / "mtap-tool.schema.yaml"
    try:
        mtap_schema = yaml.safe_load(schema_path.read_text(encoding="utf-8"))
        Draft202012Validator.check_schema(mtap_schema)
    except (OSError, yaml.YAMLError) as exc:
        raise RuntimeError(f"could not load MTAP schema from {schema_path}: {exc}") from exc
    for tool_definition in tools:
        errors = sorted(
            Draft202012Validator(mtap_schema).iter_errors(tool_definition),
            key=lambda error: list(map(str, error.absolute_path)),
        )
        if errors:
            error = errors[0]
            location = ".".join(map(str, error.absolute_path)) or "tool"
            raise ValueError(
                f"MCP tool {tool_definition.get('name')!r} does not match MTAP schema "
                f"at {location}: {error.message}"
            )
        try:
            Draft202012Validator.check_schema(tool_definition["inputSchema"])
            if "outputSchema" in tool_definition:
                Draft202012Validator.check_schema(tool_definition["outputSchema"])
        except SchemaError as exc:
            raise ValueError(
                f"MCP tool {tool_definition['name']!r} has an invalid JSON Schema: {exc}"
            ) from exc
    tool = next((item for item in tools if item["name"] == "diagnose_network_connectivity"), None)
    if tool is None:
        raise ValueError("MCP contract must define diagnose_network_connectivity")
    input_schema = tool.get("inputSchema")
    input_properties = input_schema.get("properties", {}) if isinstance(input_schema, dict) else {}
    if (
        not isinstance(tool.get("name"), str)
        or not tool["name"]
        or not isinstance(input_schema, dict)
        or not isinstance(input_properties, dict)
        or not isinstance(input_schema.get("required", []), list)
        or not set(input_schema.get("required", [])) <= set(input_properties)
    ):
        raise ValueError(
            "MCP contract must define a named tool and a valid input schema"
        )
    if set(input_properties) != {"operation", "target", "namespace", "node_name", "timeout"}:
        raise ValueError("MCP contract inputs do not match diagnose_network_connectivity implementation")
    # 参数的类型和执行边界必须同时由 MCP schema 与运行时校验实现。
    expected_inputs = {
        "operation": {"type": "string"},
        "target": {"type": "string"},
        "namespace": {"type": "string"},
        "node_name": {"type": ["string", "null"]},
        "timeout": {"type": "integer", "minimum": 1, "maximum": 60},
    }
    for field_name, constraints in expected_inputs.items():
        field = input_properties[field_name]
        if not isinstance(field, dict) or any(
            field.get(key) != value for key, value in constraints.items()
        ):
            raise ValueError(f"MCP contract input field {field_name!r} does not match implementation")
    if set(input_properties["operation"].get("enum", [])) != {"http", "dns", "tcp"}:
        raise ValueError("MCP contract operation enum does not match implementation")
    if set(input_schema.get("required", [])) != {"operation", "target"}:
        raise ValueError("MCP contract required inputs do not match implementation")
    output_schema = tool.get("outputSchema")
    if not isinstance(output_schema, dict) or output_schema.get("type") != "object":
        raise ValueError("MCP contract tool must define an object outputSchema")
    output_fields = {
        "success",
        "exitCode",
        "stdout",
        "stderr",
        "timedOut",
        "podName",
        "namespace",
        "nodeName",
        "reused",
        "durationMs",
        "httpStatusCode",
    }
    output_properties = output_schema.get("properties", {})
    if not isinstance(output_properties, dict) or set(output_properties) != output_fields or not output_fields - {
        "httpStatusCode"
    } <= set(output_schema.get("required", [])):
        raise ValueError("MCP contract output schema does not match diagnose_network_connectivity output")
    expected_outputs = {
        "success": "boolean", "exitCode": "integer", "stdout": "string", "stderr": "string",
        "timedOut": "boolean", "podName": ["string", "null"], "namespace": "string",
        "nodeName": ["string", "null"], "reused": "boolean", "durationMs": "integer",
        "httpStatusCode": ["integer", "null"],
    }
    if any(output_properties[key].get("type") != value for key, value in expected_outputs.items()):
        raise ValueError("MCP contract output types do not match diagnose_network_connectivity implementation")
    return contract, tool


MCP_CONTRACT, TOOL_CONTRACT = _load_tool_contract()


mcp = FastMCP(
    "kubernetes-network-diagnostics",
    host=settings.http_host,
    port=settings.http_port,
    streamable_http_path="/pod-debug-service/api/v1/mcp",
    token_verifier=token_verifier,
    auth=AuthSettings(
        issuer_url=settings.public_url,
        resource_server_url=settings.public_url,
        validate_token_resource=False,
    ),
)


@mcp.resource("pod-debug-logs://{resource_id}", mime_type="text/plain")
def read_kubernetes_container_logs(resource_id: str) -> str:
    """按工具返回的资源 URI 读取容器日志正文。

    参数：
        resource_id: 日志资源的随机标识。
    返回：
        日志正文。
    异常：
        ValueError: 资源不存在、已过期或不属于当前调用方时抛出。
    """
    access_token = get_access_token()
    entry = _log_resources.get(resource_id)
    if entry is None or entry[0] <= time.monotonic():
        _log_resources.pop(resource_id, None)
        raise ValueError("日志资源不存在或已过期")
    _, owner, content = entry
    if access_token is None or owner != access_token.client_id:
        raise ValueError("无权读取此日志资源")
    return content


def _valid_k8s_name(value: str, field: str) -> str:
    """校验命名空间或节点名称是否符合 Kubernetes 名称格式。

    参数：
        value: 待校验的名称。
        field: 用于错误信息的参数名称。
    返回：
        校验通过的原始名称。
    异常：
        ValidationError: 名称为空、过长或格式不合法时抛出。
    """
    if (
        not isinstance(value, str)
        or not re.fullmatch(r"[a-z0-9](?:[-a-z0-9.]*[a-z0-9])?", value)
        or len(value) > 253
    ):
        raise ValidationError(f"{field} must be a valid Kubernetes name")
    return value


def _init_kubernetes() -> None:
    """加载集群内或本地 Kubernetes 配置并初始化 Pod 池。

    参数：
        无；本地配置路径取自 Settings.kubeconfig。
    返回：
        无；设置模块级 CoreV1Api 客户端和 DebugPodPool。
    """
    global core_api, pool
    try:
        config.load_incluster_config()
    except config.ConfigException:
        config.load_kube_config(config_file=settings.kubeconfig)
    core_api = client.CoreV1Api()
    pool = DebugPodPool(core_api, settings)


async def diagnose_network_connectivity(
    operation: str,
    target: str,
    namespace: str | None = None,
    node_name: str | None = None,
    timeout: int = 30,
) -> ExecCommandOutput:
    """在 Kubernetes 诊断 Pod 内执行受限的 HTTP、DNS 或 TCP 连通性检查。

    参数：
        operation: 操作类型，支持 http、dns、tcp。
        target: 对应操作的 URL、主机名或 host:port。
        namespace: 可选命名空间，缺省时使用服务默认值。
        node_name: 可选的工作节点名称。
        timeout: 命令时限，必须为 1 到 60 秒的整数。
    返回：
        包含命令输出、退出状态和 Pod 执行环境的结构化结果。
    """
    selected_namespace = namespace or settings.default_namespace
    # 先检查调用身份与工具权限，再校验所有用户可控的执行参数。
    access_token = get_access_token()
    if access_token is None:
        # HTTP middleware normally rejects missing/invalid credentials before dispatch.
        return ExecCommandOutput(
            success=False,
            exitCode=1,
            stdout="",
            stderr="Bearer token required",
            timedOut=False,
            podName=None,
            namespace=selected_namespace,
            nodeName=node_name,
            reused=False,
            durationMs=0,
        )
    if "ALL" not in access_token.scopes and "diagnose_network_connectivity" not in access_token.scopes:
        return ExecCommandOutput(
            success=False,
            exitCode=1,
            stdout="",
            stderr="caller is not authorized for diagnose_network_connectivity",
            timedOut=False,
            podName=None,
            namespace=selected_namespace,
            nodeName=node_name,
            reused=False,
            durationMs=0,
        )
    try:
        _valid_k8s_name(selected_namespace, "namespace")
        if selected_namespace not in settings.allowed_namespaces:
            raise ValidationError(f"namespace {selected_namespace!r} is not allowed")
        if node_name is not None:
            _valid_k8s_name(node_name, "node_name")
            if settings.allowed_nodes and node_name not in settings.allowed_nodes:
                raise ValidationError(f"node {node_name!r} is not allowed")
        if isinstance(timeout, bool) or not isinstance(timeout, int) or not 1 <= timeout <= 60:
            raise ValidationError("timeout must be an integer from 1 to 60 seconds")
        command = build_command(operation, target)
    except ValidationError as exc:
        return ExecCommandOutput(
            success=False,
            exitCode=2,
            stdout="",
            stderr=str(exc),
            timedOut=False,
            podName=None,
            namespace=selected_namespace,
            nodeName=node_name,
            reused=False,
            durationMs=0,
        )
    if pool is None:
        return ExecCommandOutput(
            success=False,
            exitCode=1,
            stdout="",
            stderr="Kubernetes client is unavailable",
            timedOut=False,
            podName=None,
            namespace=selected_namespace,
            nodeName=node_name,
            reused=False,
            durationMs=0,
        )
    record = None
    reused = False
    request_started = time.monotonic()
    try:
        # 获取 Pod 后始终通过 finally 释放占用，覆盖执行成功和异常路径。
        record, reused = await pool.acquire(selected_namespace, node_name)
        result = await execute(
            core_api, selected_namespace, record.name, command, timeout, settings.max_output_bytes
        )
        response: dict[str, Any] = {
            "success": result.success,
            "exitCode": result.exit_code,
            "stdout": result.stdout,
            "stderr": result.stderr,
            "timedOut": result.timed_out,
            "podName": record.name,
            "namespace": selected_namespace,
            "nodeName": record.node_name,
            "reused": reused,
            "durationMs": result.duration_ms,
        }
        if operation == "http":
            response["httpStatusCode"] = result.http_status_code
        log_event(
            LOG,
            logging.INFO,
            "http",
            "诊断命令执行完成",
            method="EXEC",
            path=f"/{operation}",
            duration_ms=int((time.monotonic() - request_started) * 1000),
            status=200 if result.success else 502,
            namespace=selected_namespace,
            pod_name=record.name,
            reused=reused,
        )
        return ExecCommandOutput.model_validate(response)
    except Exception as exc:
        log_event(
            LOG,
            logging.ERROR,
            "exception",
            "诊断请求执行失败",
            exc_info=True,
            method="EXEC",
            path=f"/{operation}",
            duration_ms=int((time.monotonic() - request_started) * 1000),
            status=500,
            namespace=selected_namespace,
        )
        return ExecCommandOutput(
            success=False,
            exitCode=1,
            stdout="",
            stderr=str(exc)[: settings.max_output_bytes],
            timedOut=False,
            podName=record.name if record else None,
            namespace=selected_namespace,
            nodeName=record.node_name if record else node_name,
            reused=reused,
            durationMs=0,
        )
    finally:
        if record is not None:
            await pool.release(record)


def _execute_kubectl_tool(tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    """校验调用方工具权限并执行只读 kubectl 工具。

    参数：
        tool_name: kubectl MCP 工具名称。
        arguments: 工具调用参数。
    返回：
        kubectl MCP 工具执行结果。
    """
    access_token = get_access_token()
    if access_token is None or (
        "ALL" not in access_token.scopes and tool_name not in access_token.scopes
    ):
        raise PermissionError("caller is not authorized for " + tool_name)
    result = kubectl_tools.call_tool({"name": tool_name, "arguments": arguments})
    return result


def _call_kubectl_tool(tool_name: str, arguments: dict[str, Any]) -> str:
    """执行只读 kubectl 工具并提取文本结果。

    参数：
        tool_name: kubectl MCP 工具名称。
        arguments: 工具调用参数。
    返回：
        kubectl 输出文本。
    """
    result = _execute_kubectl_tool(tool_name, arguments)
    if result["isError"]:
        raise ValueError(result["content"][0]["text"])
    return result["content"][0]["text"]


def list_kubernetes_api_resources() -> str:
    """列出 Kubernetes API 资源类型和 API 组。

    参数：无。
    返回：API 资源列表文本。
    """
    return _call_kubectl_tool("list_kubernetes_api_resources", {})


def kubectl_get(resource: str, name: str | None = None, namespace: str | None = None,
                output: str = "summary") -> str:
    """读取 Kubernetes 资源，可选返回 JSON 或 YAML。

    参数：resource 为资源类型；name 和 namespace 为可选定位字段；output 为输出格式。
    返回：资源查询结果文本。
    """
    return _call_kubectl_tool("get_kubernetes_resources", {key: value for key, value in {
        "resource": resource, "name": name, "namespace": namespace, "output": output
    }.items() if value is not None})


def kubectl_describe(resource: str, name: str | None = None, namespace: str | None = None) -> str:
    """查看 Kubernetes 资源详情和相关事件。

    参数：resource 为资源类型；name 和 namespace 为可选定位字段。
    返回：资源详情文本。
    """
    return _call_kubectl_tool("describe_kubernetes_resource", {key: value for key, value in {
        "resource": resource, "name": name, "namespace": namespace
    }.items() if value is not None})


def kubectl_logs(name: str, namespace: str, kind: str = "pod", container: str | None = None,
                 tail: int = 100, previous: bool = False, all_pods: bool = False) -> CallToolResult:
    """读取 Pod 或 Job 的容器日志，并返回轻量资源引用。

    参数：name 和 namespace 定位资源；kind 选择 Pod 或 Job；container 指定容器；
        tail 指定行数；previous 读取上次容器日志；all_pods 读取 Job 的全部 Pod。
    返回：简短说明和 MCP 日志资源链接，正文按需读取。
    """
    result = _execute_kubectl_tool("get_kubernetes_container_logs", {key: value for key, value in {
        "name": name, "namespace": namespace, "kind": kind, "container": container,
        "tail": tail, "previous": previous, "all_pods": all_pods
    }.items() if value is not None})
    if result["isError"]:
        return CallToolResult(content=[TextContent(type="text", text=result["content"][0]["text"])], isError=True)

    access_token = get_access_token()
    if access_token is None:
        return CallToolResult(content=[TextContent(type="text", text="无法识别当前调用方")], isError=True)
    resource_id = uuid.uuid4().hex
    now = time.monotonic()
    expired = [key for key, (expires_at, _, _) in _log_resources.items() if expires_at <= now]
    for key in expired:
        _log_resources.pop(key, None)
    while len(_log_resources) >= _LOG_RESOURCE_MAX_ENTRIES:
        oldest = min(_log_resources, key=lambda key: _log_resources[key][0])
        _log_resources.pop(oldest, None)
    log_text = result["content"][0]["text"]
    _log_resources[resource_id] = (now + _LOG_RESOURCE_TTL_SECONDS, access_token.client_id, log_text)
    resource = EmbeddedResource(
        type="resource",
        resource=TextResourceContents.model_construct(
            uri=f"{namespace}-{kind}-{name}-logs-{resource_id}.txt",
            mimeType="text/plain",
            text=log_text,
        ),
    )
    summary = f"已返回 {namespace}/{kind}/{name} 的容器日志资源，正文共 {len(log_text)} 字符。"
    return CallToolResult(content=[TextContent(type="text", text=summary), resource])


def _input_model_from_schema(schema: dict[str, Any]) -> type[BaseModel]:
    """根據 MCP 輸入 schema 建立 FastMCP 可識別的參數模型。

    参数：
        schema: 工具定义中的 JSON Schema 对象。
    返回：
        描述工具输入字段、默认值及限制的 Pydantic 模型。
    """
    annotations: dict[str, Any] = {"http": str, "dns": str, "tcp": str}
    fields: dict[str, Any] = {}
    required = set(schema.get("required", []))
    for name, definition in schema["properties"].items():
        field_type = definition["type"]
        if field_type == "string":
            python_type: Any = str
        elif field_type == ["string", "null"]:
            python_type = str | None
        elif field_type == "integer":
            python_type = int
        else:
            raise ValueError(f"unsupported input schema type for {name!r}: {field_type!r}")
        default = ... if name in required else definition.get("default", None)
        constraints: dict[str, Any] = {}
        if "enum" in definition:
            constraints["enum"] = definition["enum"]
        if "minimum" in definition:
            constraints["ge"] = definition["minimum"]
        if "maximum" in definition:
            constraints["le"] = definition["maximum"]
        fields[name] = (python_type, Field(default, description=definition.get("description"), **constraints))
    return create_model(
        "ExecDebugCommandInput",
        __config__=ConfigDict(extra="forbid"),
        **fields,
    )


registered_tool = mcp.add_tool(
    diagnose_network_connectivity,
    name=TOOL_CONTRACT["name"],
    description=TOOL_CONTRACT["description"],
    meta=TOOL_CONTRACT["_meta"],
    structured_output=True,
)
registered_info = next(
    info for info in mcp._tool_manager.list_tools() if info.name == TOOL_CONTRACT["name"]
)
registered_info.parameters = _input_model_from_schema(TOOL_CONTRACT["inputSchema"]).model_json_schema(
    mode="validation", by_alias=True
)
registered_info.fn_metadata.output_schema = TOOL_CONTRACT["outputSchema"]

_KUBECTL_HANDLERS = {
    "list_kubernetes_api_resources": list_kubernetes_api_resources,
    "get_kubernetes_resources": kubectl_get,
    "describe_kubernetes_resource": kubectl_describe,
    "get_kubernetes_container_logs": kubectl_logs,
}
_contract_tool_names = {tool_definition["name"] for tool_definition in MCP_CONTRACT["tools"]}
if _contract_tool_names != {"diagnose_network_connectivity", *_KUBECTL_HANDLERS}:
    raise ValueError("MCP contract tools do not match the registered server handlers")
for _tool_definition in MCP_CONTRACT["tools"]:
    _tool_name = _tool_definition["name"]
    if _tool_name == "diagnose_network_connectivity":
        continue
    _tool_handler = _KUBECTL_HANDLERS[_tool_name]
    mcp.add_tool(
        _tool_handler,
        name=_tool_name,
        description=_tool_definition["description"],
        meta=_tool_definition["_meta"],
    )
    _registered_info = next(
        info for info in mcp._tool_manager.list_tools() if info.name == _tool_name
    )
    _registered_info.parameters = _tool_definition["inputSchema"]


def main() -> None:
    """配置标准错误日志并以 Streamable HTTP 方式运行 MCP 服务。

    参数：
        无。
    返回：
        无；服务运行至进程中断。
    """
    configure_logging(os_level())
    try:
        asyncio.run(_run_logged_streamable_http())
    except KeyboardInterrupt:
        pass


_streamable_http_app = mcp.streamable_http_app()
_mcp_http_lifespan = _streamable_http_app.router.lifespan_context


@asynccontextmanager
async def _http_lifespan(app: Starlette) -> AsyncIterator[None]:
    """在 HTTP 服务运行期间共享 Pod 池，并管理 MCP 会话。

    参数：
        app: 提供 Streamable HTTP 入口的 Starlette 应用。
    返回：
        异步上下文迭代器；服务退出时先关闭 MCP 会话，再停止清理器。
    """
    _init_kubernetes()
    pod_pool = pool
    assert pod_pool is not None
    await pod_pool.start()
    try:
        async with _mcp_http_lifespan(app):
            yield
    finally:
        await pod_pool.close()


_streamable_http_app.router.lifespan_context = _http_lifespan


def _logged_streamable_http_app() -> ASGIApp:
    """返回安装访问日志包装器的 MCP HTTP ASGI 应用。

    参数：
        无。
    返回：
        按配置捕获可选正文的 Streamable HTTP ASGI 应用。
    """
    return AccessLogMiddleware(_streamable_http_app, settings.http_log_payload_enabled)


async def _run_logged_streamable_http() -> None:
    """启动带访问日志的 Streamable HTTP 服务。

    参数：
        无。
    返回：
        服务退出后返回。
    """
    import uvicorn

    config = uvicorn.Config(
        _logged_streamable_http_app(),
        host=settings.http_host,
        port=settings.http_port,
        log_level=os_level_name(),
        access_log=False,
        log_config=None,
    )
    await uvicorn.Server(config).serve()


def os_level_name() -> str:
    """读取并规范化 Uvicorn 使用的日志级别名称。

    参数：
        无。
    返回：
        可供 Uvicorn 接受的小写日志级别名称。
    """
    return logging.getLevelName(os_level()).lower()


def os_level() -> int:
    """读取日志级别环境变量并回退到 INFO。

    参数：
        无。
    返回：
        logging 模块对应的数值级别。
    """
    import os

    return getattr(logging, os.getenv("LOG_LEVEL", "INFO").upper(), logging.INFO)


if __name__ == "__main__":
    main()
