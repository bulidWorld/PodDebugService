"""提供 kubectl 只读 MCP 工具及其参数校验逻辑。"""

import re
import subprocess

RESOURCE_PROPERTIES = {
    "resource": {"type": "string", "pattern": "^[a-z0-9][a-z0-9.-]*$"},
    "name": {"type": "string", "pattern": "^[a-z0-9][a-z0-9.-]*$"},
    "namespace": {"type": "string", "pattern": "^[a-z0-9][a-z0-9.-]*$"},
}
LOG_PROPERTIES = {
    "kind": {"enum": ["pod", "job"], "default": "pod"},
    "name": RESOURCE_PROPERTIES["name"],
    "namespace": RESOURCE_PROPERTIES["namespace"],
    "container": RESOURCE_PROPERTIES["name"],
    "tail": {"type": "integer", "minimum": 1, "default": 100},
    "previous": {"type": "boolean", "default": False},
    "all_pods": {"type": "boolean", "default": False,
                 "description": "读取 Job 的所有 Pod 日志，并标记 Pod 和容器来源。"},
}
TOOLS = [
    {
        "name": "api_resources",
        "description": "发现 Kubernetes 资源类型、API 组和命名空间范围，包括 CRD。",
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
    },
    {
        "name": "get",
        "description": "读取 Kubernetes 资源。resource 使用 pods 或 deployments.apps 等完整资源类型，"
                       "省略 name 和 namespace 时跨命名空间列出该类型的资源。summary 返回表格。",
        "inputSchema": {
            "type": "object",
            "properties": {**RESOURCE_PROPERTIES, "output": {"enum": ["summary", "json", "yaml"]}},
            "required": ["resource"],
            "additionalProperties": False,
        },
    },
    {
        "name": "describe",
        "description": "查看 Kubernetes 资源详情及相关事件，支持按名称和命名空间查询。",
        "inputSchema": {
            "type": "object",
            "properties": RESOURCE_PROPERTIES,
            "required": ["resource"],
            "additionalProperties": False,
        },
    },
    {
        "name": "logs",
        "description": "读取 Pod 或 Job 的容器日志快照。默认返回最近 100 行，"
                       "可指定容器或读取上一次退出的容器日志。",
        "inputSchema": {
            "type": "object",
            "properties": LOG_PROPERTIES,
            "required": ["name", "namespace"],
            "additionalProperties": False,
        },
    },
]
RESOURCE_NAME = re.compile(r"[a-z0-9][a-z0-9.-]*")


def build_logs_command(arguments: dict) -> list[str]:
    """校验日志查询参数并生成 kubectl logs 命令。

    参数：
        arguments: Pod 或 Job 的日志查询参数。
    返回值：kubectl 参数列表。
    """
    if arguments.keys() - LOG_PROPERTIES.keys():
        raise ValueError("logs 收到未知参数")
    for field in ("name", "namespace", "container"):
        if field == "container" and field not in arguments:
            continue
        value = arguments.get(field)
        if not isinstance(value, str) or not RESOURCE_NAME.fullmatch(value):
            raise ValueError(f"logs 需要有效的 {field}")

    kind = arguments.get("kind", "pod")
    if kind not in ("pod", "job"):
        raise ValueError("kind 必须为 pod 或 job")
    tail = arguments.get("tail", 100)
    if type(tail) is not int or tail < 1:
        raise ValueError("tail 必须为正整数")
    previous = arguments.get("previous", False)
    all_pods = arguments.get("all_pods", False)
    if not isinstance(previous, bool) or not isinstance(all_pods, bool):
        raise ValueError("previous 和 all_pods 必须为布尔值")
    if all_pods and kind != "job":
        raise ValueError("all_pods 仅用于 Job")

    command = [
        "logs", f"{kind}/{arguments['name']}", "--namespace", arguments["namespace"], f"--tail={tail}"
    ]
    if "container" in arguments:
        command.extend(["--container", arguments["container"]])
    if previous:
        command.append("--previous")
    if all_pods:
        command.append("--all-pods=true")
    return command


def build_command(tool: str, arguments: dict) -> list[str]:
    """校验工具参数并生成 kubectl 命令。

    参数：
        tool: MCP 工具名称。
        arguments: 工具输入参数。
    返回值：kubectl 参数列表。
    """
    if tool == "api_resources" and not arguments:
        return ["api-resources"]
    if tool == "logs":
        return build_logs_command(arguments)
    if tool in ("get", "describe"):
        allowed = {"resource", "name", "namespace"}
        if tool == "get":
            allowed.add("output")
        if arguments.keys() - allowed:
            raise ValueError(f"{tool} 收到未知参数")
        values = [arguments[key] for key in ("resource", "name", "namespace") if key in arguments]
        if "resource" not in arguments or any(
            not isinstance(value, str) or not RESOURCE_NAME.fullmatch(value) for value in values
        ):
            raise ValueError("请输入有效的资源类型、名称和命名空间")
        command = [tool, arguments["resource"]]
        if "name" in arguments:
            command.append(arguments["name"])
        if "namespace" in arguments:
            command.extend(["--namespace", arguments["namespace"]])
        elif "name" not in arguments:
            command.append("--all-namespaces")
        output = arguments.get("output", "summary")
        if output not in ("summary", "json", "yaml"):
            raise ValueError("output 必须为 summary、json 或 yaml")
        if output != "summary":
            command.extend(["--output", output])
        return command
    raise ValueError("未知工具或参数无效")


def call_tool(params: dict) -> dict:
    """运行一次工具调用并返回 MCP 工具结果。

    参数：
        params: MCP tools/call 请求的参数。
    返回值：带文本内容和错误状态的工具结果。
    """
    tool = params.get("name", "")
    try:
        arguments = params.get("arguments", {})
        if not isinstance(arguments, dict):
            raise ValueError("arguments 必须为对象")
        command = build_command(tool, arguments)
        result = subprocess.run(
            ["kubectl", "--request-timeout=20s", *command],
            stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=30, check=False,
        )
        message = result.stdout if result.returncode == 0 else result.stderr
        failed = result.returncode != 0
    except (ValueError, OSError, subprocess.TimeoutExpired) as exc:
        message, failed = str(exc), True
    if len(message) > 48_000:
        hint = "请减小 tail 或指定单个 Pod 和容器。" if tool == "logs" else "请按命名空间或资源名称缩小查询范围。"
        message = message[:48_000] + f"\n输出已截断，{hint}"
    return {"content": [{"type": "text", "text": message}], "isError": failed}


