"""高铁云边协同测试容器——云服务器节点（CLOUD-0）。

功能：
1. 提供全局集群状态聚合接口（/cluster/status），实时巡检各轨旁边缘服务器。
2. 接收来自边缘服务器过载卸载或列车直连的任务（/execute、/cloud/execute），
   使用线程池并发执行确定性计算算子，并按 wall-clock 实测时间域返回队列等待与执行耗时。
3. 仅使用 Python 标准库，支持以 Docker 容器或独立 OS 进程双模式启动。
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
import threading
import time
import urllib.error
import urllib.request

# 节点身份与运行参数（均可通过环境变量覆盖）
NODE_ID = os.environ.get("NODE_ID", "CLOUD-0")
PORT = int(os.environ.get("PORT", "8000"))
MAX_WORKERS = max(1, int(os.environ.get("MAX_WORKERS", "4")))
CPU_GHZ = float(os.environ.get("CPU_GHZ", "100.0"))
MAX_WORK_ITERS = 2_000_000
START_MONOTONIC = time.monotonic()


def parse_endpoints(raw: str) -> dict[str, str]:
    """解析逗号分隔的端点映射（支持 'ES00=host:port' 或纯 'host:port'）。"""
    mapping: dict[str, str] = {}
    for idx, item in enumerate(x.strip() for x in raw.split(",") if x.strip()):
        if "=" in item:
            k, v = item.split("=", 1)
            mapping[k.strip()] = v.strip()
        else:
            mapping[f"ES{idx:02d}"] = item
    return mapping


EDGE_ENDPOINTS = parse_endpoints(os.environ.get("EDGE_ENDPOINTS", ""))

# 全局并发线程池与实时计数锁
EXECUTOR = ThreadPoolExecutor(max_workers=MAX_WORKERS)
STATS_LOCK = threading.Lock()
STATE = {
    "active_tasks": 0,
    "completed_tasks": 0,
}


def compute_operator(op: str, values: list[float], work_iters: int) -> dict[str, float | int]:
    """确定性计算算子：支持统计求和（stats）与浮点循环计算（compute）。"""
    clean_vals = [float(v) for v in values]
    base_sum = sum(clean_vals)
    base_sum_sq = sum(v * v for v in clean_vals)
    if op == "stats":
        return {"sum": base_sum, "sum_sq": base_sum_sq, "count": len(clean_vals)}

    # 确定性计算负载，确保并发压测时能测到真实排队与执行耗时
    iters = max(1, min(MAX_WORK_ITERS, int(work_iters)))
    acc = 0.0
    seed_val = (base_sum % 97.0) + 1.0
    for i in range(1, iters + 1):
        acc += math.sin((i + seed_val) * 1e-4) * math.cos(i * 5e-5)
    return {
        "sum": base_sum,
        "sum_sq": base_sum_sq,
        "count": len(clean_vals),
        "work_iters": iters,
        "checksum": round(acc, 8),
    }


def fetch_json(url: str, timeout_s: float = 2.0) -> dict:
    """发送 GET 请求并解析 JSON 响应。"""
    with urllib.request.urlopen(url, timeout=timeout_s) as resp:
        return json.loads(resp.read().decode("utf-8"))


def snapshot_status() -> dict:
    """读取当前云服务器运行状态快照。"""
    with STATS_LOCK:
        active = STATE["active_tasks"]
        completed = STATE["completed_tasks"]
    return {
        "node_id": NODE_ID,
        "role": "cloud",
        "port": PORT,
        "cpu_ghz": CPU_GHZ,
        "max_workers": MAX_WORKERS,
        "active_tasks": active,
        "completed_tasks": completed,
        "uptime_s": round(time.monotonic() - START_MONOTONIC, 3),
        "time_domain": "wall_clock_measurement",
    }


def _run_task(payload: dict, t_submit: float) -> dict:
    """线程池内部执行函数：统计真实排队等待与计算耗时。"""
    t_start = time.perf_counter()
    with STATS_LOCK:
        STATE["active_tasks"] += 1
    try:
        op = str(payload.get("op", "compute"))
        values = payload.get("values", [])
        work_iters = int(payload.get("work_iters", 50_000))
        result = compute_operator(op, values, work_iters)
    finally:
        t_end = time.perf_counter()
        with STATS_LOCK:
            STATE["active_tasks"] -= 1
            STATE["completed_tasks"] += 1

    hop_trace = list(payload.get("hop_trace", []))
    hop_trace.append(NODE_ID)
    queue_wait_ms = (t_start - t_submit) * 1000.0
    exec_ms = (t_end - t_start) * 1000.0
    return {
        "node_id": NODE_ID,
        "handled_by": NODE_ID,
        "role": "cloud",
        "task_id": payload.get("task_id"),
        "result": result,
        "queue_wait_ms": round(queue_wait_ms, 3),
        "exec_ms": round(exec_ms, 3),
        "elapsed_ms": round(queue_wait_ms + exec_ms, 3),
        "hop_trace": hop_trace,
        "routed_via": payload.get("routed_via", "direct_cloud"),
        "time_domain": "wall_clock_measurement",
    }


class CloudHandler(BaseHTTPRequestHandler):
    """云服务器 HTTP 请求处理器。"""

    def _send_json(self, code: int, body: dict) -> None:
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:
        if self.path == "/health":
            self._send_json(200, {
                "status": "ok",
                "node_id": NODE_ID,
                "role": "cloud",
                "time_domain": "wall_clock_measurement",
            })
            return

        if self.path == "/status":
            self._send_json(200, snapshot_status())
            return

        if self.path == "/cluster/status":
            edges = []
            online = 0
            for eid, endpoint in EDGE_ENDPOINTS.items():
                try:
                    info = fetch_json(f"http://{endpoint}/status", timeout_s=2.0)
                    info["online"] = True
                    info["endpoint"] = endpoint
                    online += 1
                    edges.append(info)
                except (urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError) as exc:
                    edges.append({
                        "node_id": eid,
                        "endpoint": endpoint,
                        "online": False,
                        "error": str(exc),
                    })
            self._send_json(200, {
                "cloud": snapshot_status(),
                "edges": edges,
                "online_edges": online,
                "total_edges": len(EDGE_ENDPOINTS),
                "time_domain": "wall_clock_measurement",
            })
            return

        self._send_json(404, {"error": f"Unknown GET path: {self.path}"})

    def do_POST(self) -> None:
        if self.path not in ("/execute", "/cloud/execute"):
            self._send_json(404, {"error": f"Unknown POST path: {self.path}"})
            return

        length = int(self.headers.get("Content-Length", 0))
        raw_body = self.rfile.read(length) if length > 0 else b"{}"
        try:
            payload = json.loads(raw_body.decode("utf-8") or "{}")
        except json.JSONDecodeError as exc:
            self._send_json(400, {"error": f"Invalid JSON: {exc}"})
            return

        t_submit = time.perf_counter()
        fut = EXECUTOR.submit(_run_task, payload, t_submit)
        out = fut.result()
        self._send_json(200, out)

    def log_message(self, fmt: str, *args) -> None:
        # 屏蔽标准 HTTP 访问日志刷屏
        pass


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", PORT), CloudHandler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        EXECUTOR.shutdown(wait=False)
