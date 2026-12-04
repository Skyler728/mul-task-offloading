"""轨旁边缘服务器节点服务（ES00 / ES01 / ES02）。

功能：
1. 保持对旧版 POST / 接口的完全向后兼容（{"values": [...]}）。
2. 提供 GET /health 与 GET /status 接口，对外暴露实时并发数与卸载统计。
3. 提供 POST /execute 接口，支持三种核心协同路由策略：
   - local_edge: 本节点线程池直接执行（20 GHz 轨旁边缘算力默认档案）。
   - relay: 沿 relay_path 或 target_edge 进行跨基站/跨边缘切换中继转发（如 ES00->ES01->ES02）。
   - cloud / auto 过载回退: 当并发在途任务 >= OVERLOAD_QUEUE_LIMIT 且配置了云端地址时，
     自动通过 HTTP 将任务卸载至云服务器（CLOUD-0）并返回完整跳数轨迹与实测时延。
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

# 节点身份与默认参数（严格对齐雅万高铁 20 GHz 边缘算力规格）
NODE_ID = os.environ.get("NODE_ID", "ES00")
PORT = int(os.environ.get("PORT", "8080"))
CPU_GHZ = float(os.environ.get("CPU_GHZ", "20.0"))
MAX_WORKERS = max(1, int(os.environ.get("MAX_WORKERS", "2")))
OVERLOAD_QUEUE_LIMIT = max(1, int(os.environ.get("OVERLOAD_QUEUE_LIMIT", "2")))
CLOUD_ENDPOINT = os.environ.get("CLOUD_ENDPOINT", "").strip()
SIMULATED_BACKHAUL_MS = max(0.0, float(os.environ.get("SIMULATED_BACKHAUL_MS", "0.0")))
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


PEER_ENDPOINTS = parse_endpoints(os.environ.get("PEER_ENDPOINTS", ""))

EXECUTOR = ThreadPoolExecutor(max_workers=MAX_WORKERS)
STATS_LOCK = threading.Lock()
STATE = {
    "in_flight": 0,
    "completed_local": 0,
    "offloaded_to_cloud": 0,
    "relayed_to_peer": 0,
}


def compute_operator(op: str, values: list[float], work_iters: int) -> dict[str, float | int]:
    """确定性统计算子与浮点计算负载。"""
    clean_vals = [float(v) for v in values]
    base_sum = sum(clean_vals)
    base_sum_sq = sum(v * v for v in clean_vals)
    if op == "stats":
        return {"sum": base_sum, "sum_sq": base_sum_sq, "count": len(clean_vals)}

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


def post_json(url: str, payload: dict, timeout_s: float = 30.0) -> dict:
    """向云端或邻接边缘节点转发 JSON 任务。"""
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/json; charset=utf-8"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout_s) as resp:
        return json.loads(resp.read().decode("utf-8"))


def snapshot_status() -> dict:
    """获取当前边缘节点实时状态快照。"""
    with STATS_LOCK:
        snap = dict(STATE)
    snap.update({
        "node_id": NODE_ID,
        "role": "edge",
        "port": PORT,
        "cpu_ghz": CPU_GHZ,
        "max_workers": MAX_WORKERS,
        "overload_limit": OVERLOAD_QUEUE_LIMIT,
        "cloud_endpoint": CLOUD_ENDPOINT,
        "peers": sorted(PEER_ENDPOINTS.keys()),
        "simulated_backhaul_ms": SIMULATED_BACKHAUL_MS,
        "uptime_s": round(time.monotonic() - START_MONOTONIC, 3),
        "time_domain": "wall_clock_measurement",
    })
    return snap


def execute_locally(payload: dict, hop_trace: list[str], routed_via: str, arrived_at: float) -> dict:
    """在本地边缘线程池执行任务，并确保释放槽位。"""
    t_submit = time.perf_counter()

    def _work() -> tuple[dict, float, float]:
        t_start = time.perf_counter()
        op = str(payload.get("op", "compute"))
        values = payload.get("values", [])
        work_iters = int(payload.get("work_iters", 50_000))
        res = compute_operator(op, values, work_iters)
        t_end = time.perf_counter()
        return res, (t_start - t_submit) * 1000.0, (t_end - t_start) * 1000.0

    try:
        res, queue_wait_ms, exec_ms = EXECUTOR.submit(_work).result()
    finally:
        with STATS_LOCK:
            STATE["in_flight"] -= 1
            STATE["completed_local"] += 1

    total_ms = (time.perf_counter() - arrived_at) * 1000.0
    return {
        "node_id": NODE_ID,
        "handled_by": NODE_ID,
        "role": "edge",
        "task_id": payload.get("task_id"),
        "result": res,
        "queue_wait_ms": round(queue_wait_ms, 3),
        "exec_ms": round(exec_ms, 3),
        "elapsed_ms": round(total_ms, 3),
        "hop_trace": hop_trace,
        "routed_via": routed_via,
        "time_domain": "wall_clock_measurement",
    }


def forward_to_cloud(payload: dict, hop_trace: list[str], arrived_at: float) -> dict:
    """将任务转发至云服务器执行并汇总往返耗时。"""
    with STATS_LOCK:
        STATE["offloaded_to_cloud"] += 1

    if SIMULATED_BACKHAUL_MS > 0.0:
        time.sleep(SIMULATED_BACKHAUL_MS / 1000.0)

    fwd_payload = dict(payload)
    fwd_payload["hop_trace"] = hop_trace
    fwd_payload["routed_via"] = "edge_to_cloud"
    cloud_resp = post_json(f"http://{CLOUD_ENDPOINT}/execute", fwd_payload, timeout_s=30.0)
    total_ms = (time.perf_counter() - arrived_at) * 1000.0
    cloud_resp["origin_edge"] = payload.get("origin_edge", NODE_ID)
    cloud_resp["routed_via"] = "edge_to_cloud"
    cloud_resp["elapsed_ms"] = round(total_ms, 3)
    return cloud_resp


def forward_to_peer(payload: dict, next_edge: str, remaining_path: list[str], hop_trace: list[str], arrived_at: float) -> dict:
    """按跨基站中继路径将任务转发至下一个边缘节点。"""
    endpoint = PEER_ENDPOINTS.get(next_edge)
    if not endpoint:
        raise ValueError(f"Unknown peer edge ID: {next_edge}")

    with STATS_LOCK:
        STATE["relayed_to_peer"] += 1

    if SIMULATED_BACKHAUL_MS > 0.0:
        time.sleep(SIMULATED_BACKHAUL_MS / 1000.0)

    fwd_payload = dict(payload)
    fwd_payload["relay_path"] = remaining_path
    fwd_payload["hop_trace"] = hop_trace
    fwd_payload["origin_edge"] = payload.get("origin_edge", NODE_ID)
    fwd_payload["routed_via"] = "edge_handover_relay"
    peer_resp = post_json(f"http://{endpoint}/execute", fwd_payload, timeout_s=30.0)
    total_ms = (time.perf_counter() - arrived_at) * 1000.0
    peer_resp["origin_edge"] = fwd_payload["origin_edge"]
    peer_resp["routed_via"] = "edge_handover_relay"
    peer_resp["elapsed_ms"] = round(total_ms, 3)
    return peer_resp


class EdgeHandler(BaseHTTPRequestHandler):
    """边缘服务器 HTTP 请求处理器。"""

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
                "role": "edge",
                "time_domain": "wall_clock_measurement",
            })
            return

        if self.path == "/status":
            self._send_json(200, snapshot_status())
            return

        self._send_json(404, {"error": f"Unknown GET path: {self.path}"})

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", 0))
        raw_body = self.rfile.read(length) if length > 0 else b"{}"
        try:
            payload = json.loads(raw_body.decode("utf-8") or "{}")
        except json.JSONDecodeError as exc:
            self._send_json(400, {"error": f"Invalid JSON: {exc}"})
            return

        # 保留对旧版根路径 POST / 的向后兼容
        if self.path == "/":
            t0 = time.perf_counter()
            values = [float(v) for v in payload.get("values", [])]
            res = {"sum": sum(values), "sum_sq": sum(v * v for v in values)}
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self._send_json(200, {
                "node_id": NODE_ID,
                "result": res,
                "elapsed_ms": round(elapsed_ms, 3),
                "time_domain": "wall_clock_measurement",
            })
            return

        if self.path != "/execute":
            self._send_json(404, {"error": f"Unknown POST path: {self.path}"})
            return

        arrived_at = time.perf_counter()
        route_mode = str(payload.get("route_mode", "auto"))
        hop_trace = list(payload.get("hop_trace", []))
        hop_trace.append(NODE_ID)

        # 1) 跨边缘切换中继路由
        if route_mode == "relay":
            relay_path = list(payload.get("relay_path") or [])
            target_edge = payload.get("target_edge")
            if not relay_path and target_edge and target_edge != NODE_ID:
                relay_path = [str(target_edge)]
            if relay_path:
                next_edge = str(relay_path[0])
                try:
                    out = forward_to_peer(payload, next_edge, relay_path[1:], hop_trace, arrived_at)
                    self._send_json(200, out)
                except (ValueError, urllib.error.URLError, TimeoutError, OSError) as exc:
                    self._send_json(502, {"error": f"Relay failed from {NODE_ID} to {next_edge}: {exc}"})
                return

        # 2) 强制云端卸载
        if route_mode == "cloud":
            if not CLOUD_ENDPOINT:
                self._send_json(503, {"error": f"Cloud endpoint not configured on {NODE_ID}"})
                return
            try:
                out = forward_to_cloud(payload, hop_trace, arrived_at)
                self._send_json(200, out)
            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                self._send_json(502, {"error": f"Cloud offload failed from {NODE_ID}: {exc}"})
            return

        # 3) 自动均衡模式（原子检查在途数决定留在本边缘还是溢出到云端）
        use_cloud = False
        with STATS_LOCK:
            if route_mode == "auto" and CLOUD_ENDPOINT and STATE["in_flight"] >= OVERLOAD_QUEUE_LIMIT:
                use_cloud = True
            else:
                STATE["in_flight"] += 1

        if use_cloud:
            try:
                out = forward_to_cloud(payload, hop_trace, arrived_at)
                self._send_json(200, out)
            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                self._send_json(502, {"error": f"Auto cloud fallback failed from {NODE_ID}: {exc}"})
            return

        # 4) 在本边缘节点执行（含 local_edge 与接力终点落盘执行）
        routed_via = str(payload.get("routed_via") or "local_edge")
        out = execute_locally(payload, hop_trace, routed_via, arrived_at)
        self._send_json(200, out)

    def log_message(self, fmt: str, *args) -> None:
        pass


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", PORT), EdgeHandler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        EXECUTOR.shutdown(wait=False)
