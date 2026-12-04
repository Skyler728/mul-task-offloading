"""列车端测试客户端（T1）：对 1 云服务器 + 3 边缘服务器集群做全链路实测验收。

覆盖 5 项端到端验证：
1. 集群健康检查：核验 CLOUD-0 与 ES00/ES01/ES02 在线状态及 /cluster/status 聚合视图。
2. 三边缘直连执行：向 ES00/ES01/ES02 分别下发本地任务，校验结果与实测时间域。
3. 跨边缘切换中继：从 ES00 发起经 ES01 到 ES02 的三跳切换接力（ES00->ES01->ES02）。
4. 边缘过载云端回退：向 ES00 并发打入 burst 个任务，验证同时触发本地边缘与云端接管。
5. 三边缘混合并发压测：24 并发混合分发，统计 p50/p95/平均时延及各路由占比。
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
from pathlib import Path
import statistics
import urllib.request

NODE_ID = os.environ.get("NODE_ID", "T1")
DEFAULT_CLOUD = os.environ.get("CLOUD_ENDPOINT", "cloud-server:8000")
DEFAULT_EDGES = os.environ.get(
    "EDGE_ENDPOINTS",
    "ES00=edge-1:8080,ES01=edge-2:8080,ES02=edge-3:8080",
)


def parse_endpoints(raw: str) -> dict[str, str]:
    """解析逗号分隔的端点映射（支持 'ES00=host:port'）。"""
    mapping: dict[str, str] = {}
    for idx, item in enumerate(x.strip() for x in raw.split(",") if x.strip()):
        if "=" in item:
            k, v = item.split("=", 1)
            mapping[k.strip()] = v.strip()
        else:
            mapping[f"ES{idx:02d}"] = item
    return mapping


def get_json(url: str, timeout_s: float = 10.0) -> dict:
    """发送 GET 请求并读取 JSON。"""
    with urllib.request.urlopen(url, timeout=timeout_s) as resp:
        return json.loads(resp.read().decode("utf-8"))


def post_json(url: str, payload: dict, timeout_s: float = 30.0) -> dict:
    """发送 POST 请求并读取 JSON。"""
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/json; charset=utf-8"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout_s) as resp:
        return json.loads(resp.read().decode("utf-8"))


def expected_checksum(values: list[float], work_iters: int) -> float:
    """客户端独立重算期望校验值，确保远端算子真算了且无数据损坏。"""
    base_sum = sum(float(v) for v in values)
    acc = 0.0
    seed_val = (base_sum % 97.0) + 1.0
    for i in range(1, int(work_iters) + 1):
        acc += math.sin((i + seed_val) * 1e-4) * math.cos(i * 5e-5)
    return round(acc, 8)


def percentile(sorted_vals: list[float], pct: float) -> float:
    """线性插值分位点计算（仅依赖标准库）。"""
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    k = (len(sorted_vals) - 1) * (pct / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return sorted_vals[int(k)]
    return sorted_vals[f] + (sorted_vals[c] - sorted_vals[f]) * (k - f)


def verify_response(resp: dict, values: list[float], work_iters: int | None = None) -> bool:
    """校验返回结果数值正确性与时间域标签。"""
    if resp.get("time_domain") != "wall_clock_measurement":
        return False
    res = resp.get("result") or {}
    exp_sum = sum(float(v) for v in values)
    exp_sq = sum(float(v) * float(v) for v in values)
    if abs(float(res.get("sum", -1)) - exp_sum) > 1e-6:
        return False
    if abs(float(res.get("sum_sq", -1)) - exp_sq) > 1e-6:
        return False
    if work_iters is not None:
        exp_chk = expected_checksum(values, work_iters)
        if abs(float(res.get("checksum", -999)) - exp_chk) > 1e-6:
            return False
    return True


def run_suite(cloud_ep: str, edge_eps: dict[str, str], burst: int, work_iters: int) -> dict:
    """执行 5 项集群端到端测试并返回完整结构化报告。"""
    edge_ids = list(edge_eps.keys())
    checks: list[dict] = []

    # 1. 集群健康检查与全局视图确认
    cloud_health = get_json(f"http://{cloud_ep}/health")
    edge_healths = {eid: get_json(f"http://{ep}/health") for eid, ep in edge_eps.items()}
    cluster_before = get_json(f"http://{cloud_ep}/cluster/status")
    ok1 = (
        cloud_health.get("status") == "ok"
        and all(h.get("status") == "ok" for h in edge_healths.values())
        and cluster_before.get("online_edges") == len(edge_eps)
    )
    checks.append({
        "name": "1 集群健康与云边拓扑发现",
        "passed": ok1,
        "detail": f"cloud={cloud_health.get('node_id')}, online_edges={cluster_before.get('online_edges')}/{len(edge_eps)}",
    })

    # 2. 三个边缘节点分别直连执行
    vals = [1.0, 2.0, 3.0, 4.0, 5.0]
    direct_resps = {}
    ok2 = True
    for eid, ep in edge_eps.items():
        r_stats = post_json(
            f"http://{ep}/execute",
            {"task_id": f"direct_stats_{eid}", "op": "stats", "values": vals, "route_mode": "local_edge"},
        )
        r_comp = post_json(
            f"http://{ep}/execute",
            {
                "task_id": f"direct_comp_{eid}",
                "op": "compute",
                "values": vals,
                "work_iters": 40_000,
                "route_mode": "local_edge",
            },
        )
        good = (
            verify_response(r_stats, vals)
            and verify_response(r_comp, vals, 40_000)
            and r_stats.get("handled_by") == eid
            and r_comp.get("handled_by") == eid
            and r_comp.get("routed_via") == "local_edge"
        )
        ok2 &= good
        direct_resps[eid] = r_comp["elapsed_ms"]
    checks.append({
        "name": "2 三边缘直连确定性计算",
        "passed": bool(ok2),
        "detail": f"elapsed_ms={direct_resps}",
    })

    # 3. 跨边缘切换多跳中继（ES00 -> ES01 -> ES02）
    relay_target_path = edge_ids[1:]
    relay_resp = post_json(
        f"http://{edge_eps[edge_ids[0]]}/execute",
        {
            "task_id": "handover_relay_1",
            "op": "compute",
            "values": vals,
            "work_iters": 40_000,
            "route_mode": "relay",
            "relay_path": relay_target_path,
        },
    )
    ok3 = (
        verify_response(relay_resp, vals, 40_000)
        and relay_resp.get("hop_trace") == edge_ids
        and relay_resp.get("handled_by") == edge_ids[-1]
        and relay_resp.get("routed_via") == "edge_handover_relay"
    )
    checks.append({
        "name": "3 跨边缘切换中继链路",
        "passed": bool(ok3),
        "detail": f"hop_trace={relay_resp.get('hop_trace')}, elapsed_ms={relay_resp.get('elapsed_ms')}",
    })

    # 4. 单边缘过载触发云端协同卸载（burst 并发打满 ES00）
    primary_ep = edge_eps[edge_ids[0]]

    def _fire_overload(idx: int) -> dict:
        return post_json(
            f"http://{primary_ep}/execute",
            {
                "task_id": f"burst_{idx}",
                "op": "compute",
                "values": vals,
                "work_iters": work_iters,
                "route_mode": "auto",
            },
        )

    with ThreadPoolExecutor(max_workers=burst) as pool:
        burst_resps = list(pool.map(_fire_overload, range(burst)))

    all_valid = all(verify_response(r, vals, work_iters) for r in burst_resps)
    n_local = sum(1 for r in burst_resps if r.get("routed_via") == "local_edge")
    n_cloud = sum(1 for r in burst_resps if r.get("routed_via") == "edge_to_cloud")
    ok4 = all_valid and n_local >= 1 and n_cloud >= 1
    checks.append({
        "name": "4 边缘过载触发云端协同卸载",
        "passed": bool(ok4),
        "detail": f"burst={burst}, valid={all_valid}, local_edge={n_local}, edge_to_cloud={n_cloud}",
    })

    # 5. 全集群 24 并发混合压测与实测时延汇总
    mix_specs = []
    for idx in range(24):
        src_eid = edge_ids[idx % len(edge_ids)]
        if idx % 6 == 5:
            next_eid = edge_ids[(idx + 1) % len(edge_ids)]
            req = {
                "task_id": f"mix_{idx}",
                "op": "compute",
                "values": vals,
                "work_iters": work_iters,
                "route_mode": "relay",
                "relay_path": [next_eid],
            }
        elif idx % 4 == 0:
            req = {
                "task_id": f"mix_{idx}",
                "op": "compute",
                "values": vals,
                "work_iters": work_iters,
                "route_mode": "local_edge",
            }
        else:
            req = {
                "task_id": f"mix_{idx}",
                "op": "compute",
                "values": vals,
                "work_iters": work_iters,
                "route_mode": "auto",
            }
        mix_specs.append((edge_eps[src_eid], req))

    with ThreadPoolExecutor(max_workers=12) as pool:
        mix_resps = list(pool.map(lambda item: post_json(f"http://{item[0]}/execute", item[1]), mix_specs))

    mix_valid = all(verify_response(r, vals, work_iters) for r in mix_resps)
    lats = sorted(float(r["elapsed_ms"]) for r in mix_resps)
    route_counts: dict[str, int] = {}
    for r in mix_resps:
        key = str(r.get("routed_via"))
        route_counts[key] = route_counts.get(key, 0) + 1

    cluster_after = get_json(f"http://{cloud_ep}/cluster/status")
    ok5 = mix_valid and len(mix_resps) == 24 and cluster_after.get("online_edges") == len(edge_eps)
    latency_summary = {
        "count": len(lats),
        "mean_ms": round(statistics.mean(lats), 3),
        "p50_ms": round(percentile(lats, 50), 3),
        "p95_ms": round(percentile(lats, 95), 3),
        "max_ms": round(max(lats), 3),
        "route_counts": route_counts,
        "time_domain": "wall_clock_measurement",
    }
    checks.append({
        "name": "5 全集群混合并发压测",
        "passed": bool(ok5),
        "detail": (
            f"24/24 valid={mix_valid}, mean={latency_summary['mean_ms']}ms, "
            f"p95={latency_summary['p95_ms']}ms, routes={route_counts}"
        ),
    })

    passed_count = sum(1 for c in checks if c["passed"])
    return {
        "train_id": NODE_ID,
        "time_domain": "wall_clock_measurement",
        "passed": passed_count,
        "total": len(checks),
        "checks": checks,
        "latency_summary": latency_summary,
        "cluster_status_after": cluster_after,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="列车端云边协同全链路验收脚本")
    parser.add_argument("--cloud", default=DEFAULT_CLOUD, help="云服务器地址 host:port")
    parser.add_argument("--edges", default=DEFAULT_EDGES, help="三边缘节点映射 ES00=h:p,ES01=h:p,ES02=h:p")
    parser.add_argument("--burst", type=int, default=12, help="过载测试并发突发任务数")
    parser.add_argument("--work-iters", type=int, default=800_000, help="单个计算任务浮点循环次数")
    parser.add_argument("--out", default="", help="可选：保存 JSON 验收报告路径")
    args = parser.parse_args()

    edge_eps = parse_endpoints(args.edges)
    report = run_suite(args.cloud, edge_eps, args.burst, args.work_iters)

    for c in report["checks"]:
        tag = "PASS" if c["passed"] else "FAIL"
        print(f"[{tag}] {c['name']} — {c['detail']}", flush=True)
    print(f"\n汇总：{report['passed']}/{report['total']} 通过 (time_domain={report['time_domain']})", flush=True)

    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"已写入验收报告：{out_path}", flush=True)

    return 0 if report["passed"] == report["total"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
