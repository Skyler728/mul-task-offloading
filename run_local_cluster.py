"""跨平台（Windows / Linux / Google Colab）1 云 + 3 边缘多进程启动与测试器。

功能：
1. 在同一宿主环境（如 Colab 或无 Docker 权限的本地终端）用独立操作系统进程启动：
   - 1 个云服务器（CLOUD-0，默认端口 18000）
   - 3 个轨旁边缘服务器（ES00/ES01/ES02，默认端口 18081/18082/18083）
2. 轮询全部 4 个节点的 /health 接口就绪后，运行列车端 5 项全链路实测验收（train_node/app.py）。
3. 退出时在 finally 中可靠回收全部 4 个服务子进程，不留孤儿进程。
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import urllib.error
import urllib.request

HERE = Path(__file__).resolve().parent


def wait_healthy(url: str, timeout_s: float = 10.0) -> None:
    """轮询等待指定节点 /health 返回 status=ok。"""
    deadline = time.monotonic() + timeout_s
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=1.0) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                if data.get("status") == "ok":
                    return
        except (urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError) as exc:
            last_err = exc
        time.sleep(0.15)
    raise RuntimeError(f"Node health check timeout for {url}: {last_err}")


def terminate_procs(procs: list[subprocess.Popen]) -> None:
    """优雅终止并清理全部集群子进程。"""
    for p in procs:
        if p.poll() is None:
            p.terminate()
    for p in procs:
        try:
            p.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=2.0)


def start_cluster(
    cloud_port: int,
    edge_ports: list[int],
    overload_limit: int,
    backhaul_ms: float,
    cloud_workers: int,
    edge_workers: int,
) -> tuple[list[subprocess.Popen], str, str]:
    """启动 1 个云服务器与 3 个边缘服务器进程并返回进程句柄与端点串。"""
    cloud_ep = f"127.0.0.1:{cloud_port}"
    edge_pairs = [f"ES{i:02d}=127.0.0.1:{p}" for i, p in enumerate(edge_ports)]
    edge_str = ",".join(edge_pairs)

    procs: list[subprocess.Popen] = []
    try:
        # 启动云服务器进程
        cloud_env = os.environ.copy()
        cloud_env.update({
            "NODE_ID": "CLOUD-0",
            "PORT": str(cloud_port),
            "MAX_WORKERS": str(cloud_workers),
            "CPU_GHZ": "100.0",
            "EDGE_ENDPOINTS": edge_str,
        })
        procs.append(subprocess.Popen(
            [sys.executable, str(HERE / "cloud_server" / "app.py")],
            env=cloud_env,
        ))

        # 启动 3 个边缘服务器进程
        for i, port in enumerate(edge_ports):
            eid = f"ES{i:02d}"
            edge_env = os.environ.copy()
            edge_env.update({
                "NODE_ID": eid,
                "PORT": str(port),
                "CPU_GHZ": "20.0",
                "MAX_WORKERS": str(edge_workers),
                "OVERLOAD_QUEUE_LIMIT": str(overload_limit),
                "CLOUD_ENDPOINT": cloud_ep,
                "PEER_ENDPOINTS": edge_str,
                "SIMULATED_BACKHAUL_MS": str(backhaul_ms),
            })
            procs.append(subprocess.Popen(
                [sys.executable, str(HERE / "edge_node" / "app.py")],
                env=edge_env,
            ))

        # 等待 4 个节点全部健康就绪
        wait_healthy(f"http://{cloud_ep}/health", timeout_s=10.0)
        for port in edge_ports:
            wait_healthy(f"http://127.0.0.1:{port}/health", timeout_s=10.0)
        return procs, cloud_ep, edge_str
    except Exception:
        terminate_procs(procs)
        raise


def main() -> int:
    parser = argparse.ArgumentParser(description="1 云 + 3 边缘多进程集群启动与验收器")
    parser.add_argument("--base-port", type=int, default=18000, help="云端口，边缘依次为 base+81..+83")
    parser.add_argument("--overload-limit", type=int, default=2, help="边缘并发过载触发云协同阈值")
    parser.add_argument("--backhaul-ms", type=float, default=0.0, help="人工回传/跨边转发延迟模拟（ms）")
    parser.add_argument("--cloud-workers", type=int, default=4, help="云端线程池并发数")
    parser.add_argument("--edge-workers", type=int, default=2, help="单边缘线程池并发数")
    parser.add_argument("--burst", type=int, default=12, help="过载测试并发突发任务数")
    parser.add_argument("--work-iters", type=int, default=800_000, help="压测计算循环次数")
    parser.add_argument("--out", default="", help="保存 JSON 验收报告路径")
    parser.add_argument("--serve-only", action="store_true", help="仅驻留服务直到 Ctrl+C")
    args = parser.parse_args()

    cloud_port = args.base_port
    edge_ports = [args.base_port + 81, args.base_port + 82, args.base_port + 83]
    procs, cloud_ep, edge_str = start_cluster(
        cloud_port=cloud_port,
        edge_ports=edge_ports,
        overload_limit=args.overload_limit,
        backhaul_ms=args.backhaul_ms,
        cloud_workers=args.cloud_workers,
        edge_workers=args.edge_workers,
    )
    print(f"集群已启动：CLOUD-0={cloud_ep} | EDGES={edge_str}", flush=True)

    try:
        if args.serve_only:
            print("处于 --serve-only 驻留模式，按 Ctrl+C 停止全部节点。", flush=True)
            while all(p.poll() is None for p in procs):
                time.sleep(0.5)
            return 1

        cmd = [
            sys.executable,
            str(HERE / "train_node" / "app.py"),
            "--cloud", cloud_ep,
            "--edges", edge_str,
            "--burst", str(args.burst),
            "--work-iters", str(args.work_iters),
        ]
        if args.out:
            cmd.extend(["--out", args.out])
        res = subprocess.run(cmd, check=False)
        return int(res.returncode)
    except KeyboardInterrupt:
        return 130
    finally:
        terminate_procs(procs)
        print("已清理全部 1 云 + 3 边缘服务进程。", flush=True)


if __name__ == "__main__":
    raise SystemExit(main())
