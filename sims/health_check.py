import argparse
import socket
import sys
import requests

def check_tcp(host: str, port: int, timeout: float = 2.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False

def check_metrics(metrics_url: str) -> tuple[bool, str]:
    try:
        resp = requests.get(metrics_url, timeout=2.0)
        resp.raise_for_status()
        for line in resp.text.splitlines():
            if line.startswith("algo_dispatcher_dropped_events_total ") and float(line.split()[1]) > 0:
                return False, f"Dropped events detected: {line}"
            if line.startswith("algo_kafka_delivery_failures_total ") and float(line.split()[1]) > 0:
                return False, f"Kafka failures detected: {line}"
        return True, "Prometheus metrics healthy (0 drops, 0 Kafka failures)"
    except Exception as exc:
        return False, f"Metrics endpoint unreachable: {exc}"

def main() -> None:
    parser = argparse.ArgumentParser(description="Post-deployment readiness & health probe")
    parser.add_argument("--fix-host", default="127.0.0.1")
    parser.add_argument("--fix-port", type=int, default=5001)
    parser.add_argument("--metrics-url", default="http://127.0.0.1:9100/metrics
.1:9100/metrics")
    args = parser.parse_args()

    if not check_tcp(args.fix_host, args.fix_port):
        print(f"ROLLBACK TRIGGER: FIX TCP port {args.fix_host}:{args.fix_port} unreachable", file=sys.stderr)
        sys.exit(1)

    ok, detail = check_metrics(args.metrics_url)
    if not ok:
        print(f"ROLLBACK TRIGGER: {detail}", file=sys.stderr)
        sys.exit(1)

    print(f"READY: FIX TCP :{args.fix_port} accepting connections | {detail}")

if __name__ == "__main__":
    main()
