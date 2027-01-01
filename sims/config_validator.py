import argparse
import json
import sys

REQUIRED_SCHEMA = {
    "environment": str,
    "max_order_qty": int,
    "max_notional_usd": (int, float),
    "tick_size_usd": (int, float),
    "max_orders_per_sec": int,
    "max_price_deviation_bps": int,
    "trading_enabled": bool,
}


def validate_profile(path: str) -> dict:
    with open(path) as f:
        data = json.load(f)

    errors = []
    for key, expected_type in REQUIRED_SCHEMA.items():
        if key not in data:
            errors.append(f"Missing required key: {key}")
        elif not isinstance(data[key], expected_type):
            errors.append(
                f"Invalid type for {key}: expected {expected_type}, got {type(data[key])}"
            )

    if data.get("max_order_qty", 0) <= 0 or data.get("max_notional_usd", 0) <= 0:
        errors.append("Risk limits must be strictly positive")
    if data.get("tick_size_usd", 0) <= 0:
        errors.append("tick_size_usd must be > 0")
    if not (1 <= data.get("max_price_deviation_bps", 0) <= 2000):
        errors.append("max_price_deviation_bps must be between 1 and 2000 bps")

    if errors:
        raise ValueError(f"{path} failed validation:\n  - " + "\n  - ".join(errors))
    return data


def diff_profiles(dev: dict, prod: dict) -> None:
    print(f"Configuration Diff ({dev['environment']} -> {prod['environment']}):")
    for key in REQUIRED_SCHEMA:
        if dev[key] != prod[key]:
            print(f"  * {key}: {dev[key]} -> {prod[key]}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Validate & diff risk configuration profiles"
    )
    parser.add_argument("--dev", default="config/risk_dev.json")
    parser.add_argument("--prod", default="config/risk_prod.json")
    args = parser.parse_args()

    try:
        dev_cfg = validate_profile(args.dev)
        prod_cfg = validate_profile(args.prod)
        diff_profiles(dev_cfg, prod_cfg)
        print("PASS: All configuration schemas and safety bounds verified.")
    except Exception as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
