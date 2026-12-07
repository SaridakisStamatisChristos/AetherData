import argparse
import json
import sys
from .foundation import doctor, capabilities

def main(argv=None):
    parser = argparse.ArgumentParser(prog="aetherdata")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("doctor", "capabilities"):
        sub.add_parser(name).add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    try:
        result = doctor() if args.command == "doctor" else capabilities()
        print(json.dumps(result, ensure_ascii=True, allow_nan=False, sort_keys=True))
        return 0
    except (ValueError, RuntimeError) as exc:
        print(json.dumps({"status": "invalid_input", "message": str(exc)}), file=sys.stderr)
        return 2

if __name__ == "__main__":
    raise SystemExit(main())
