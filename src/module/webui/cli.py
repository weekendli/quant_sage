"""Loopback-only command line entry for the QuantSage Research Web UI."""

from __future__ import annotations

import argparse
import ipaddress
from pathlib import Path

import uvicorn

from .app import create_app

LOOPBACK_HOSTS = {"127.0.0.1", "::1", "localhost"}
DEFAULT_LAN_HOSTS = {"192.168.1.102", "192.168.1.33", "192.168.1.31", "brighton"}


def _resolved_path(value: str) -> Path:
    path = Path(value).expanduser().resolve()
    if not path.is_absolute():
        raise argparse.ArgumentTypeError("path must resolve to an absolute path")
    return path


def _port(value: str) -> int:
    try:
        port = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("port must be an integer") from exc
    if not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError("port must be from 1 through 65535")
    return port


def _bind_host(value: str) -> str:
    if value in {"localhost", "brighton"}:
        return value
    try:
        ipaddress.ip_address(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("host must be a literal IP address or localhost") from exc
    return value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="quantsage-webui",
        description="Read-only QuantSage research browser through the local owner socket.",
    )
    parser.add_argument(
        "--database",
        required=True,
        type=_resolved_path,
        help="absolute research registry path (never opened by the Web process)",
    )
    parser.add_argument(
        "--socket",
        type=_resolved_path,
        help="owner Unix socket path; derived by the owner when omitted",
    )
    parser.add_argument("--host", type=_bind_host, default="127.0.0.1")
    parser.add_argument("--port", type=_port, default=8765)
    parser.add_argument(
        "--allow-lan",
        action="store_true",
        help="allow explicit LAN publishing and non-loopback bind addresses",
    )
    parser.add_argument(
        "--trusted-host",
        action="append",
        type=_bind_host,
        default=[],
        metavar="HOST",
        help="additional Host allowlist entry for LAN publishing (repeatable)",
    )
    parser.add_argument(
        "--log-level", choices=("critical", "error", "warning", "info", "debug"), default="info"
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    address = None if args.host in {"localhost", "brighton"} else ipaddress.ip_address(args.host)
    loopback_bind = args.host == "localhost" or (address is not None and address.is_loopback)
    if not args.allow_lan and not loopback_bind:
        parser.error("non-loopback host requires --allow-lan")
    if args.allow_lan and address is not None and address.is_unspecified and not args.trusted_host:
        parser.error("wildcard bind requires at least one --trusted-host")

    allowed_hosts = None
    if args.allow_lan:
        trusted = {
            *(DEFAULT_LAN_HOSTS if address is not None and address.is_unspecified else ()),
            *(args.trusted_host),
        }
        if address is not None and not address.is_loopback and not address.is_unspecified:
            trusted.add(str(address))
        allowed_hosts = ["127.0.0.1", "localhost", "[::1]", *sorted(trusted)]

    app = create_app(
        database=args.database,
        socket_path=args.socket,
        allowed_hosts=allowed_hosts,
    )
    uvicorn.run(app, host=args.host, port=args.port, log_level=args.log_level)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
