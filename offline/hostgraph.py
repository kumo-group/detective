
#!/usr/bin/env python3
"""Manage seed definitions and resolve them against Common Crawl host vertices."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

import duckdb


DEFAULT_DB = Path("analysis.db")
DEFAULT_SEEDS = Path("seeds")
DEFAULT_VERTICES = Path("data/vertices.parquet")

SCOPES = {"host", "subdomains", "domain"}


class HostGraphError(Exception):
    pass


@dataclass(frozen=True)
class Seed:
    seed_id: str
    name: str
    url: str
    host: str
    rev_host: str
    scope: str
    dataset: str
    category: str
    source_file: str


def reverse_host(host: str) -> str:
    return ".".join(reversed(host.split(".")))


def normalize_url(value: str) -> tuple[str, str, str]:
    """Return canonical URL, hostname and Common Crawl reverse-host."""

    if not isinstance(value, str) or not value.strip():
        raise HostGraphError("URL must be a non-empty string")

    value = value.strip()

    try:
        parsed = urlsplit(value)
    except ValueError as exc:
        raise HostGraphError(f"Invalid URL: {value}: {exc}") from exc

    scheme = parsed.scheme.lower()

    if scheme not in ("http", "https"):
        raise HostGraphError(
            f"Unsupported URL scheme: {scheme or '(missing)'}"
        )

    if not parsed.hostname:
        raise HostGraphError(f"URL has no hostname: {value}")

    if parsed.username or parsed.password:
        raise HostGraphError("URLs containing credentials are not allowed")

    try:
        host = parsed.hostname.encode("idna").decode("ascii").lower()
        port = parsed.port
    except (UnicodeError, ValueError) as exc:
        raise HostGraphError(f"Invalid hostname or port: {value}") from exc

    host = host.rstrip(".")

    if not host or len(host) > 253:
        raise HostGraphError(f"Invalid hostname: {value}")

    labels = host.split(".")
    if any(not label or len(label) > 63 for label in labels):
        raise HostGraphError(f"Invalid hostname: {value}")

    netloc = host

    if port is not None:
        if not (0 < port <= 65535):
            raise HostGraphError(f"Invalid port: {value}")

        if not (
            (scheme == "http" and port == 80)
            or (scheme == "https" and port == 443)
        ):
            netloc = f"{host}:{port}"

    path = parsed.path or "/"

    canonical = f"{scheme}://{netloc}{path}"

    if parsed.query:
        canonical += f"?{parsed.query}"

    return canonical, host, reverse_host(host)


def load_seeds(directory: Path) -> list[Seed]:
    if not directory.is_dir():
        raise HostGraphError(f"Seeds directory does not exist: {directory}")

    files = sorted(directory.glob("*.json"))

    if not files:
        raise HostGraphError(f"No JSON seed files found in {directory}")

    result: list[Seed] = []
    seen_ids: dict[str, str] = {}

    for path in files:
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise HostGraphError(f"{path}: {exc}") from exc

        if not isinstance(document, dict):
            raise HostGraphError(f"{path}: root must be a JSON object")

        if document.get("schema_version") != 1:
            raise HostGraphError(
                f"{path}: unsupported schema_version "
                f"{document.get('schema_version')!r}"
            )

        dataset = document.get("dataset")
        category = document.get("category")
        seeds = document.get("seeds")

        if not isinstance(dataset, str) or not dataset.strip():
            raise HostGraphError(f"{path}: dataset must be a string")

        if not isinstance(category, str) or not category.strip():
            raise HostGraphError(f"{path}: category must be a string")

        if not isinstance(seeds, list):
            raise HostGraphError(f"{path}: seeds must be an array")

        for index, item in enumerate(seeds):
            location = f"{path}: seeds[{index}]"

            if not isinstance(item, dict):
                raise HostGraphError(f"{location}: must be an object")

            seed_id = item.get("id")
            name = item.get("name", seed_id)
            url = item.get("url")
            scope = item.get("scope")

            if not isinstance(seed_id, str) or not seed_id.strip():
                raise HostGraphError(f"{location}: invalid id")

            seed_id = seed_id.strip()

            if seed_id in seen_ids:
                raise HostGraphError(
                    f"Duplicate seed ID {seed_id!r}: "
                    f"{seen_ids[seed_id]} and {path}"
                )

            seen_ids[seed_id] = str(path)

            if not isinstance(name, str) or not name.strip():
                raise HostGraphError(f"{location}: invalid name")

            if not isinstance(scope, str) or scope not in SCOPES:
                raise HostGraphError(
                    f"{location}: scope must be one of "
                    f"{sorted(SCOPES)}"
                )

            canonical, host, rev_host = normalize_url(url)

            result.append(
                Seed(
                    seed_id=seed_id,
                    name=name.strip(),
                    url=canonical,
                    host=host,
                    rev_host=rev_host,
                    scope=scope,
                    dataset=dataset.strip(),
                    category=category.strip(),
                    source_file=path.name,
                )
            )

    return result


def connect(db_path: Path):
    db_path.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(db_path))


def initialize_schema(con) -> None:
    con.execute("""
        CREATE TABLE IF NOT EXISTS seeds (
            seed_id VARCHAR PRIMARY KEY,
            name VARCHAR NOT NULL,
            url VARCHAR NOT NULL,
            host VARCHAR NOT NULL,
            rev_host VARCHAR NOT NULL,
            scope VARCHAR NOT NULL,
            dataset VARCHAR NOT NULL,
            category VARCHAR NOT NULL,
            source_file VARCHAR NOT NULL
        )
    """)

    con.execute("""
        CREATE TABLE IF NOT EXISTS seed_hosts (
            seed_id VARCHAR NOT NULL,
            host_id UBIGINT NOT NULL,
            host VARCHAR NOT NULL,
            rev_host VARCHAR NOT NULL,
            PRIMARY KEY (seed_id, host_id)
        )
    """)


def validate_vertices(vertices: Path) -> None:
    if not vertices.is_file():
        raise HostGraphError(
            f"Vertices Parquet does not exist: {vertices}"
        )


def validate_command(args) -> None:
    seeds = load_seeds(args.seeds_dir)

    print(f"Seed files: {len(list(args.seeds_dir.glob('*.json')))}")
    print(f"Seeds:      {len(seeds)}")

    for seed in seeds:
        print(
            f"  {seed.seed_id:24} "
            f"{seed.host:35} "
            f"{seed.scope}"
        )

    if args.vertices:
        validate_vertices(args.vertices)
        print(f"Vertices:   {args.vertices}")


def import_command(args) -> None:
    seeds = load_seeds(args.seeds_dir)
    validate_vertices(args.vertices)

    con = connect(args.db)

    try:
        con.execute("BEGIN TRANSACTION")

        initialize_schema(con)

        # Build a temporary staging table.
        con.execute("""
            CREATE OR REPLACE TEMP TABLE seed_stage (
                seed_id VARCHAR,
                name VARCHAR,
                url VARCHAR,
                host VARCHAR,
                rev_host VARCHAR,
                scope VARCHAR,
                dataset VARCHAR,
                category VARCHAR,
                source_file VARCHAR
            )
        """)

        con.executemany(
            """
            INSERT INTO seed_stage VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            """,
            [
                (
                    s.seed_id,
                    s.name,
                    s.url,
                    s.host,
                    s.rev_host,
                    s.scope,
                    s.dataset,
                    s.category,
                    s.source_file,
                )
                for s in seeds
            ],
        )

        # Resolve Seed hosts against Common Crawl vertices.
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE matched_stage AS
            SELECT
                s.seed_id,
                v.id AS host_id,
                s.host,
                v.rev_host
            FROM seed_stage AS s
            JOIN read_parquet(?) AS v
              ON CASE
                    WHEN s.scope = 'host'
                        THEN v.rev_host = s.rev_host

                    WHEN s.scope = 'subdomains'
                        THEN starts_with(
                            v.rev_host,
                            s.rev_host || '.'
                        )

                    WHEN s.scope = 'domain'
                        THEN (
                            v.rev_host = s.rev_host
                            OR starts_with(
                                v.rev_host,
                                s.rev_host || '.'
                            )
                        )

                    ELSE FALSE
                 END
            """,
            [str(args.vertices)],
        )

        seed_count = con.execute(
            "SELECT COUNT(*) FROM seed_stage"
        ).fetchone()[0]

        matched_count = con.execute(
            "SELECT COUNT(*) FROM matched_stage"
        ).fetchone()[0]

        unmatched = con.execute(
            """
            SELECT s.seed_id, s.host, s.scope
            FROM seed_stage AS s
            LEFT JOIN matched_stage AS m
              ON s.seed_id = m.seed_id
            WHERE m.seed_id IS NULL
            ORDER BY s.seed_id
            """
        ).fetchall()

        # Full synchronization. Both tables are replaced atomically.
        con.execute("DELETE FROM seed_hosts")
        con.execute("DELETE FROM seeds")

        con.execute("""
            INSERT INTO seeds
            SELECT * FROM seed_stage
        """)

        con.execute("""
            INSERT INTO seed_hosts
            SELECT * FROM matched_stage
        """)

        con.execute("COMMIT")

        print(f"Seeds imported: {seed_count}")
        print(f"Matched hosts:  {matched_count}")

        if unmatched:
            print(f"Unmatched seeds: {len(unmatched)}")

            for seed_id, host, scope in unmatched:
                print(f"  {seed_id}: {host} ({scope})")

    except Exception:
        con.execute("ROLLBACK")
        raise

    finally:
        con.close()


def list_command(args) -> None:
    con = connect(args.db)

    try:
        rows = con.execute("""
            SELECT
                s.seed_id,
                s.name,
                s.host,
                s.scope,
                COUNT(h.host_id) AS host_count
            FROM seeds AS s
            LEFT JOIN seed_hosts AS h
              ON s.seed_id = h.seed_id
            GROUP BY
                s.seed_id,
                s.name,
                s.host,
                s.scope
            ORDER BY s.seed_id
        """).fetchall()

        print(
            f"{'SEED ID':24} "
            f"{'HOST':35} "
            f"{'SCOPE':12} "
            f"{'HOSTS':>10}  NAME"
        )

        for seed_id, name, host, scope, count in rows:
            print(
                f"{seed_id:24} "
                f"{host:35} "
                f"{scope:12} "
                f"{count:10}  {name}"
            )

    finally:
        con.close()


def inspect_command(args) -> None:
    con = connect(args.db)

    try:
        seed = con.execute(
            """
            SELECT *
            FROM seeds
            WHERE seed_id = ?
            """,
            [args.seed_id],
        ).fetchone()

        if seed is None:
            raise HostGraphError(
                f"Seed not found: {args.seed_id}"
            )

        print("Seed:")
        for column, value in zip(
            [d[0] for d in con.description],
            seed,
        ):
            print(f"  {column}: {value}")

        rows = con.execute(
            """
            SELECT host_id, host, rev_host
            FROM seed_hosts
            WHERE seed_id = ?
            ORDER BY host
            """,
            [args.seed_id],
        ).fetchall()

        print(f"\nMatched hosts: {len(rows)}")

        for host_id, host, rev_host in rows:
            print(f"  {host_id:16} {host:35} {rev_host}")

    finally:
        con.close()


def build_parser():
    parser = argparse.ArgumentParser(
        description="Common Crawl Host Graph Seed Manager"
    )

    parser.add_argument(
        "--db",
        type=Path,
        default=DEFAULT_DB,
        help="DuckDB database path",
    )

    parser.add_argument(
        "--seeds-dir",
        type=Path,
        default=DEFAULT_SEEDS,
        help="Seed JSON directory",
    )

    parser.add_argument(
        "--vertices",
        type=Path,
        default=DEFAULT_VERTICES,
        help="Host vertices Parquet",
    )

    subparsers = parser.add_subparsers(
        dest="command",
        required=True,
    )

    validate = subparsers.add_parser(
        "validate",
        help="Validate seed JSON files",
    )
    validate.set_defaults(func=validate_command)

    imp = subparsers.add_parser(
        "import",
        help="Import and synchronize seeds",
    )
    imp.set_defaults(func=import_command)

    ls = subparsers.add_parser(
        "list",
        help="List imported seeds",
    )
    ls.set_defaults(func=list_command)

    inspect = subparsers.add_parser(
        "inspect",
        help="Inspect a seed and its matched hosts",
    )
    inspect.add_argument("seed_id")
    inspect.set_defaults(func=inspect_command)

    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()

    try:
        args.func(args)
        return 0

    except (HostGraphError, duckdb.Error, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())

