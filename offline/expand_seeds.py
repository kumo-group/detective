
#!/usr/bin/env python3
"""Merge seed JSON files and expand them using the Common Crawl Host Graph."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from urllib.parse import urlsplit

import duckdb


# ----------------------------------------------------------------------
# Host utilities
# ----------------------------------------------------------------------

def reverse_host(host: str) -> str:
    return ".".join(reversed(host.rstrip(".").lower().split(".")))


def normalize_url(url: str) -> tuple[str, str]:
    parsed = urlsplit(url.strip())

    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise ValueError(f"Invalid seed URL: {url!r}")

    host = parsed.hostname.encode("idna").decode("ascii").lower().rstrip(".")

    return host, f"{parsed.scheme}://{host}/"


def sql_path(path: Path) -> str:
    """Escape a filesystem path for DuckDB SQL."""
    return str(path.resolve()).replace("'", "''")


# ----------------------------------------------------------------------
# Seed loading
# ----------------------------------------------------------------------

def load_seeds(seed_dir: Path) -> tuple[str, list[dict]]:
    files = sorted(seed_dir.rglob("*.json"))

    excluded = {
        "merged-seeds.json",
        "expanded-seeds.json",
    }

    files = [p for p in files if p.name not in excluded]

    if not files:
        raise RuntimeError(f"No seed JSON files found in {seed_dir}")

    dataset = None
    seeds = []
    seen_ids = set()

    for path in files:
        data = json.loads(path.read_text(encoding="utf-8"))

        if data.get("schema_version") != 1:
            raise ValueError(f"Unsupported schema_version: {path}")

        current_dataset = data.get("dataset")

        if not current_dataset:
            raise ValueError(f"Missing dataset: {path}")

        if dataset is None:
            dataset = current_dataset
        elif dataset != current_dataset:
            raise ValueError(
                f"Dataset mismatch: {path}: {current_dataset!r}, "
                f"expected {dataset!r}"
            )

        category = data.get("category")

        if not category:
            raise ValueError(f"Missing category: {path}")

        records = data.get("seeds")

        if not isinstance(records, list):
            raise ValueError(f"Missing seeds array: {path}")

        for item in records:
            seed = dict(item)

            seed_id = seed.get("id")

            if not seed_id:
                raise ValueError(f"Seed without id: {path}")

            if seed_id in seen_ids:
                raise ValueError(f"Duplicate seed id: {seed_id}")

            if not seed.get("url"):
                raise ValueError(f"Seed without url: {seed_id}")

            host, normalized_url = normalize_url(seed["url"])

            scope = seed.get("scope", "host")

            if scope not in ("host", "subdomains", "domain"):
                raise ValueError(
                    f"Invalid scope {scope!r} in seed {seed_id}"
                )

            seed["url"] = normalized_url
            seed["host"] = host
            seed["rev_host"] = reverse_host(host)
            seed["scope"] = scope
            seed["category"] = seed.get("category") or category
            seed["source_file"] = str(path.relative_to(seed_dir))

            seen_ids.add(seed_id)
            seeds.append(seed)

    return dataset, seeds


# ----------------------------------------------------------------------
# JSON output
# ----------------------------------------------------------------------

def write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)

    tmp = path.with_suffix(path.suffix + ".tmp")

    tmp.write_text(
        json.dumps(data, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )

    tmp.replace(path)


# ----------------------------------------------------------------------
# Host Graph expansion
# ----------------------------------------------------------------------

def expand_hosts(
    data_dir: Path,
    seeds: list[dict],
    hops: int,
    memory_limit: str,
    threads: int,
    temp_dir: Path,
) -> list[dict]:

    vertices_path = data_dir / "vertices.parquet"
    edges_path = data_dir / "edges.parquet"

    if not vertices_path.is_file():
        raise FileNotFoundError(vertices_path)

    if not edges_path.is_file():
        raise FileNotFoundError(edges_path)

    temp_dir.mkdir(parents=True, exist_ok=True)

    # IMPORTANT:
    # The graph expansion only needs temporary tables.
    # Do not open an existing persistent DuckDB database.
    con = duckdb.connect(":memory:")

    try:
        con.execute(f"SET memory_limit = '{memory_limit}'")
        con.execute(f"SET threads = {threads}")
        con.execute(
            f"SET temp_directory = '{sql_path(temp_dir)}'"
        )

        # --------------------------------------------------------------
        # Seed input
        # --------------------------------------------------------------

        con.execute("""
            CREATE TEMP TABLE seed_input (
                seed_id VARCHAR,
                seed_name VARCHAR,
                seed_url VARCHAR,
                seed_host VARCHAR,
                rev_host VARCHAR,
                category VARCHAR,
                source_file VARCHAR,
                scope VARCHAR
            )
        """)

        con.executemany(
            "INSERT INTO seed_input VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (
                    s["id"],
                    s.get("name", s["id"]),
                    s["url"],
                    s["host"],
                    s["rev_host"],
                    s["category"],
                    s["source_file"],
                    s["scope"],
                )
                for s in seeds
            ],
        )

        # --------------------------------------------------------------
        # Host Graph parquet views
        # --------------------------------------------------------------

        print("Loading Host Graph...")

        con.execute(f"""
            CREATE TEMP VIEW vertices AS
            SELECT
                id,
                lower(rev_host) AS rev_host
            FROM read_parquet('{sql_path(vertices_path)}')
        """)

        con.execute(f"""
            CREATE TEMP VIEW edges AS
            SELECT
                from_id,
                to_id
            FROM read_parquet('{sql_path(edges_path)}')
        """)

        # --------------------------------------------------------------
        # Match original seeds
        # --------------------------------------------------------------

        print("Matching seeds against Host Graph...")

        con.execute("""
            CREATE TEMP TABLE seed_hosts AS
            SELECT DISTINCT
                s.seed_id,
                s.seed_name,
                s.seed_url,
                s.category,
                s.source_file,
                v.id AS host_id,
                v.rev_host,
                0 AS depth
            FROM seed_input s
            JOIN vertices v
              ON CASE s.scope
                   WHEN 'host' THEN
                       v.rev_host = s.rev_host

                   WHEN 'subdomains' THEN
                       starts_with(
                           v.rev_host,
                           s.rev_host || '.'
                       )

                   WHEN 'domain' THEN
                       v.rev_host = s.rev_host
                       OR starts_with(
                           v.rev_host,
                           s.rev_host || '.'
                       )
                 END
        """)

        con.execute("""
            CREATE TEMP TABLE expanded_hosts AS
            SELECT * FROM seed_hosts
        """)

        matched = con.execute("""
            SELECT COUNT(DISTINCT seed_id)
            FROM seed_hosts
        """).fetchone()[0]

        print(f"Matched seeds: {matched}/{len(seeds)}")

        if matched == 0:
            print(
                "WARNING: No seeds matched vertices.parquet.",
                file=sys.stderr,
            )

        # --------------------------------------------------------------
        # Initialize frontier
        # --------------------------------------------------------------

        con.execute("""
            CREATE TEMP TABLE frontier AS
            SELECT * FROM seed_hosts
        """)

        # --------------------------------------------------------------
        # Breadth-first graph expansion
        # --------------------------------------------------------------

        for depth in range(1, hops + 1):

            print(f"Expanding hop {depth}...")

            con.execute("""
                CREATE TEMP TABLE next_frontier AS
                SELECT DISTINCT
                    f.seed_id,
                    f.seed_name,
                    f.seed_url,
                    f.category,
                    f.source_file,
                    v.id AS host_id,
                    v.rev_host,
                    ? AS depth
                FROM frontier f
                JOIN edges e
                  ON e.from_id = f.host_id
                JOIN vertices v
                  ON v.id = e.to_id
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM expanded_hosts old
                    WHERE old.seed_id = f.seed_id
                      AND old.host_id = v.id
                )
            """, [depth])

            count = con.execute("""
                SELECT COUNT(DISTINCT host_id)
                FROM next_frontier
            """).fetchone()[0]

            seed_count = con.execute("""
                SELECT COUNT(DISTINCT seed_id)
                FROM next_frontier
            """).fetchone()[0]

            print(
                f"Hop {depth}: "
                f"{count} hosts, "
                f"{seed_count} seeds"
            )

            if count == 0:
                con.execute("DROP TABLE next_frontier")
                break

            con.execute("""
                INSERT INTO expanded_hosts
                SELECT * FROM next_frontier
            """)

            con.execute("DROP TABLE frontier")

            con.execute("""
                ALTER TABLE next_frontier
                RENAME TO frontier
            """)

        # --------------------------------------------------------------
        # Collect results
        # --------------------------------------------------------------

        print("Collecting expanded hosts...")

        rows = con.execute("""
            SELECT
                host_id,
                rev_host,
                depth,
                seed_id,
                seed_name,
                seed_url,
                category,
                source_file
            FROM expanded_hosts
            ORDER BY host_id, seed_id
        """).fetchall()

        # --------------------------------------------------------------
        # Global host deduplication with provenance
        # --------------------------------------------------------------

        hosts = {}

        for (
            host_id,
            rev_host,
            depth,
            seed_id,
            seed_name,
            seed_url,
            category,
            source_file,
        ) in rows:

            host = ".".join(reversed(rev_host.split(".")))

            entry = hosts.setdefault(
                host_id,
                {
                    "id": f"host-{host_id}",
                    "host_id": host_id,
                    "host": host,
                    "url": f"https://{host}/",
                    "depth": depth,
                    "sources": [],
                },
            )

            entry["depth"] = min(entry["depth"], depth)

            entry["sources"].append({
                "seed_id": seed_id,
                "seed_name": seed_name,
                "seed_url": seed_url,
                "category": category,
                "source_file": source_file,
            })

        result = list(hosts.values())

        for entry in result:
            entry["sources"].sort(
                key=lambda s: (s["category"], s["seed_id"])
            )

        return result

    finally:
        con.close()


# ----------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------

def main() -> int:

    parser = argparse.ArgumentParser(
        description="Merge seed sources and expand them through Host Graph."
    )

    parser.add_argument(
        "--seed-dir",
        type=Path,
        default=Path("seeds"),
    )

    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("data"),
    )

    parser.add_argument(
        "--hops",
        type=int,
        default=1,
    )

    parser.add_argument(
        "--memory-limit",
        default="8GB",
    )

    parser.add_argument(
        "--threads",
        type=int,
        default=8,
    )

    parser.add_argument(
        "--temp-dir",
        type=Path,
        default=Path("duckdb_tmp"),
    )

    parser.add_argument(
        "--merged-output",
        type=Path,
        default=Path("data/merged-seeds.json"),
    )

    parser.add_argument(
        "--output",
        type=Path,
        default=Path("data/expanded-seeds.json"),
    )

    args = parser.parse_args()

    if args.hops < 0:
        parser.error("--hops must be >= 0")

    if args.threads < 1:
        parser.error("--threads must be >= 1")

    # --------------------------------------------------------------
    # Load seeds
    # --------------------------------------------------------------

    dataset, seeds = load_seeds(args.seed_dir)

    print(f"Seed count: {len(seeds)}")
    print(f"Dataset: {dataset}")

    # --------------------------------------------------------------
    # Export merged seeds
    # --------------------------------------------------------------

    write_json(
        args.merged_output,
        {
            "schema_version": 1,
            "dataset": dataset,
            "seeds": seeds,
        },
    )

    print(f"Merged seeds written: {args.merged_output}")

    # --------------------------------------------------------------
    # Expand Host Graph
    # --------------------------------------------------------------

    expanded = expand_hosts(
        data_dir=args.data_dir,
        seeds=seeds,
        hops=args.hops,
        memory_limit=args.memory_limit,
        threads=args.threads,
        temp_dir=args.temp_dir,
    )

    # --------------------------------------------------------------
    # Export expanded seeds
    # --------------------------------------------------------------

    write_json(
        args.output,
        {
            "schema_version": 1,
            "dataset": dataset,
            "expansion": {
                "method": "common-crawl-host-graph",
                "direction": "from_id-to_id",
                "hops": args.hops,
            },
            "seed_count": len(seeds),
            "host_count": len(expanded),
            "seeds": expanded,
        },
    )

    print()
    print("Expansion completed.")
    print(f"Original seeds: {len(seeds)}")
    print(f"Expanded hosts: {len(expanded)}")
    print(f"Output: {args.output}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

