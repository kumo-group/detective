
#!/usr/bin/env python3
"""Download Common Crawl Host Graph shards.

The script downloads the manifests automatically, then downloads all
vertices and edges shards listed in them.

Directory layout:

    offline/
      downloader.py
      data/
        cc-main-2026-sep-oct-nov-host-vertices.paths.gz
        cc-main-2026-sep-oct-nov-host-edges.paths.gz
        cc-main-2026-sep-oct-nov/
          host/
            vertices/
            edges/

Only the Python standard library is required.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import gzip
import os
import random
import shutil
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

BASE_URL = "https://data.commoncrawl.org/"
RELEASE = "cc-main-2026-sep-oct-nov"

MANIFESTS = {
    "vertices": (
        "projects/hyperlinkgraph/"
        f"{RELEASE}/host/"
        f"{RELEASE}-host-vertices.paths.gz"
    ),
    "edges": (
        "projects/hyperlinkgraph/"
        f"{RELEASE}/host/"
        f"{RELEASE}-host-edges.paths.gz"
    ),
}

EXPECTED_COUNTS = {
    "vertices": 48,
    "edges": 192,
}

USER_AGENT = "common-crawl-host-graph-downloader/1.0"
BUFFER_SIZE = 1024 * 1024


def log(message: str) -> None:
    print(message, flush=True)


def is_valid_gzip(path: Path) -> bool:
    """Check gzip integrity by fully decompressing the file."""
    if not path.is_file() or path.stat().st_size == 0:
        return False

    try:
        with gzip.open(path, "rb") as stream:
            while stream.read(BUFFER_SIZE):
                pass
        return True
    except (OSError, EOFError):
        return False


def download_manifest(
    kind: str,
    data_dir: Path,
    retries: int,
    timeout: int,
) -> Path:
    """Download and validate one manifest."""
    relative = MANIFESTS[kind]
    destination = data_dir / Path(relative).name
    partial = destination.with_name(destination.name + ".part")
    url = BASE_URL + relative

    if is_valid_gzip(destination):
        log(f"[manifest] already valid: {destination.name}")
        return destination

    destination.parent.mkdir(parents=True, exist_ok=True)

    for attempt in range(1, retries + 1):
        try:
            request = urllib.request.Request(
                url,
                headers={"User-Agent": USER_AGENT},
            )

            with urllib.request.urlopen(request, timeout=timeout) as response:
                with open(partial, "wb") as output:
                    shutil.copyfileobj(
                        response,
                        output,
                        length=BUFFER_SIZE,
                    )

            if not is_valid_gzip(partial):
                raise OSError("manifest failed gzip integrity check")

            os.replace(partial, destination)

            log(f"[manifest] downloaded: {destination.name}")
            return destination

        except Exception as exc:
            if attempt == retries:
                raise RuntimeError(
                    f"Failed to download {kind} manifest "
                    f"after {retries} attempts: {exc}"
                ) from exc

            delay = min(2 ** (attempt - 1), 30) + random.random()
            log(
                f"[manifest retry {attempt}/{retries}] "
                f"{kind}: {exc}; wait {delay:.1f}s"
            )
            time.sleep(delay)

    raise RuntimeError(f"Failed to download {kind} manifest")


def read_manifest(path: Path, kind: str) -> list[str]:
    """Read and validate manifest entries."""
    if not path.is_file():
        raise FileNotFoundError(f"Manifest not found: {path}")

    prefix = f"projects/hyperlinkgraph/{RELEASE}/host/"

    with gzip.open(path, "rt", encoding="utf-8") as stream:
        entries = [
            line.strip()
            for line in stream
            if line.strip()
        ]

    if not entries:
        raise ValueError(f"Empty manifest: {path}")

    expected_directory = kind

    for entry in entries:
        relative = Path(entry)

        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError(f"Unsafe manifest entry: {entry}")

        if "\\" in entry:
            raise ValueError(f"Invalid manifest path: {entry}")

        if not entry.startswith(prefix):
            raise ValueError(f"Unexpected manifest entry: {entry}")

        if relative.parent.name != expected_directory:
            raise ValueError(
                f"Unexpected {kind} shard directory: {entry}"
            )

        if relative.name in ("", ".", ".."):
            raise ValueError(f"Invalid manifest entry: {entry}")

    expected = EXPECTED_COUNTS[kind]

    if len(entries) != expected:
        raise ValueError(
            f"{kind} manifest has {len(entries)} entries; "
            f"expected {expected}. "
            "Refusing to start."
        )

    if len(set(entries)) != len(entries):
        raise ValueError(f"Duplicate entries in {kind} manifest")

    return entries


def download_one(
    entry: str,
    data_dir: Path,
    retries: int,
    timeout: int,
) -> tuple[str, str]:
    """Download one shard with resume and retry support."""
    relative = Path(entry)

    destination = (
        data_dir
        / RELEASE
        / "host"
        / relative.parent.name
        / relative.name
    )

    destination.parent.mkdir(parents=True, exist_ok=True)

    if is_valid_gzip(destination):
        return entry, "already valid"

    partial = destination.with_name(destination.name + ".part")
    url = BASE_URL + entry

    for attempt in range(1, retries + 1):
        try:
            offset = partial.stat().st_size if partial.exists() else 0

            headers = {"User-Agent": USER_AGENT}

            if offset:
                headers["Range"] = f"bytes={offset}-"

            request = urllib.request.Request(
                url,
                headers=headers,
            )

            with urllib.request.urlopen(
                request,
                timeout=timeout,
            ) as response:

                status = getattr(
                    response,
                    "status",
                    response.getcode(),
                )

                if offset and status == 206:
                    content_range = response.headers.get("Content-Range", "")

                    if not content_range.startswith(f"bytes {offset}-"):
                        raise OSError(
                            f"Invalid Content-Range: {content_range}"
                        )

                    mode = "ab"

                else:
                    # Server ignored Range or returned a full response.
                    mode = "wb"

                with open(partial, mode) as output:
                    shutil.copyfileobj(
                        response,
                        output,
                        length=BUFFER_SIZE,
                    )

            if not is_valid_gzip(partial):
                raise OSError(
                    "downloaded shard failed gzip integrity check"
                )

            os.replace(partial, destination)

            return entry, "downloaded"

        except Exception as exc:
            if attempt == retries:
                return entry, f"FAILED after {retries} attempts: {exc}"

            delay = min(2 ** (attempt - 1), 30) + random.random()

            log(
                f"[retry {attempt}/{retries}] "
                f"{entry}: {exc}; wait {delay:.1f}s"
            )

            time.sleep(delay)

    return entry, "FAILED"


def main() -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Download Common Crawl Host Graph "
            "vertices and edges shards."
        )
    )

    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path(__file__).resolve().parent / "data",
        help="Data directory (default: ./data)",
    )

    parser.add_argument(
        "--workers",
        type=int,
        default=6,
        help="Concurrent downloads (default: 6)",
    )

    parser.add_argument(
        "--retries",
        type=int,
        default=4,
        help="Retries per download (default: 4)",
    )

    parser.add_argument(
        "--timeout",
        type=int,
        default=120,
        help="HTTP timeout in seconds (default: 120)",
    )

    parser.add_argument(
        "--kind",
        choices=("all", "vertices", "edges"),
        default="all",
        help="Shard set to download (default: all)",
    )

    parser.add_argument(
        "--check-only",
        action="store_true",
        help="Download and validate manifests only; do not download shards",
    )

    args = parser.parse_args()

    if args.workers < 1 or args.retries < 1 or args.timeout < 1:
        parser.error("--workers, --retries and --timeout must be >= 1")

    data_dir = args.data_dir.expanduser().resolve()
    selected = (
        ("vertices", "edges")
        if args.kind == "all"
        else (args.kind,)
    )

    jobs: list[str] = []

    # Step 1: Download manifests automatically.
    log(f"Data directory: {data_dir}")
    log("Downloading manifests...")

    try:
        for kind in selected:
            manifest = download_manifest(
                kind,
                data_dir,
                args.retries,
                args.timeout,
            )

            entries = read_manifest(manifest, kind)

            log(
                f"{kind}: {len(entries)} entries "
                f"(expected {EXPECTED_COUNTS[kind]})"
            )

            jobs.extend(entries)

    except Exception as exc:
        log(f"ERROR: {exc}")
        return 1

    log("Manifest checks passed.")

    if args.check_only:
        log("Check-only mode: no shards downloaded.")
        return 0

    # Step 2: Download shards.
    total = len(jobs)

    log(
        f"Downloading {total} shards with {args.workers} workers "
        f"into {data_dir / RELEASE / 'host'}"
    )

    completed = 0
    failed: list[str] = []

    with concurrent.futures.ThreadPoolExecutor(
        max_workers=args.workers
    ) as pool:

        futures = [
            pool.submit(
                download_one,
                entry,
                data_dir,
                args.retries,
                args.timeout,
            )
            for entry in jobs
        ]

        for future in concurrent.futures.as_completed(futures):
            try:
                entry, status = future.result()
            except Exception as exc:
                log(f"ERROR: Unexpected worker failure: {exc}")
                failed.append("unknown worker failure")
                completed += 1
                continue

            completed += 1

            if status.startswith("FAILED"):
                failed.append(entry)
                log(
                    f"[{completed}/{total}] "
                    f"ERROR {entry}: {status}"
                )
            else:
                log(
                    f"[{completed}/{total}] "
                    f"{status}: {Path(entry).name}"
                )

    succeeded = total - len(failed)

    log(
        f"Finished: {succeeded} succeeded, "
        f"{len(failed)} failed."
    )

    if failed:
        log("Failed entries:")

        for entry in failed:
            log(f"  {entry}")

        log(
            "Run the same command again. "
            "Valid files are skipped and .part files resume."
        )

        return 2

    log("All shards downloaded and passed gzip integrity checks.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
