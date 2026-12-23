#!/usr/bin/env python3
"""Download, extract, and clean up the IBM TabFormer credit card transactions CSV."""

import http.cookiejar
import os
import shutil
import sys
import tarfile
import urllib.request
from pathlib import Path

RAW_DIR = Path(os.environ.get("RAW_DATA_DIR", Path(__file__).resolve().parent.parent / "raw_data"))
TARGET_CSV = RAW_DIR / "credit_card_transactions-ibm_v2.csv"
MANUAL_ARCHIVE = RAW_DIR / "transactions.tgz"
TMP_ARCHIVE = RAW_DIR / "_tmp_transactions.tgz"
TMP_CSV = RAW_DIR / "_tmp_transactions.csv"
LEFTOVER_DIR = RAW_DIR / "transactions"

PREVIEW_URL = "https://ibm.ent.box.com/v/tabformer-data/file/770766751708"
DIRECT_DOWNLOAD_URL = os.environ.get(
    "TRANSACTIONS_URL",
    "https://ibm.ent.box.com/index.php?rm=box_download_shared_file"
    "&vanity_name=tabformer-data&file_id=f_770766751708",
)

MIN_ARCHIVE_BYTES = 200_000_000      # ~278.6 MB expected for transactions.tgz
MIN_CSV_BYTES = 2_000_000_000        # ~2.4 GB expected for unpacked CSV
CHUNK_SIZE = 8 * 1024 * 1024         # 8 MB streaming chunks


def download_archive(url: str, dest: Path) -> None:
    """Stream-download transactions.tgz from Box with cookie & redirect support."""
    print(f"[download] Fetching transactions.tgz from IBM Box...")
    jar = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36",
            "Referer": PREVIEW_URL,
        },
    )

    with opener.open(req, timeout=60) as resp:
        content_type = resp.headers.get("Content-Type", "").lower()
        if "text/html" in content_type:
            raise RuntimeError(
                f"Box returned an HTML page instead of transactions.tgz.\n"
                f"Fallback: download transactions.tgz in your browser from:\n"
                f"  {PREVIEW_URL}\n"
                f"Place it inside {RAW_DIR}/ and re-run this script."
            )

        total = int(resp.headers.get("Content-Length", 0))
        downloaded = 0
        last_reported_mb = -1

        with open(dest, "wb") as out:
            while True:
                chunk = resp.read(CHUNK_SIZE)
                if not chunk:
                    break
                if downloaded == 0 and chunk[:2] != b"\x1f\x8b":
                    raise RuntimeError(
                        "Downloaded stream is not a valid .tgz (gzip) archive.\n"
                        f"Download transactions.tgz manually from {PREVIEW_URL} "
                        f"into {RAW_DIR}/ and re-run."
                    )
                out.write(chunk)
                downloaded += len(chunk)
                mb = downloaded // (1024 * 1024)
                if mb >= last_reported_mb + 25 or (total and downloaded >= total):
                    if total:
                        pct = (downloaded / total) * 100
                        print(f"[download] {mb} MB / {total // (1024 * 1024)} MB ({pct:.1f}%)", flush=True)
                    else:
                        print(f"[download] {mb} MB downloaded...", flush=True)
                    last_reported_mb = mb

    if dest.stat().st_size < MIN_ARCHIVE_BYTES:
        raise RuntimeError(f"Downloaded archive is incomplete ({dest.stat().st_size:,} bytes).")


def extract_csv(archive_path: Path, tmp_csv: Path, final_csv: Path) -> None:
    """Extract card_transaction.v1.csv directly without keeping the parent transactions/ folder."""
    print(f"[extract] Unpacking {archive_path.name} -> {final_csv.name} ...", flush=True)
    with tarfile.open(archive_path, "r:gz") as tar:
        csv_member = next(
            (m for m in tar.getmembers() if m.isfile() and m.name.endswith("card_transaction.v1.csv")),
            None,
        ) or next((m for m in tar.getmembers() if m.isfile() and m.name.endswith(".csv")), None)

        if csv_member is None:
            raise RuntimeError(f"No CSV file found inside {archive_path.name}.")

        src = tar.extractfile(csv_member)
        if src is None:
            raise RuntimeError(f"Could not read {csv_member.name} from archive.")

        with src, open(tmp_csv, "wb") as dst:
            shutil.copyfileobj(src, dst, length=CHUNK_SIZE)

    size = tmp_csv.stat().st_size
    if size < MIN_CSV_BYTES:
        tmp_csv.unlink(missing_ok=True)
        raise RuntimeError(f"Extracted CSV is unexpectedly small ({size:,} bytes).")

    os.replace(tmp_csv, final_csv)
    print(f"[extract] Ready: {final_csv} ({size / (1024**3):.2f} GB)")


def cleanup(remove_manual_archive: bool = False) -> None:
    """Clean up temp files, leftover parent folder, and compressed archive."""
    targets = [TMP_ARCHIVE, TMP_CSV]
    if remove_manual_archive:
        targets.append(MANUAL_ARCHIVE)

    for path in targets:
        if path.exists():
            path.unlink()
            print(f"[cleanup] Removed {path.name}")

    if LEFTOVER_DIR.exists() and LEFTOVER_DIR.is_dir():
        shutil.rmtree(LEFTOVER_DIR)
        print(f"[cleanup] Removed folder {LEFTOVER_DIR.name}/")


def main() -> int:
    RAW_DIR.mkdir(parents=True, exist_ok=True)

    # 1. Skip if the full 2.4 GB CSV is already ready
    if TARGET_CSV.exists() and TARGET_CSV.stat().st_size >= MIN_CSV_BYTES:
        print(f"[skip] {TARGET_CSV.name} already exists ({TARGET_CSV.stat().st_size / (1024**3):.2f} GB).")
        cleanup(remove_manual_archive=True)
        return 0

    # 2. If a teammate placed transactions.tgz in raw_data/ manually, unpack it directly
    if MANUAL_ARCHIVE.exists() and MANUAL_ARCHIVE.stat().st_size >= MIN_ARCHIVE_BYTES:
        print(f"[found] Using existing {MANUAL_ARCHIVE.name}")
        try:
            extract_csv(MANUAL_ARCHIVE, TMP_CSV, TARGET_CSV)
        finally:
            cleanup(remove_manual_archive=TARGET_CSV.exists())
        return 0

    # 3. Otherwise download from IBM Box, extract, and delete the archive
    try:
        download_archive(DIRECT_DOWNLOAD_URL, TMP_ARCHIVE)
        extract_csv(TMP_ARCHIVE, TMP_CSV, TARGET_CSV)
    finally:
        cleanup(remove_manual_archive=TARGET_CSV.exists())

    return 0


if __name__ == "__main__":
    sys.exit(main())