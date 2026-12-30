from dataclasses import dataclass
from datetime import UTC, date, datetime
from email.utils import parsedate_to_datetime
import hashlib
import json
import logging
from pathlib import Path
from typing import Any
import zipfile

import requests

from src.common.config import layer_path, load_config


logger = logging.getLogger(__name__)
CHUNK_BYTES = 1024*1024

@dataclass(frozen=True)
class RemoteFile:
    url: str
    etag: str
    size: str
    published: date

def get_remote_file(url: str, timeout:int) -> RemoteFile:
    response = requests.head(url, timeout=timeout, allow_redirects=True)
    response.raise_for_status()
    headers = response.headers
    return RemoteFile(
        url=url,
        etag=headers["ETag"],
        size=int(headers["Content-Length"]),
        published=parsedate_to_datetime(headers["Last-Modified"]).date(),
    )

def sha256_of(path: Path) -> str:
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()

def is_already_downloaded(target: Path, manifest_path: Path, remote: RemoteFile) -> bool:
    if not (target.exists() and manifest_path.exists()):
        return False
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    return manifest["etag"] == remote.etag and manifest["sha256"] == sha256_of(target)

def download_to_partial(remote: RemoteFile, partial: Path, timeout: int) -> None:
    etag_path = partial.with_name(partial.name + ".etag")
    saved_etag = etag_path.read_text(encoding="utf-8") if etag_path.exists() else None
    if saved_etag != remote.etag:
        partial.unlink(missing_ok=True)
        etag_path.write_text(remote.etag, encoding="utf-8")
    offset = partial.stat().st_size if partial.exists() else 0
    if offset == remote.size:
        return

    headers = {"Accept-Encoding":"identity"}
    if offset:
        headers |= {"Range": f"bytes={offset}-", "If-Range": remote.etag}

    with requests.get(remote.url, headers=headers, stream=True, timeout=timeout) as response:
        response.raise_for_status()
        if response.headers.get("ETag") != remote.etag:
            raise RuntimeError(f"The file changed on the server. Run again")
        resuming = response.status_code == requests.codes.partial_content
        done = offset if resuming else 0
        logger.info(
            "%s at %.0f of %.0f MB",
            "Resuming" if resuming else "Starting",
            done / 1e6,
            remote.size / 1e6
        )

        next_log = done + remote.size // 10
        with open(partial, "ab" if resuming else "wb") as f:
            for chunk in response.iter_content(CHUNK_BYTES):
                f.write(chunk)
                done += len(chunk)
                if done >= next_log:
                    logger.info("%.0f%%", 100 * done / remote.size)
                    next_log += remote.size // 10

def check_complete(partial: Path, remote: RemoteFile) -> None:
    size = partial.stat().st_size
    if size < remote.size:
        raise RuntimeError(f"Got {size} of {remote.size} bytes. Run again to resume.")
    try:
        with zipfile.ZipFile(partial) as archive:
            bad_file = archive.testzip()
    except zipfile.BadZipFile:
        bad_file = partial.name
    if size > remote.size or bad_file:
        partial.unlink()
        raise RuntimeError(f"{partial.name} was corrupt and has been deleted. Run again.")

def download_file(url:str, source_dir: Path, timeout: int) -> Path:
    remote = get_remote_file(url, timeout)
    file_name = url.rsplit("/",1)[-1]
    target = source_dir / remote.published.isoformat() / file_name
    manifest_path = target.with_name(file_name + ".manifest.json")
    partial = source_dir / (file_name + ".part")

    if is_already_downloaded(target, manifest_path, remote):
        logger.info("Skipping %s: already downloaded, checksum matches", file_name)
        return target

    logger.info("Downloading %s", file_name)
    target.parent.mkdir(parents=True, exist_ok=True)
    download_to_partial(remote, partial, timeout)
    check_complete(partial, remote)

    manifest = {
        "url": remote.url,
        "etag": remote.etag,
        "size_bytes": remote.size,
        "sha256": sha256_of(partial),
        "published": remote.published.isoformat(),
        "downloaded_at": datetime.now(UTC).isoformat(timespec="seconds")
    }
    partial.replace(target)
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    partial.with_name(partial.name + ".etag").unlink()
    logger.info("Saved %s", target)
    return target

def download_all(config:dict[str, Any]) -> list[Path]:
    source = config["source"]
    source_dir = layer_path(config, "landing") / source["name"]
    return [
        download_file(
            f"{source['base_url']}/{name}", source_dir, source["timeout_seconds"]
        )
        for name in source["files"]
    ]

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format = "%(asctime)s %(levelname)s %(message)s"
    )
    download_all(load_config())