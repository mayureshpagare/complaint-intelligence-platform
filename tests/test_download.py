from datetime import date
import json

import pytest

from src.ingest.download import RemoteFile, check_complete, is_already_downloaded, sha256_of


REMOTE = RemoteFile(
    url="https://example.com/f.zip", etag='"v1"',size=5, published=date(2026,1,1)
)

@pytest.fixture
def saved(tmp_path):
    target = tmp_path / "f.zip"
    target.write_bytes(b"hello")
    manifest = tmp_path / "f.zip.manifest.json"
    manifest.write_text(json.dumps({"etag":REMOTE.etag, "sha256": sha256_of(target)}))
    return target, manifest

def test_skips_when_checksum_matches(saved):
    assert is_already_downloaded(*saved, REMOTE)

def test_downloads_again_when_file_was_changed(saved):
    saved[0].write_bytes(b"jello")
    assert not is_already_downloaded(*saved, REMOTE)

def test_short_file_is_kept_for_resume(tmp_path):
    partial = tmp_path / "f.zip.part"
    partial.write_bytes(b"hel")
    with pytest.raises(RuntimeError, match="resume"):
        check_complete(partial, REMOTE)
    assert partial.exists()