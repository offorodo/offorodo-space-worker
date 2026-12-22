from __future__ import annotations

import stat
import warnings
import zipfile

import pytest

from conftest import VAULT, make_zip
from offorodo_worker.config import ArchiveLimits
from offorodo_worker.errors import CorruptArchive, UnsafeArchive
from offorodo_worker.safezip import preflight, safe_extract, validate_member_path

pytestmark = pytest.mark.unit
LIMITS = ArchiveLimits()


def _zip(path, entries):
    """entries: list of (name_or_ZipInfo, bytes)."""
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, data in entries:
            zf.writestr(name, data)
    return path


def test_extracts_vault_preserving_everything(tmp_path):
    src = make_zip(tmp_path / "v.zip", VAULT)
    seen = []
    result = safe_extract(src, tmp_path / "out", LIMITS, on_entry=seen.append)
    out = tmp_path / "out"
    for name, data in VAULT.items():
        if data is None:
            assert (out / name.rstrip("/")).is_dir()
        else:
            assert (out / name).read_bytes() == data  # byte-exact: Markdown not rewritten
    assert (out / ".obsidian" / "app.json").exists()  # hidden config preserved
    assert (out / ".hidden").exists()
    assert result.files == sum(1 for d in VAULT.values() if d is not None)
    assert result.folders == 1
    assert {e.path for e in seen if e.kind == "file"} == {k for k, v in VAULT.items() if v}


@pytest.mark.parametrize(
    "name",
    [
        "../evil.txt",
        "a/../../evil.txt",
        "/abs/evil.txt",
        "C:/windows/evil.txt",
        "a\\b.txt",
        "a/./b.txt",
        "a//b.txt",
        "bad\x00name",
        "new\nline.md",
        "",
    ],
)
def test_rejects_unsafe_paths(tmp_path, name):
    with pytest.raises(UnsafeArchive):
        validate_member_path(name, LIMITS)


def test_traversal_archive_is_rejected_before_anything_is_written(tmp_path):
    src = _zip(tmp_path / "t.zip", [("ok.md", b"x"), ("../../escape.txt", b"pwn")])
    with pytest.raises(UnsafeArchive):
        safe_extract(src, tmp_path / "out", LIMITS)
    assert not (tmp_path / "out" / "ok.md").exists()
    assert not (tmp_path.parent / "escape.txt").exists()


def test_path_length_depth_and_component_limits(tmp_path):
    with pytest.raises(UnsafeArchive):
        validate_member_path("a" * 300, LIMITS)
    with pytest.raises(UnsafeArchive):
        validate_member_path("/".join(["d"] * 65), LIMITS)
    with pytest.raises(UnsafeArchive):
        validate_member_path("x/" * 300 + "f", LIMITS)


def test_symlink_member_is_rejected(tmp_path):
    info = zipfile.ZipInfo("link")
    info.external_attr = 0o120777 << 16
    src = _zip(tmp_path / "s.zip", [(info, b"/etc/passwd")])
    with pytest.raises(UnsafeArchive, match="symlink"):
        safe_extract(src, tmp_path / "out", LIMITS)
    assert not (tmp_path / "out" / "link").exists()


def test_special_file_member_is_rejected(tmp_path):
    info = zipfile.ZipInfo("dev")
    info.external_attr = 0o020666 << 16  # character device
    src = _zip(tmp_path / "s.zip", [(info, b"")])
    with pytest.raises(UnsafeArchive, match="special"):
        preflight(src, LIMITS)


def test_encrypted_member_is_rejected(tmp_path):
    src = _zip(tmp_path / "e.zip", [("a.md", b"x")])
    raw = bytearray(src.read_bytes())
    pos = raw.index(b"PK\x01\x02")
    raw[pos + 8] |= 0x01  # set the "encrypted" flag in the central directory
    src.write_bytes(raw)
    with pytest.raises(UnsafeArchive, match="encrypted"):
        preflight(src, LIMITS)


def test_zip_bomb_ratio_is_rejected(tmp_path):
    src = tmp_path / "bomb.zip"
    with zipfile.ZipFile(src, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("zeros.bin", b"\x00" * (40 * 1024 * 1024))
    assert src.stat().st_size < 200_000
    with pytest.raises(UnsafeArchive, match="ratio"):
        preflight(src, LIMITS)


def test_total_and_per_file_size_limits(tmp_path):
    src = _zip(tmp_path / "big.zip", [("a", b"x" * 600), ("b", b"y" * 600)])
    with pytest.raises(UnsafeArchive, match="expands"):
        preflight(src, ArchiveLimits(max_total_bytes=1000))
    with pytest.raises(UnsafeArchive, match="too large"):
        preflight(src, ArchiveLimits(max_file_bytes=500))


def test_actual_bytes_are_capped_even_without_preflight(tmp_path):
    src = _zip(tmp_path / "c.zip", [("a", b"x" * 600), ("b", b"y" * 600)])
    with pytest.raises(UnsafeArchive, match="total size"):
        safe_extract(
            src, tmp_path / "out", ArchiveLimits(max_total_bytes=1000), run_preflight=False
        )


def test_entry_count_is_checked_from_eocd_including_zip64(tmp_path):
    small = _zip(tmp_path / "n.zip", [(f"f{i}", b"") for i in range(10)])
    with pytest.raises(UnsafeArchive, match="too many entries: 10"):
        preflight(small, ArchiveLimits(max_files=5))
    big = tmp_path / "many.zip"
    with zipfile.ZipFile(big, "w") as zf:
        for i in range(70_000):  # > 65535 forces ZIP64 end-of-central-directory
            zf.writestr(f"f{i}", b"")
    with pytest.raises(UnsafeArchive, match="too many entries: 70000"):
        preflight(big, ArchiveLimits(max_files=100))


def test_duplicate_entries_are_rejected(tmp_path):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        src = _zip(tmp_path / "d.zip", [("a.md", b"one"), ("a.md", b"two")])
    with pytest.raises(UnsafeArchive, match="duplicate"):
        safe_extract(src, tmp_path / "out", LIMITS)


def test_file_directory_conflicts_are_rejected(tmp_path):
    src = _zip(tmp_path / "c.zip", [("a", b"file"), ("a/b.md", b"child")])
    with pytest.raises(UnsafeArchive):
        safe_extract(src, tmp_path / "out", LIMITS)


def test_destination_must_be_empty(tmp_path):
    out = tmp_path / "out"
    out.mkdir()
    (out / "existing").write_text("keep")
    src = make_zip(tmp_path / "v.zip", {"a.md": b"x"})
    with pytest.raises(UnsafeArchive, match="not empty"):
        safe_extract(src, out, LIMITS)
    assert (out / "existing").read_text() == "keep"


def test_permissions_are_restrictive(tmp_path):
    src = make_zip(tmp_path / "v.zip", {"d/a.md": b"x"})
    safe_extract(src, tmp_path / "out", LIMITS)
    assert stat.S_IMODE((tmp_path / "out" / "d" / "a.md").stat().st_mode) == 0o600
    assert stat.S_IMODE((tmp_path / "out" / "d").stat().st_mode) == 0o700


def test_corrupt_member_leaves_no_partial_file(tmp_path):
    src = tmp_path / "c.zip"
    with zipfile.ZipFile(src, "w", zipfile.ZIP_STORED) as zf:
        zf.writestr("a.md", b"hello world, this is content")
    raw = bytearray(src.read_bytes())
    raw[raw.index(b"hello")] ^= 0xFF  # flip a data byte: CRC no longer matches
    src.write_bytes(raw)
    with pytest.raises(CorruptArchive):
        safe_extract(src, tmp_path / "out", LIMITS)
    assert not (tmp_path / "out" / "a.md").exists()


def test_not_a_zip_and_empty_file(tmp_path):
    junk = tmp_path / "junk.zip"
    junk.write_bytes(b"this is not a zip at all" * 10)
    with pytest.raises(CorruptArchive):
        preflight(junk, LIMITS)
    empty = tmp_path / "empty.zip"
    empty.write_bytes(b"")
    with pytest.raises(CorruptArchive):
        preflight(empty, LIMITS)


def test_overwrite_mode_lets_later_archives_win(tmp_path):
    one = make_zip(tmp_path / "1.zip", {"a.md": b"old", "keep.md": b"k"})
    two = make_zip(tmp_path / "2.zip", {"a.md": b"new"})
    out = tmp_path / "out"
    safe_extract(one, out, LIMITS)
    safe_extract(two, out, LIMITS, allow_overwrite=True)
    assert (out / "a.md").read_bytes() == b"new"
    assert (out / "keep.md").read_bytes() == b"k"
