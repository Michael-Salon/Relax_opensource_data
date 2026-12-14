#!/usr/bin/env python3
"""Download and verify one OpenSearch-VL Parquet file using the Python standard library."""
import argparse
import hashlib
import os
from pathlib import Path
import shutil
import sys
import time
import urllib.request

BASE = "https://github.com/Michael-Salon/Relax_opensource_data/releases/download/opensearch-vl-k31-v1/"
FILE = "OpenSearch-VL-K31-train-00000-of-00001_converted_noextract.parquet"
SIZE = 9994581265
SHA = "bc0643cb5c8449caead46be535c18bd3ce5884ce445f9d5ae1cd0289271a5a82"
PARTS = [
    ("train.parquet.part001", 500000000, "c9c560e580407ff37c9c7196b1d23792c942efd8fe01b3439a2bb902bb86a87a"),
    ("train.parquet.part002", 500000000, "813aa1efba94573197e4514a3228f882dd72b0df8da67a2cd89dcacb342bf9da"),
    ("train.parquet.part003", 500000000, "1b0edc18bdde6a5f48f10e5f837f5314c2be7cd3899418059549839b68abf743"),
    ("train.parquet.part004", 500000000, "4a546cab525740698e8d50fc6a78a0f115be06cb2f1f1b535d9085ccef6ccbc1"),
    ("train.parquet.part005", 500000000, "198e73e62dffbf539c650e9a59af720ef8c605047d282c74c2a3545586a72137"),
    ("train.parquet.part006", 500000000, "575974243d8b524151e3350c5b6c3cfca406eef3eabd898f9eecdf937108273c"),
    ("train.parquet.part007", 500000000, "dad731879dbe7a159dd536c23f7814a9405c6d11e0eee3b0c0b457d044b8b826"),
    ("train.parquet.part008", 500000000, "e4f4cc54e6cb9af242d267886cdb7fe7351623f3c9b827fb43e53ee84ffcfc41"),
    ("train.parquet.part009", 500000000, "166c0ab7f44a6906700df06fe4a28ea5b01c44349b361285e505e35b87b66284"),
    ("train.parquet.part010", 500000000, "e0605a6fa91b15d75154a61724c6610c06e8560106e3ca0b4210d04696606389"),
    ("train.parquet.part011", 500000000, "ae11b2725afc468593cfbe2550519d5cf217d51b0e580ed3e57f207a61c21893"),
    ("train.parquet.part012", 500000000, "e39d7387b4b608bfb65e3629e6a4a3fd0b2e8b905b100202ffd62474ebd0bff7"),
    ("train.parquet.part013", 500000000, "e04bc6cd610ddb456654f55300e43bc109b435dcf4b38bfbe0ab54bc666469f2"),
    ("train.parquet.part014", 500000000, "91b1d1a280acf7c7db3b860887b28e7b0d4c4b88d8795f5fb90702f9c2441930"),
    ("train.parquet.part015", 500000000, "200fc996de68cf42178b430be32d0d43748fd879652b814747ad580181abb38f"),
    ("train.parquet.part016", 500000000, "4a88b449c84e9427dd34ac81bc4417b9afa330784b5eb19e3af4f456695fa960"),
    ("train.parquet.part017", 500000000, "b42730bdf2ded225c3977bd8e17256d517d89bd84a0d96de8d548b835b7b45c7"),
    ("train.parquet.part018", 500000000, "e8a45abb4b8810d178154caa9e6268a5a697fcdcff67fe40b327273b7b42c624"),
    ("train.parquet.part019", 500000000, "9ecfe69df80f88d93c336f2a84e145c0b779c0ac2cdc6d59e11fe706fb48a7d9"),
    ("train.parquet.part020", 494581265, "9239d16cc639651e56d4f04191c08d264be822a7f20872d907826b4ef82f4f47"),
]


def digest(stream, size):
    h = hashlib.sha256()
    while size:
        buf = stream.read(min(size, 4 * 1024 * 1024))
        if not buf:
            raise IOError("Incomplete file")
        h.update(buf)
        size -= len(buf)
    return h.hexdigest()


def fetch(stream, name, start, size, expected):
    for attempt in range(6):
        try:
            stream.seek(0, os.SEEK_END)
            have = min(size, max(0, stream.tell() - start))
            if have < size:
                headers = {"Range": "bytes=%d-" % have} if have else {}
                req = urllib.request.Request(BASE + name, headers=headers)
                with urllib.request.urlopen(req, timeout=120) as response:
                    if response.status == 200:
                        have = 0
                    elif response.status != 206 or not response.headers.get("Content-Range", "").startswith("bytes %d-" % have):
                        raise IOError("Incorrect range returned")
                    stream.seek(start + have)
                    stream.truncate()
                    left = size - have
                    while left:
                        buf = response.read(min(1024 * 1024, left))
                        if not buf:
                            raise IOError("Incomplete response")
                        stream.write(buf)
                        left -= len(buf)
            stream.seek(start)
            if digest(stream, size) == expected:
                return
            stream.truncate(start)
            raise IOError("SHA-256 mismatch")
        except (OSError, EOFError) as exc:
            if attempt == 5:
                raise
            print("Retrying", name, type(exc).__name__, file=sys.stderr)
            time.sleep(2 ** attempt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("-o", "--output", type=Path, default=Path(FILE))
    target = parser.parse_args().output
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        with target.open("rb") as f:
            if target.stat().st_size == SIZE and digest(f, SIZE) == SHA:
                print("Already verified:", target)
                return
        sys.exit("Output exists with different contents. Choose another path with -o.")
    temp = target.with_name(target.name + ".partial")
    temp.touch(exist_ok=True)
    if shutil.disk_usage(target.parent).free < SIZE - temp.stat().st_size:
        sys.exit("Insufficient disk space")
    offset = 0
    with temp.open("r+b") as f:
        for index, (name, size, expected) in enumerate(PARTS, 1):
            print("[%d/%d] %s" % (index, len(PARTS), name), flush=True)
            fetch(f, name, offset, size, expected)
            offset += size
        f.truncate(offset)
        f.seek(0)
        if offset != SIZE or digest(f, SIZE) != SHA:
            sys.exit("Final SHA-256 mismatch. Run this command again to repair the download.")
    temp.rename(target)
    print("Verified:", target, SHA)


if __name__ == "__main__":
    main()

