"""Create a deterministic read-only backup RAW image for the demo.

Usage:
    python -m app.seed --path /data/backup.img --blocks 128

If the file already exists it is left untouched so container restarts do not
silently restore a backup that an operator deliberately removed.
"""

from __future__ import annotations

import argparse
import os

BLOCK = 4096
# 4-byte block index followed by a repeated pattern; makes it obvious which
# bytes came from the backup when you hexdump the restore disk.
PATTERN = b"BACKUP!!"


def build_image(blocks: int) -> bytes:
    out = bytearray()
    for i in range(blocks):
        block = bytearray(64)
        block[0:4] = i.to_bytes(4, "little")
        block[4:64] = (PATTERN * 8)[:60]
        out += bytes(block) + bytes([(i + 1) % 256]) * (BLOCK - 64)
    return bytes(out)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--path", default=os.environ.get("BACKUP_PATH", "/data/backup.img"))
    parser.add_argument("--blocks", type=int, default=int(os.environ.get("SEED_BLOCKS", "128")))
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    if args.blocks <= 0:
        parser.error("--blocks must be positive")
    if os.path.exists(args.path) and not args.force:
        print(f"backup already exists, leaving it untouched: {args.path}")
        return
    os.makedirs(os.path.dirname(os.path.abspath(args.path)), exist_ok=True)
    data = build_image(args.blocks)
    tmp = args.path + ".tmp"
    with open(tmp, "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, args.path)
    os.chmod(args.path, 0o444)  # read-only, matching the real backup
    print(f"wrote {args.blocks} blocks ({len(data)} bytes) to {args.path}")


if __name__ == "__main__":
    main()
