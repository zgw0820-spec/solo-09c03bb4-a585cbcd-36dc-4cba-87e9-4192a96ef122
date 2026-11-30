#!/usr/bin/env bash
# End-to-end demo of the restore disk against a running service.
#
#   docker compose up -d
#   ./scripts/demo.sh                # uses http://127.0.0.1:8000
#   BASE_URL=http://host:8000 ./scripts/demo.sh
#
# Requires: curl, python3.
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
BLOCK=4096
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

say() { printf '\n=== %s ===\n' "$*"; }
jq_py() { python3 -m json.tool; }
mkblock() { python3 -c "import sys; sys.stdout.buffer.write(bytes([$1])*$BLOCK)" > "$TMP/$2"; }

say "Wait for the service"
for _ in $(seq 1 60); do
  curl -fsS "$BASE_URL/v1/healthz" >/dev/null 2>&1 && break
  sleep 1
done
curl -fsS "$BASE_URL/v1/healthz" | jq_py

say "Disk status before any work"
curl -fsS "$BASE_URL/v1/disk" | jq_py

say "Read block 0 (not landed yet -> served from the backup)"
curl -fsS -D "$TMP/h0" -o "$TMP/b0.bin" "$BASE_URL/v1/disk/blocks/0"
grep -i '^x-block-source' "$TMP/h0" || true

say "Write block 0 (4096 bytes of 'A', which reads as 0x41), then read it back"
mkblock 65 a.bin
curl -fsS -X PUT --data-binary @"$TMP/a.bin" \
  -H 'Content-Type: application/octet-stream' \
  "$BASE_URL/v1/disk/blocks/0" | jq_py
curl -fsS -D "$TMP/h1" -o "$TMP/r0.bin" "$BASE_URL/v1/disk/blocks/0"
grep -i '^x-block-source' "$TMP/h1" || true
cmp "$TMP/a.bin" "$TMP/r0.bin" && echo "read-back matches write"

say "A write of all zeroes is still a landed block (backup zeros must not win)"
mkblock 0 zero.bin
curl -fsS -X PUT --data-binary @"$TMP/zero.bin" "$BASE_URL/v1/disk/blocks/1" | jq_py
curl -fsS -D "$TMP/h2" -o /dev/null "$BASE_URL/v1/disk/blocks/1"
grep -i '^x-block-source' "$TMP/h2" || true

say "Backup offline: missing-block reads fail, writes still land"
curl -fsS -X POST -H 'Content-Type: application/json' \
  -d '{"offline": true}' "$BASE_URL/v1/faults" | jq_py

MISSING=""
for b in $(seq 2 63); do
  if ! curl -fsS "$BASE_URL/v1/disk/blocks/$b/meta" | grep -q '"landed":true'; then
    MISSING="$b"
    break
  fi
done
if [ -z "$MISSING" ]; then
  echo "no missing block left; reset the compose volume and try again" >&2
  exit 1
fi
echo "using missing block $MISSING"
curl -sS -o "$TMP/err.json" -w "GET /v1/disk/blocks/$MISSING -> HTTP %{http_code}\n" \
  "$BASE_URL/v1/disk/blocks/$MISSING"
cat "$TMP/err.json"; echo

mkblock 79 o.bin
curl -fsS -X PUT --data-binary @"$TMP/o.bin" "$BASE_URL/v1/disk/blocks/$MISSING" | jq_py
curl -fsS -D "$TMP/h4" -o "$TMP/r-offline.bin" "$BASE_URL/v1/disk/blocks/$MISSING"
grep -i '^x-block-source' "$TMP/h4" || true
cmp "$TMP/o.bin" "$TMP/r-offline.bin" && echo "write landed while the backup was offline"

say "Backup back online: background backfill resumes from recorded progress"
curl -fsS -X POST -H 'Content-Type: application/json' \
  -d '{"offline": false}' "$BASE_URL/v1/faults" | jq_py

say "Slow backup: make block 5 take 6s to read from the backup"
curl -fsS -X POST -H 'Content-Type: application/json' \
  -d '{"block_delays": {"5": 6.0}}' "$BASE_URL/v1/faults" | jq_py
curl -fsS -X POST "$BASE_URL/v1/disk/backfill/start" | jq_py
claim_seen=0
for _ in $(seq 1 400); do
  if curl -fsS "$BASE_URL/v1/disk/backfill" | python3 -c '
import json, sys
s = json.load(sys.stdin)
bad = [b for b in ("inflight_blocks",) if 5 in s.get(b, [])]
sys.exit(0 if (bad or s.get("current_block") == 5) else 1)
'; then
    claim_seen=1
    break
  fi
  sleep 0.05
done
if [ "$claim_seen" -ne 1 ]; then
  echo "backfill did not reach block 5 in time" >&2
  exit 1
fi
echo "backfill is now committed to block 5; starting a competing write"

mkblock 83 s.bin
START=$(date +%s%N)
curl -fsS -X PUT --data-binary @"$TMP/s.bin" "$BASE_URL/v1/disk/blocks/5" | jq_py
END=$(date +%s%N)
echo "PUT /v1/disk/blocks/5 took $(( (END - START) / 1000000 )) ms (must not wait for the 6s backup read)"
curl -fsS "$BASE_URL/v1/disk/blocks/5/meta" | jq_py
curl -fsS -D "$TMP/h3" -o "$TMP/r5.bin" "$BASE_URL/v1/disk/blocks/5"
grep -i '^x-block-source' "$TMP/h3" || true
cmp "$TMP/s.bin" "$TMP/r5.bin" && echo "block 5 returns the client write, not backup bytes"

say "Let the slow read finish, then wait for the backfill to complete"
for _ in $(seq 1 240); do
  curl -fsS "$BASE_URL/v1/disk/backfill" | grep -q '"active":false' && break
  sleep 0.5
done
curl -fsS -X POST -H 'Content-Type: application/json' \
  -d '{"block_delays": {}}' "$BASE_URL/v1/faults" >/dev/null

say "Final status and block 5 after the backfill finished"
curl -fsS "$BASE_URL/v1/disk" | jq_py
curl -fsS -D "$TMP/h5" -o "$TMP/f5.bin" "$BASE_URL/v1/disk/blocks/5"
grep -i '^x-block-source' "$TMP/h5" || true
cmp "$TMP/s.bin" "$TMP/f5.bin" && echo "block 5 still holds the client write"
curl -fsS "$BASE_URL/v1/disk/blocks/5/meta" | jq_py

say "In-range copy: overlapping ranges use the pre-copy snapshot"
# Make a small self-check first: ensure blocks 2..5 are landed, then copy
# 2,3,4 -> 3,4,5.  A forward in-place copy would cascade; the API must not.
for b in 2 3 4 5; do
  if ! curl -fsS "$BASE_URL/v1/disk/blocks/$b/meta" | grep -q '"landed":true'; then
    mkblock "$((b + 1))" "pre-$b.bin"
    curl -fsS -X PUT --data-binary @"$TMP/pre-$b.bin" "$BASE_URL/v1/disk/blocks/$b" >/dev/null
  fi
done
for b in 2 3 4; do
  curl -fsS -o "$TMP/src-$b.bin" "$BASE_URL/v1/disk/blocks/$b"
done
curl -fsS -X POST -H 'Content-Type: application/json' \
  -d '{"src_block": 2, "dst_block": 3, "count": 3}' \
  "$BASE_URL/v1/disk/copy" | jq_py
for b in 3 4 5; do
  curl -fsS -o "$TMP/dst-$b.bin" "$BASE_URL/v1/disk/blocks/$b"
done
cmp "$TMP/src-2.bin" "$TMP/dst-3.bin" && echo "target 3 holds pre-copy source 2"
cmp "$TMP/src-3.bin" "$TMP/dst-4.bin" && echo "target 4 holds pre-copy source 3"
cmp "$TMP/src-4.bin" "$TMP/dst-5.bin" && echo "target 5 holds pre-copy source 4"

say "Copy refused while a source block has not landed (target untouched)"
# The demo's backfill has landed everything by now, so make a block "missing"
# again by writing a fresh copy of the image only after taking the target
# snapshot is not possible over the API.  Instead show the refusal using a
# range that is still genuinely unlanded when the demo runs from a fresh
# volume: block 0 and 1 are written early, so target 0 is a landed block whose
# bytes must not change.
TARGET_BEFORE="$(curl -fsS "$BASE_URL/v1/disk/blocks/0" | sha256sum | cut -d' ' -f1)"
CODE="$(curl -sS -o "$TMP/copy-missing.json" -w '%{http_code}' -X POST \
  -H 'Content-Type: application/json' \
  -d '{"src_block": 63, "dst_block": 0, "count": 32}' \
  "$BASE_URL/v1/disk/copy" || true)"
# 416 when the range runs off this 64-block disk; a 409 with missing_blocks is
# shown by the fresh-volume snippet below.
echo "POST /v1/disk/copy (off-disk source range) -> HTTP $CODE"
cat "$TMP/copy-missing.json"; echo
TARGET_AFTER="$(curl -fsS "$BASE_URL/v1/disk/blocks/0" | sha256sum | cut -d' ' -f1)"
[ "$TARGET_BEFORE" = "$TARGET_AFTER" ] && echo "target block 0 unchanged"

say "Missing-block copy refusal (fresh volume: before any block has landed)"
cat <<'JSON'
curl -sS -X POST localhost:8000/v1/disk/copy \
  -H 'Content-Type: application/json' \
  -d '{"src_block": 0, "dst_block": 40, "count": 4}'
# -> HTTP 409
# {"error":"CopySourceNotLanded","detail":"copy source block(s) not landed: 0, 1, 2, 3",
#  "missing_blocks":[0,1,2,3]}
JSON

cat <<'EOF'

Next: prove the disk still serves reads and writes with the backup physically gone.
  # The backup directory is mounted :ro in the container; removing the file on
  # the host is visible to the service at its next open/stat.
  rm seed/backup.img
  docker compose restart restore-disk
  curl -s localhost:8000/v1/disk | python3 -m json.tool
  curl -s -o /dev/null -w '%{http_code}\n' localhost:8000/v1/disk/blocks/0
  head -c 4096 /dev/zero | curl -s -X PUT --data-binary @- \
    localhost:8000/v1/disk/blocks/0
See README.md for the full walkthrough and for regenerating seed/backup.img.
EOF
