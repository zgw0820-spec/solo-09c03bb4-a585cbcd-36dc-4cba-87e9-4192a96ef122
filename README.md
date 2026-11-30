# Restore Disk Service

A FastAPI service that exposes a single disk image for **4 KiB block reads and
writes while a backup is still being copied**. The backup is a read-only RAW
image; the new disk is a writable RAW file of the same length. Which blocks
have already landed is tracked in SQLite, and a background worker fills the
remaining blocks from the backup.

The service is designed for the failure the real workload has: backups are slow
or intermittently unavailable, but clients need to use the new disk immediately.

## Guarantees

| Requirement | How it is met |
| --- | --- |
| Read/write the new disk before the backup is fully copied | Each block is served from the restore disk if landed, otherwise straight from the backup. Untouched blocks are not "landed" even though the sparse disk file reads as zeroes. |
| 4 KiB whole-block I/O | Every GET returns exactly 4096 bytes; every PUT must contain exactly 4096 bytes. Partial bodies are rejected with HTTP 400. |
| New disk is the same length as the backup | Length is resolved at startup (see [Geometry](#geometry)) and the disk is created/truncated to that size. |
| Landed blocks are stored in SQLite | `blocks(block_id, generation, source, updated_at)` in `/state/state.db` (WAL, `synchronous=FULL`). A write of all zeroes is recorded like any other write. |
| Missing blocks are read from the backup | A GET for a non-landed block streams the backup block and tags the response `X-Block-Source: backup`. |
| Background backfill with progress | `POST /v1/disk/backfill/start`, `GET /v1/disk/backfill`, `POST /v1/disk/backfill/stop`. |
| A slow backup read must not block a new write to the same block; late backup data must not clobber it | The backfill claims a block, reads the backup **without any block lock**, then re-validates under the block's stripe lock. A client write takes the stripe lock, stores the block and invalidates the claim; the late backup read then sees its claim gone and is discarded. |
| Backup unavailable → missing-block reads fail, writes still land | Reads of non-landed blocks return HTTP 503 `BackupUnavailable`; PUTs never touch the backup. |
| Resume after backup returns or after restart | Landed block IDs are durable in SQLite. Startup re-reads them, and the worker retries with `BACKFILL_RETRY_SECONDS` while the backup is down. |
| Fully landed disk works with the backup removed, across restarts | Once every block is landed, reads and writes only touch the restore disk; geometry is recovered from the disk file itself. |

## Layout

```
app/
  main.py      FastAPI app + lifespan (engine created/closed once)
  api.py       HTTP routes, request validation, error mapping
  engine.py    block read/write rules, in-range copy, striping, backfill worker, claims
  disk.py      fixed-size RAW disk, positioned read/write, optional fsync
  backup.py    read-only backup access, availability probe, fault injection
  store.py     SQLite schema, landed-block operations, copy intent/recovery
  config.py    environment settings
  seed.py      deterministic backup image generator for demos
tests/
  test_engine.py   geometry, persistence, offline backup, resume, restart
  test_races.py    slow read vs. write, late-arrival discard, stress
  test_copy.py     in-range copy: missing source, overlap, concurrency, crash
  test_api.py      HTTP contract, status codes, error payloads
scripts/demo.sh    end-to-end demo (copy, slow read, backup offline)
```

## Run with Docker Compose

```bash
docker compose up -d --build
curl -s localhost:8000/v1/disk | python3 -m json.tool
./scripts/demo.sh
```

Compose has two services:

* `seed` — runs once, writes a 64-block (256 KiB) deterministic backup to
  `./seed/backup.img` with mode `0444`, then exits.
* `restore-disk` — the API on port 8000. `./seed` is mounted **read-only**;
  the restore disk and SQLite state live in the named volume
  `restore-state` and survive `docker compose restart`.

`seed` only writes the image if it is missing, so a backup you deliberately
delete is not silently recreated by a restart. To get a fresh demo, remove the
volume and the seed file:

```bash
docker compose down -v
rm -f seed/backup.img
docker compose up -d --build
```

### Fully-restored-without-backup check

```bash
# after a backfill has completed (GET /v1/disk shows "fully_landed": true)
rm seed/backup.img
docker compose restart restore-disk
curl -s localhost:8000/v1/disk | python3 -m json.tool   # backup.available == false
curl -s -o /dev/null -w '%{http_code}\n' localhost:8000/v1/disk/blocks/0   # 200
curl -s -o /dev/null -w '%{http_code}\n' localhost:8000/v1/disk/blocks/0/meta
# write and read back a whole block
head -c 4096 /dev/zero | curl -s -X PUT --data-binary @- localhost:8000/v1/disk/blocks/0
```

## API

All paths are under `/v1`. Interactive docs: `http://localhost:8000/docs`.

| Method | Path | Purpose |
| --- | --- | --- |
| GET | `/healthz` | Liveness. |
| GET | `/disk` | Geometry, landed block count, backup availability, backfill summary. |
| GET | `/disk/blocks/{id}` | Read one 4096-byte block. Headers: `X-Block-Source: disk\|backup`. 503 if not landed and backup unavailable; 416 if out of range. |
| PUT | `/disk/blocks/{id}` | Write one 4096-byte block. Optional `?offset=` must match `id * 4096`. Returns `{"block", "written_bytes", "landed", "source"}`. |
| GET | `/disk/blocks/{id}/meta` | Landing diagnostics: `landed`, generation, source, timestamp. |
| POST | `/disk/copy` | Copy 1–32 whole blocks inside the disk. Body `{"src_block", "dst_block", "count"}`. 409 + `missing_blocks` if any source block has not landed (target untouched); 416 if a range runs off the disk. |
| POST | `/disk/backfill/start` | Start the background fill. 409 if already running. |
| GET | `/disk/backfill` | Progress: state, current block, inflight blocks, counts, ratio. |
| POST | `/disk/backfill/stop` | Request cancellation. 409 if not running. |
| GET/POST | `/faults` | Demo-only fault injection. POST requires `ENABLE_FAULTS=true`. |

Error responses are JSON: `{"error": "<ClassName>", "detail": "..."}`.

### In-range copy

`POST /v1/disk/copy` copies whole 4 KiB blocks **inside** the restore disk
(for example, moving a boot record before re-partitioning). It does not read
the backup and does not accept a byte range: the unit is the block.

```bash
# Copy blocks 2,3,4 to blocks 3,4,5 (ranges overlap on purpose).
curl -sS -X POST localhost:8000/v1/disk/copy \
  -H 'Content-Type: application/json' \
  -d '{"src_block": 2, "dst_block": 3, "count": 3}'
```

```json
{"source_block":2,"target_block":3,"count":3,"copied_bytes":12288,
 "source_blocks":[2,4],"target_blocks":[3,5]}
```

Semantics:

* `count` is 1–32 blocks; a larger request is rejected with HTTP 422. A range
  outside the disk is 416.
* **Source must be landed.** If any source block has not landed (its bytes
  would otherwise come from the backup), the whole copy is refused with HTTP
  409 and the missing block numbers, and the target is left byte-for-byte
  unchanged. Wait for the backfill (or write the blocks) and retry.
* **Overlap uses a snapshot.** All source bytes are read before any target
  byte is written, so every target block receives the source range as it was
  at one instant — `src=2,dst=3` does not cascade.
* **Writes cannot interleave.** The copy holds the stripe locks of every
  source *and* target block until it commits. A `PUT` that overlaps either
  range waits and then runs strictly before or strictly after the whole copy.
  Blocks outside both ranges are unaffected.
* **Backfill cannot clobber.** The copy invalidates in-flight claims for the
  target blocks; a late backup read re-checks under the target's stripe lock
  and is discarded, exactly like the write-vs-backfill race.
* **Atomic commit.** The target bytes are written, then the landed rows and the
  removal of the copy intent are committed in a single SQLite transaction.
  Once the call returns 200, a restart reads the new bytes from the disk.
* **Crash safety.** The intent is persisted, with a pre-image of the target
  blocks that were landed, *before* the first target byte. If the process dies
  before the commit, the next start rewrites those blocks from the pre-image
  and drops the intent, so an uncommitted copy is fully reverted; a committed
  one is untouched. (If the target block was never landed, the backup is still
  authoritative and the block is left as it was.)

Example refusal against a fresh volume whose blocks have not been filled yet:

```bash
curl -sS -i -X POST localhost:8000/v1/disk/copy \
  -H 'Content-Type: application/json' \
  -d '{"src_block": 0, "dst_block": 40, "count": 4}'
# HTTP/1.1 409 Conflict
# {"error":"CopySourceNotLanded",
#  "detail":"copy source block(s) not landed: 0, 1, 2, 3",
#  "missing_blocks":[0,1,2,3]}
```

### Demo: slow backup read vs. competing write

`POST /v1/faults {"block_delays": {"5": 6.0}}` makes the backup read for block
5 sleep for six seconds. Then:

1. Start a backfill. It claims block 5 and blocks inside the read.
2. `PUT /v1/disk/blocks/5` with a client payload. It returns in tens of
   milliseconds — it never waits for the backup.
3. When the six-second read finishes, the worker re-checks its claim, finds it
   invalidated, and discards the backup bytes. `GET .../blocks/5/meta` shows
   `"source": "write"` and `generation` unchanged; a later read still returns
   the client bytes.

`scripts/demo.sh` performs exactly this and asserts the timings and contents.

### Demo: backup offline

`POST /v1/faults {"offline": true}` (or simply delete the backup file) makes
backup reads fail. A GET of a non-landed block returns:

```json
{"error": "BackupUnavailable", "detail": "block 2 has not landed ... backup is unavailable: ..."}
```

PUTs to the same and other blocks still succeed and are recorded in SQLite.
With `BACKFILL_AUTO_RESUME=true`, a started backfill sits in
`waiting_for_backup` and resumes by itself when the backup becomes readable
again (`{"offline": false}` or the file returns). After a restart it resumes
from the durable landed set — it never refetches blocks it already has.

## Geometry

The disk length is chosen at startup in this order:

1. `DISK_SIZE_BYTES`, if set (Compose sets it to the seeded backup length);
2. otherwise an existing restore disk file;
3. otherwise the backup image length.

An existing disk outranks the backup so the service can start with the backup
gone (the fully-restored case). The length is stored in SQLite; if a later
start resolves a different length the service refuses to start instead of
serving mixed geometry. Lengths must be multiples of 4096.

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `STATE_DIR` | `/data` | Base directory for the paths below. |
| `DISK_PATH` | `$STATE_DIR/disk.img` | Writable restore disk. |
| `DB_PATH` | `$STATE_DIR/state.db` | SQLite state. |
| `BACKUP_PATH` | `$STATE_DIR/backup.img` | Read-only backup image. |
| `DISK_SIZE_BYTES` | unset | Explicit geometry. |
| `FSYNC` | `true` | fsync each block write. |
| `BACKFILL_AUTO_RESUME` | `true` | Start a backfill on boot if work remains. |
| `BACKFILL_RETRY_SECONDS` | `1` | Delay before retrying an unavailable backup. |
| `ENABLE_FAULTS` | `false` | Enables `POST /v1/faults`. |
| `FAULT_BACKUP_READ_DELAY_MS` | `0` | Static base delay per backup read. |
| `FAULT_SLOW_BACKUP_BLOCKS` | unset | Static per-block delays, e.g. `5:6.0,9:0.5`. |
| `LOG_LEVEL` | `INFO` | Log verbosity. |

## Design notes

* **Sparse disk vs. landed blocks.** The disk file is created with
  `ftruncate`, so unwritten regions read as zeroes. A block only counts as
  landed when a write or backfill stored it *and* SQLite recorded it. This is
  what makes "a write of zeroes is still a write" true and what lets a restart
  know exactly what is safe to use without the backup. It is also why the copy
  refuses a non-landed source rather than copying zeroes.
* **Stripe locks, not one global lock.** 1024 per-block stripe locks let
  unrelated blocks proceed concurrently. The expensive backup read happens
  outside all of them. The state lock only guards the small in-memory claim map
  and status counters.
* **Claim-token invalidation.** Each backfill read carries a token. A client
  write deletes the token while holding the stripe lock for the block. The
  worker re-checks the token under the same stripe lock before writing. That
  ordering is the whole late-arrival guarantee — there is no timing assumption.
* **Backup reads are re-opened every time.** `os.open(..., O_RDONLY)` per read
  means an unmounted/renamed file is detected immediately, and the backup is
  never writable through this process.
* **SQLite durability before acknowledging.** `mark_landed` runs in autocommit
  with `synchronous=FULL` inside the stripe lock, so a successful POST/GET
  reflects a durable record. The in-range copy is the one multi-block unit: its
  landed rows and the removal of its intent share one `BEGIN IMMEDIATE`
  transaction, and the intent (with a pre-image of the previously landed
  target blocks) is itself committed before the first target byte is written.
  A leftover intent at startup therefore means "this copy did not commit", and
  the next start reverts the target range.

## Tests

```bash
python3 -m pytest -q          # 47 tests
```

`requirements-dev.txt` pins the versions used for the run (`pytest`, `httpx`).
Coverage: block-size validation, zero-write landing, persistence across
restart, backup missing/short, backfill completion and pause/resume, restart
resume, fully-landed-without-backup, the slow-read/write race (timed), the
stress race, shutdown during a slow read, the HTTP contract
(200/400/409/416/503), and the in-range copy (missing source → 409 with
`missing_blocks`, target unchanged; forward and backward overlap; a concurrent
overlapping write waits for the copy; a late backfill read is discarded;
concurrent copies are serialised and never tear a block; committed copy
survives restart; an uncommitted copy is reverted at restart; a failed commit
reverts immediately).

## Known limitations

* Single-process server: stripe locks and claims are in memory. Scaling out
  would need a per-block lease row in SQLite (or an external lock) so multiple
  workers do not fight over the same block; the late-arrival check would then
  compare a persisted generation rather than an in-memory token.
* Backfill is sequential by block. Reading several blocks in parallel would speed
  up a healthy backup but make the write-vs-backfill interleaving harder to
  reason about; the current design favours the clear guarantee.
* Writes update the whole block only. There is no read-modify-write partial
  block API by design. The copy is also whole-block only and in-range (source
  and target on the same disk); it never reads the backup.
* The copy is serialised against other copies by one in-process lock. Two
  processes sharing the same SQLite file would serialise their SQLite commit
  but not their disk writes; the intent check would then refuse the second
  copy rather than corrupt it.
* No authentication or TLS; this is an internal single-disk service.
* fsync is per block, which is correct but slow for bulk writes.
* `GET /disk` counts rows in `blocks` on every call; fine for modest disks, but
  a very large disk would want a maintained counter.
