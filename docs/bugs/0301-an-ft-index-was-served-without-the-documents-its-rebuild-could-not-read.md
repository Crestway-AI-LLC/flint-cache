# BUG-0301: an FT index was served without the documents its rebuild could not read (FIXED)

**Status:** **FIXED 2026-12-21.** Found by the error-handling review's area K
sweep (`docs/error-handling-review.md`). Measured on release binaries of
public main `5273bc3a`, 2026-12-21.
**Severity:** high for a fleet that serves `FT.*`: searches answered short
counts and missing hits as if complete, with no error and no log line, until
`flint-vec` next restarted. No stored data is lost.
**Area:** `flint-vec`'s `FT.*` rebuild and backfill (`read_doc` and
`load_chunk` in `crates/flint-vec/src/ftchan.rs`).

## What happens

`flint-vec` keeps its indexes in memory and rebuilds them from the durable
rows and the documents after a restart. For each document it reads the key
back over its channel, and it took **any** error answer to `HGETALL` or
`JSON.GET` for "this key is another type, so not a document". That is right
for `WRONGTYPE`. It is wrong for an error that says nothing about the key,
such as a block the seat cannot read (which answers an error since BUG-0284).
The document was left out, and the index was then marked ready.

The rebuild's own rows were read the same way: an error on the index list was
no indexes, on a definition no such index, on a bucket of the document list no
documents, and on the backfill marker a finished backfill. An error on `PTTL`
indexed a document as one that never expires.

ADR-0017 D3 says a partly loaded index is never served, because a partial
answer is a wrong one. The `VEC.*` half of the rebuild held to it.

## Measured, 2026-12-21

One `--engine rocks` seat, a proxy, `flint-vec --ft`, 2,000 hashes under one
index, flushed to one 266 KB SST:

| | a search counts | said |
|---|---|---|
| `flint-vec` restarted, SST undamaged (control) | 2,000 | |
| eight bytes of the SST overwritten, `flint-vec` restarted | **1,932** | **nothing**; `HGET` answers an error for 36 documents |
| the SST put back, every `HGET` answering again | **1,932** | nothing |
| `flint-vec` restarted once more | 2,000 | |

**A pair that is down does not reach it.** With two pairs and either one
killed while the index rebuilt, the channel's 5 s timeout fired before the
proxy answered, the rebuild waited, and the count was whole once the pair was
back.

## The fix

Only an answer that the key holds another type means "not a document". Any
other error fails that chunk of the rebuild, as the `VEC.*` half's do: the
index keeps answering `-LOADING`, `flint-vec`'s log names the key and the
error, and the next command on the index tries again. Once the rows can be
read, the rebuild finishes without a restart. The same holds for a backfill.
A search that cannot read a hit back now answers an error, where it left the
hit out of the reply (read, not measured).

**Measured after the fix** by `tools/coproc_ft_unreadable_drill.sh` (CORE,
ports 6563 to 6565); on the old build the drill fails at the damaged block.

## What it costs

A seat with a block it cannot read keeps every `FT.*` index of the namespaces
it touches at `-LOADING` until the block is readable, by a failover to a
healthy copy or a repair, where before most of the documents were searchable.
That is D3's choice, and what `VEC.*` already did.
