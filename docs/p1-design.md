# Project 1 Design Document

This is an independent self-study implementation of the Fall 2026 public
assignment, rather than a registered student submission. No student identity
or Gradescope certification is claimed.

## Replacer

ARC keeps recent and frequent frame lists and two page-ID ghost lists. A frame
map stores page identity, evictability, and its list class; a page map indexes
ghosts. Iterator maps let cache hits move to the frequent MRU position in
constant time. Ghost hits adjust the recent target using the sizes before
removal, with a minimum adjustment of one and a target clamped to capacity.
A miss trims the appropriate ghost tail according to the course variant.
Eviction walks the preferred list from its LRU end, skips pinned frames, and
falls back to the other list. Remove deletes an evictable frame without making
a ghost. A replacer mutex protects the lists, iterator maps, target and count.
Frame IDs are nonnegative identifiers: the original sample uses frame 7 with
capacity 7, so the replacer does not mistake that label for a buffer index.

## Buffer Pool Manager

The pool mutex protects page-to-frame mappings, the free list, pin transitions,
and replacement decisions. Disk reads and dirty victim writes complete before
a mapping becomes available to another request. Pinning under this mutex
prevents eviction while a caller waits for a frame's shared/exclusive latch.
Page latch acquisition happens after releasing the pool mutex. Safe explicit
flush follows this same order by temporarily pinning an already-resident frame;
it does not fetch missing pages. This avoids waiting on a page latch while
holding a mutex that the existing page owner needs to flush or drop its guard.

Guards own one pin and the appropriate page latch. Move transfers ownership;
drop is idempotent, releases the page latch, then decrements the pin under the
pool mutex and enables eviction only at zero. Mutable access marks the frame
dirty. The dirty flag is atomic because several readers may inspect or flush
it concurrently. Safe flush holds a page latch while writing; unsafe flush
requires the caller to coordinate access to the raw page bytes.

The disk scheduler uses the supplied thread-safe channel and one background
worker. Requests are moved into the channel, processed in queue order, and
completed through their promises. Destruction enqueues the sentinel after
previous work and joins the worker. This provides queued read-after-write
ordering without parallel I/O optimization.

## Memory Footprint

There are N frame headers and N 8192-byte data buffers. The page table, free
list, live ARC maps and iterator maps are O(N). The four ARC lists together
hold at most 2N entries under valid buffer-pool usage. Ghost entries contain
metadata only, with no retained page buffers. Page allocation uses one atomic
counter, so allocating more logical pages does not grow an in-memory registry
for every page in the database.

## Leaderboard Optimizations

No leaderboard-specific optimization is claimed. The remote workflow runs the
original component tests with disabled tests explicitly enabled and a bounded
latency benchmark to check progress and correctness. Its throughput is not an
official leaderboard score.

## AI Usage

Codex inspected the official requirements and generated the ARC implementation,
iterator bookkeeping, remote workflow, design document and independent tests.
Buffer-pool, disk-scheduler and page-guard code was brought from the existing
local edidada/master implementation and reviewed; Codex corrected safe-flush
lock ordering and dirty-flag synchronization. No third-party solution code or
private grader was used. All compilation and runtime validation occur remotely.
