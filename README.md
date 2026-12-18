# shelfline

A competitor price-collection engine that fails closed.

It reads every store's online menu on a schedule, proves each menu is complete before anyone sees it, stores every read as an immutable snapshot, and audits what it published against a second source. When a source misbehaves, readers keep the last good snapshot instead of seeing a wrong one.

Rust, PostgreSQL, about 2,000 lines including tests. Everything runs against a fictional grocery market behind a mock retailer API, so you can run it and break it yourself.

**Where this comes from.** At my day job I build and run a system like this in production for a retail pricing team. This repository is a clean-room rebuild of the patterns that held up there, written from scratch on synthetic data. It contains no code, data or names from that job.

## The one idea

A wrong price is worse than a missing one. A gap is visible. A plausible wrong number ends up in somebody's pricing decision. So every stage either produces something it can prove, or refuses and says why.

The dangerous failures are the quiet ones. A scraper that gets HTTP 200 and an empty list. Pagination that stops one page early. A category that keeps answering, just with 70% of its products missing. None of those throw an error, and all of them look like real price or assortment changes downstream.

## Run it

```sh
docker compose up -d        # Postgres 17 on localhost:5444
export DATABASE_URL=postgres://shelf:shelf@localhost:5444/shelfline
cargo run                   # the demo below
cargo test                  # 14 unit tests + 9 invariant tests against Postgres
```

Any Postgres 14+ works; the demo creates and drops its own schema, and each test gets a schema of its own.

## What the demo does

Two collection cycles over 24 fictional stores (5,200 listings). The second cycle injects five faults that real menu APIs produce. Output, unedited:

```
== cycle 2: faults injected
scheduler ticked twice: 24 jobs queued, second tick added 0
24 jobs, 4 workers, 0.5s
published 21, rejected 3, transient errors retried 2

cb-02  fault: 200 + empty dairy
        did:   rejected: category "dairy" is advertised but returned 0 items
        readers see the previous good snapshot, unchanged
cb-03  fault: last page missing
        did:   rejected: category "pantry" promised 42 items, walk returned 25
        readers see the previous good snapshot, unchanged
cb-04  fault: 2 x HTTP 500
        did:   attempt 1: 500, retried; attempt 2: 500, retried; attempt 3: published
        readers see the new snapshot
cb-05  fault: produce lost 70%, totals agree
        did:   rejected: category "produce" fell from 57 to 17 items since the last published run
        readers see the previous good snapshot, unchanged
cb-06  fault: product page disagrees
        did:   attempt 1: published
        readers see the new snapshot

== audit: 954 of 960 sampled direct prices match the product page to the cent, Wilson 95% [98.6%, 99.7%]
23 of 24 stores matched every sampled price
cb-06  34 of 40 exact, Wilson 95% [70.9%, 92.9%]: flag for review
        pr3-0062: published 4.15, product page 4.65
        da3-0015: published 2.29, product page 2.79
```

cb-06 is the interesting one. Its menu is internally consistent, so nothing at collection time can catch it. The audit can, and only because it is reported per store: across all stores it is 99%, which hides one bad store completely.

## Architecture

```mermaid
flowchart LR
    S[scheduler<br/>INSERT ... ON CONFLICT DO NOTHING] --> J[(job table<br/>leases)]
    J -->|FOR UPDATE SKIP LOCKED| W1[worker]
    J -->|FOR UPDATE SKIP LOCKED| W2[worker]
    W1 --> C[collector<br/>completeness proof]
    W2 --> C
    C -->|HTTP| M[retailer menu API]
    C -->|menu or refusal| P{publish txn<br/>lease fence + shape check}
    P -->|ok| R[(immutable run<br/>+ observations)]
    R --> H[(store_head<br/>pointer flip)]
    P -->|refused| X[(rejected run<br/>with reason)]
    H --> V[current_price view]
    V --> A[audit<br/>re-read product pages]
    A -->|HTTP| M
```

Postgres is the queue, the store and the lock. There is no Redis and no queue library: one service to back up, and every piece of state is a `select` away.

## Invariants, and the test that holds each one

| Invariant | How | Test |
|---|---|---|
| A slot is scheduled once, however many times the scheduler ticks | unique `(store, kind, slot)` + `ON CONFLICT DO NOTHING` | `a_second_scheduler_tick_books_nothing` |
| Concurrent workers never take the same job | claim is one `UPDATE ... WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED)` | `concurrent_workers_never_claim_the_same_job` (8 workers, 50 jobs) |
| A dead worker's job is picked up again | leases expire; an expired lease is claimable | `a_crashed_workers_job_is_reclaimed_and_the_stale_worker_cannot_publish` |
| A worker that stalled past its lease cannot overwrite the worker that took over | every write that ends a job locks the job row and checks owner and lease first | same test |
| An advertised category that answers 200 with no items is refused | completeness proof in the collector | `an_empty_200_category_is_rejected_and_readers_keep_the_last_good_snapshot` |
| A walk that returns fewer items than the source promised is refused | item count must equal the declared total, page by page | `a_missing_last_page_is_rejected` |
| A category that quietly loses most of its items is refused, even when its totals agree | shape check against the last published run, inside the publish transaction | `a_consistent_but_collapsed_category_is_caught_by_history` |
| Transient errors retry with backoff, then stop | attempts and `max_attempts` on the job row | `transient_errors_retry_with_backoff_then_give_up` |
| Published snapshots never change | triggers reject `UPDATE` and `DELETE` on `run` and `observation` | `published_snapshots_cannot_be_edited` |
| Readers see a whole snapshot or the previous one, never half | run, observations and head pointer are written in one transaction | `readers_see_whole_snapshots_only` |
| Money is exact | integer cents parsed from the decimal token; JSON parsed with `arbitrary_precision` | `money::tests::exact_where_floats_are_not` |

The integration tests are in [`tests/invariants.rs`](tests/invariants.rs). They were checked against a broken build: with the lease fence removed, the stale-worker test fails.

## Decisions worth explaining

**Integer cents, from the token.** `(4.35 * 100.0) as i64` is `434`. Prices here never pass through a float: the JSON parser keeps the number's original text and [`money.rs`](src/money.rs) turns `"4.35"` into `435`. A price with three decimal places is refused, not rounded, because it means the source changed shape.

**Four price kinds instead of one number.** A listing has a regular price, maybe a sale quote, maybe an offer that should explain the sale. [`pricing.rs`](src/pricing.rs) decides in one place: `direct` (what a shopper pays for one unit, including a sale the offer arithmetic reproduces under either rounding convention), `conditional` (bundle only), `reference_only` (no usable regular price), `unresolved` (a sale nothing explains). Unexplained numbers are kept and shown, but never counted as `direct`.

**Immutable runs and a head pointer.** Each read of a store is written once. What readers see is whichever run the store's head points at, and the head only moves inside the transaction that wrote a run that passed every check. A failed or refused read cannot degrade what is already published, and every published number traces back to one run.

**Reject vs retry.** A 500 or a timeout is the source having a bad moment: retry with backoff. An incomplete menu is the source telling you something wrong: record a rejected run with the reason and don't retry, because retrying a broken category just produces the same broken category.

**An audit that cannot confirm itself.** The audit re-reads sampled prices from each item's product page and compares to the cent. It never re-runs the pipeline's own pricing rules over the source, because an audit that recomputes what the pipeline computed only agrees with itself. Results carry a Wilson interval because samples per store are small: 10 of 10 exact supports a lower bound near 72%, not 100%.

## Limits, honestly

- The shape check needs history. On a store's first run there is no baseline, so a collapsed category would publish. The test documents this.
- Detection is per category and per store. A chain-wide change that halves every store at once is indistinguishable from a real assortment change by shape alone; that needs a second signal.
- The mock retailer is generous: one API, no rate limits, no bot protection, no layout changes. Real collectors spend most of their code on exactly those.
- One process runs the demo's workers as tasks. The queue is built for separate processes (claims and leases live in Postgres), but nothing here runs them on separate machines.

## What I'd add at scale

Per-host rate limits in the claim query; a retention sweep that keeps full rows for days and changes forever; a health check that alerts on data age and on stores that stopped advancing, not just on process liveness; and a release gate that walks the published pages after every deploy and checks them against an independent query.

## Layout

```
src/money.rs      integer cents, parsed from the decimal token
src/pricing.rs    what a listed price means
src/collect.rs    menu walk + completeness proof
src/db.rs         job queue, leases, fence, publish/reject, shape check
src/worker.rs     claim, collect, then publish, reject or retry
src/audit.rs      second-source audit with Wilson intervals
src/market.rs     the fictional grocery market
src/mock.rs       mock retailer API with switchable faults
migrations/       schema, immutability triggers, current_price view
tests/            one test per invariant
```

MIT licensed.
