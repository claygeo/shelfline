# shelfline

A competitor price-collection engine that refuses to publish what it can't prove.

It reads every store's online catalog on a schedule, checks each catalog is complete before anyone sees it, stores every read as an immutable snapshot, and audits what it published against a second source. When a source misbehaves, readers keep the last good snapshot instead of a wrong one.

Rust and PostgreSQL. It runs against a fictional grocery market behind a mock retailer API, so you can run it and break it yourself.

At my day job I build and run production pricing data pipelines. This repository is a clean-room rebuild, on synthetic data, of patterns that held up there. It contains no code, data or names from that job.

## Why it's built this way

A wrong price is worse than a missing one. A gap is visible; a plausible wrong number ends up in somebody's pricing decision. So each stage either produces something it can account for, or refuses and records why.

The failures that matter are the quiet ones. A category that answers HTTP 200 with an empty list. Pagination that stops a page early. A category that keeps answering, just with most of its products missing. None of those raise an error, and all of them look like real price or assortment changes downstream.

## Run it

```sh
docker compose up -d --wait   # Postgres 17 on localhost:5444
export DATABASE_URL=postgres://shelf:shelf@localhost:5444/shelfline
cargo run                     # the demo below
cargo test                    # 16 unit tests + 11 invariant tests against Postgres
```

Any Postgres 14+ works if your user can create schemas: the demo uses its own schema (`shelfline_demo`, dropped and recreated each run), and each test gets a schema of its own.

## What the demo does

Two collection cycles over 24 fictional stores in four chains (5,200 listings). The second cycle injects five faults, one per store, spread across the chains. Output of the second cycle and the audit:

```
== cycle 2: faults injected
scheduler ticked twice: 24 jobs queued, second tick added 0
24 jobs, 4 workers, 1.1s
published 21, rejected 3, transient errors retried 2
live prices by kind: 4684 direct, 251 unresolved, 158 conditional, 107 reference_only

cb-02  fault: 200 + empty dairy
        did:   rejected: category "dairy" is advertised but returned 0 items
        readers see the previous good snapshot, unchanged
fg-02  fault: last page missing
        did:   rejected: category "pantry" promised 61 items, walk returned 50
        readers see the previous good snapshot, unchanged
nm-02  fault: 2 x HTTP 500
        did:   attempt 1: 500, retried; attempt 2: 500, retried; attempt 3: published
        readers see the new snapshot
pd-02  fault: produce lost 70%, totals agree
        did:   rejected: category "produce" has 8 items; recent published runs had up to 27
        readers see the previous good snapshot, unchanged
pd-05  fault: product page disagrees
        did:   attempt 1: published
        readers see the new snapshot

== audit: 955 of 960 sampled direct prices match the product page to the cent, Wilson 95% [98.8%, 99.8%]
23 of 24 stores matched every sampled price
pd-05  35 of 40 exact, Wilson 95% [73.9%, 94.5%]: flag for review
        da1-0023: published 9.50, product page 10.00
        da1-0006: published 3.15, product page 3.65
```

pd-05 is the interesting one. Its catalog is internally consistent, so nothing at collection time can catch it. The audit catches it, and only because results are reported per store: across all stores the match rate is 99.5%, which hides one bad store completely.

The product page price in the mock is a separate field set when the market is generated. It never goes through the pipeline's pricing rules, so a match means the pipeline independently arrived at the same number.

## Architecture

```mermaid
flowchart LR
    S[scheduler<br/>INSERT ... ON CONFLICT DO NOTHING] --> J[(job table<br/>leases + fencing token)]
    J -->|FOR UPDATE SKIP LOCKED| W1[worker]
    J -->|FOR UPDATE SKIP LOCKED| W2[worker]
    W1 --> C[collector<br/>completeness checks]
    W2 --> C
    C -->|HTTP| M[retailer catalog API]
    C -->|catalog or refusal| P{publish txn<br/>fence, per-store lock,<br/>shape check}
    P -->|ok| R[(immutable run<br/>+ observations)]
    R --> H[(store_head<br/>pointer moves)]
    P -->|refused| X[(rejected run<br/>with reason)]
    H --> V[current_price view]
    V --> A[audit<br/>re-read product pages]
    A -->|HTTP| M
```

Postgres is the queue, the store and the lock. There is no Redis and no queue library: one service to back up, and every piece of state is a `select` away.

## Invariants, and the test that holds each one

| Invariant | How | Test in [`tests/invariants.rs`](tests/invariants.rs) |
|---|---|---|
| A slot is scheduled once, however many times the scheduler ticks | unique `(store, kind, slot)` + `ON CONFLICT DO NOTHING` | `a_second_scheduler_tick_books_nothing` |
| Concurrent workers never take the same job | claim is one `UPDATE ... WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED)` | `concurrent_workers_never_claim_the_same_job` (8 claimers, 50 jobs) |
| A dead worker's job is picked up again | leases expire; an expired lease is claimable; the renewer is aborted if its worker task dies | `a_crashed_workers_job_is_reclaimed_and_the_stale_worker_cannot_publish_even_with_the_same_name` |
| A worker that stalled past its lease cannot overwrite the one that took over | publish, reject and retry each lock the job row and check owner, live lease and the fencing token (the attempt number the claim returned) | same test: both workers use the same owner name |
| The head never moves backwards | publishes for one store are serialized; a job older than the current head's job is recorded as superseded | `the_head_never_moves_backwards` |
| An advertised category that answers 200 with no items is refused | collector check | `an_empty_200_category_is_rejected_and_readers_keep_the_last_good_snapshot` |
| A walk that returns fewer items than the source declared is refused | per-category item count must equal the declared total; page metadata must agree across pages | `a_missing_last_page_is_rejected` |
| A category that loses more than half its items is refused, even when its totals agree | shape check against the largest count in the last 5 published runs, inside the publish transaction | `a_consistent_but_collapsed_category_is_caught_by_history`, `a_collapse_stays_refused_on_every_cycle` |
| Transient errors retry with exponential backoff, then stop | attempts and `max_attempts` on the job row | `transient_errors_retry_with_backoff_then_give_up` |
| Published snapshots never change | row triggers reject `UPDATE`/`DELETE` on `run`, `observation`, `run_shape`; statement triggers reject `TRUNCATE` | `published_snapshots_cannot_be_edited` |
| Readers see a whole snapshot or the previous one, never half | run, observations and head pointer are written in one transaction | `readers_see_whole_snapshots_only` (a reader polls while three cycles publish) |
| Money is exact | integer cents parsed from the decimal token; JSON parsed with `arbitrary_precision` | `money::tests::exact_where_floats_are_not` |

The fence was checked against a broken build: with the fencing-token comparison removed, the same-name stale-worker test fails.

## Decisions worth explaining

**Integer cents, from the token.** `(4.35 * 100.0) as i64` is `434`. Prices here never pass through a float: the JSON parser keeps the number's original text and [`money.rs`](src/money.rs) turns `"4.35"` into `435`. A price with three decimal places is refused rather than rounded, because it means the source changed shape.

**Four price kinds instead of one number.** A listing has a regular price, maybe a sale quote, maybe an offer that should explain the sale. [`pricing.rs`](src/pricing.rs) decides in one place: `direct` (what a shopper pays for one unit, including a sale the offer arithmetic reproduces under either common rounding rule), `conditional` (bundle only), `reference_only` (no usable regular price), `unresolved` (a sale nothing explains). Unexplained numbers are kept, but never counted as `direct`.

**Immutable runs and a head pointer.** Each read of a store is written once. Readers see whichever run the store's head points at, and the head only moves inside the transaction that wrote a run that passed every check. A failed or refused read can't degrade what's already published, and every published number traces back to one run.

**A fencing token, not just a lease.** A lease says "this job is mine until T". A worker can still wake up after T, unaware it lost the job, and if the next worker has the same name (two copies of one service) a name check passes. The claim returns the job's attempt number, every reclaim increments it, and every write that ends a job must present it.

**Reject vs retry.** A 500 or a timeout is the source having a bad moment: retry with backoff. An incomplete catalog is the source telling you something is wrong: record a rejected run with the reason and don't retry, because retrying a broken category produces the same broken category.

**The shape baseline is the recent maximum.** Comparing only with the last published run lets a category be walked down in steps that each look modest (60, 31, 16, 8). Comparing with the largest count in the last five published runs catches that, and rejected runs never become the baseline.

**An audit that can't confirm itself.** The audit re-reads sampled prices from each item's product page and compares to the cent. It never re-runs the pipeline's own pricing rules over the source; an audit that recomputes what the pipeline computed only agrees with itself. Results carry a Wilson interval because per-store samples are small: 10 of 10 exact supports a lower bound near 72%, not 100%.

## Limits

- The shape check needs history. On a store's first run there's no baseline, so a collapsed category would publish. Categories under 10 items aren't judged, a drop of exactly half passes, and new categories aren't checked.
- Detection is per store. A chain-wide change that halves every store at once looks like a real assortment change by shape alone; that needs a second signal.
- The mock retailer is generous: one API shape, no rate limits, no bot protection, no layout changes. Real collectors spend much of their code on exactly those.
- The demo runs its workers as tasks in one process. Claims, leases and fencing live in Postgres, so separate processes work the same way, but nothing here runs them on separate machines.

## What I'd add at scale

Per-host rate limits in the claim query; a retention sweep that keeps full rows for days and changes forever; a health check that alerts on data age and on stores that stopped advancing, not just process liveness; and a release gate that walks the published data after every deploy and checks it against an independent query.

## Layout

```
src/money.rs      integer cents, parsed from the decimal token
src/pricing.rs    what a listed price means
src/collect.rs    catalog walk + completeness checks
src/db.rs         job queue, leases, fencing, publish/reject/retry, shape check
src/worker.rs     claim, collect, then publish, reject or retry
src/audit.rs      second-source audit with Wilson intervals
src/market.rs     the fictional grocery market
src/mock.rs       mock retailer API with switchable faults
migrations/       schema, immutability triggers, current_price view
tests/            one test per invariant
```

MIT licensed.
