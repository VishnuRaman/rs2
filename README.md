# RS2

Async streaming for Rust, with keyed state, backpressure strategies, and
resource safety built in.

```toml
[dependencies]
rs2-stream = "0.4"
```

RS2 streams are `RS2Stream<T>` — a boxed `Stream` — and the operators arrive as
extension traits, so you call them as methods. Every operator is suffixed
`_rs2` to avoid colliding with `StreamExt`.

```rust
use rs2_stream::rs2::*;

let total: i32 = from_iter(1..=10)
    .filter_rs2(|n| n % 2 == 0)
    .map_rs2(|n| n * 10)
    .fold_rs2(0, |acc, n| async move { acc + n })
    .await;
assert_eq!(total, 300);
```

**What RS2 adds on top of plain async iteration:** keyed stateful operators
with pluggable storage, bounded buffering with an overflow policy,
bracket-style resource release with exit cases, schema validation, and
connectors. `RS2Stream<T>` is boxed, so each stage costs a heap allocation and
a dynamic dispatch — real on trivial synchronous work, and invisible once the
work is I/O-bound. See [Performance](#performance).

---

## Contents

- [Creating streams](#creating-streams)
- [Transforming](#transforming)
- [Slicing](#slicing)
- [Chunking and grouping](#chunking-and-grouping)
- [Combining](#combining)
- [Time](#time)
- [Parallelism](#parallelism)
- [Backpressure](#backpressure)
- [Errors and retries](#errors-and-retries)
- [Resource safety](#resource-safety)
- [Collecting and metrics](#collecting-and-metrics)
- [Schema validation](#schema-validation)
- [Stateful operations](#stateful-operations)
- [Analytics](#analytics)
- [Pipes](#pipes)
- [Queues](#queues)
- [Connectors](#connectors)
- [Performance](#performance)

---

## Creating streams

These are free functions in `rs2_stream::rs2`, not methods.

| Method | What it does | Example |
|---|---|---|
| `empty` | A stream with no elements | [tick_rs_example](examples/tick_rs_example.rs) |
| `emit` | A stream of exactly one element | [stream_creation_basic](examples/stream_creation_basic.rs) |
| `emit_after` | One element, after a delay | [stream_creation_async](examples/stream_creation_async.rs) |
| `from_iter` | A stream from any `IntoIterator` | [basic_usage](examples/basic_usage.rs) |
| `eval` | One element from a future | [stream_creation_async](examples/stream_creation_async.rs) |
| `repeat` | One value, forever | [stream_creation_infinite](examples/stream_creation_infinite.rs) |
| `tick` | A value at a fixed interval | [tick_rs_example](examples/tick_rs_example.rs) |
| `unfold` | Build a stream from a seed and a step function | [stream_creation_infinite](examples/stream_creation_infinite.rs) |

## Transforming

| Method | What it does | Example |
|---|---|---|
| `map_rs2` | Apply a function to each element | [basic_usage](examples/basic_usage.rs) |
| `filter_rs2` | Keep elements matching a predicate | [basic_usage](examples/basic_usage.rs) |
| `flat_map_rs2` | Map each element to a stream and flatten | [transformations_basic](examples/transformations_basic.rs) |
| `scan_rs2` | Fold, emitting every intermediate accumulator | [accumulating_values](examples/accumulating_values.rs) |
| `fold_rs2` | Reduce the stream to a single value | [accumulating_values](examples/accumulating_values.rs) |
| `eval_map_rs2` | Apply an **async** function to each element, in order | [transformations_async](examples/transformations_async.rs) |
| `eval_tap_rs2` | Run an async side effect per element, passing it through | [fs2_combinators](examples/fs2_combinators.rs) |
| `for_each_rs2` | Run an async effect for every element, discarding output | [processing_elements](examples/processing_elements.rs) |
| `distinct_until_changed_rs2` | Drop consecutive duplicates | [transformations_grouping](examples/transformations_grouping.rs) |
| `distinct_until_changed_by_rs2` | Drop consecutive duplicates by a key function | [transformations_grouping](examples/transformations_grouping.rs) |

## Slicing

| Method | What it does | Example |
|---|---|---|
| `take_rs2` | First `n` elements | [transformations_slicing](examples/transformations_slicing.rs) |
| `skip_rs2` | Discard the first `n` elements | [transformations_slicing](examples/transformations_slicing.rs) |
| `take_while_rs2` | Elements until the predicate first fails | [transformations_slicing](examples/transformations_slicing.rs) |
| `drop_while_rs2` | Discard elements until the predicate first fails | [transformations_slicing](examples/transformations_slicing.rs) |

## Chunking and grouping

| Method | What it does | Example |
|---|---|---|
| `chunk_rs2` | Fixed-size chunks; the final chunk may be short | [chunk_rs2_example](examples/chunk_rs2_example.rs) |
| `chunk_n_rs2` | Fixed-size chunks, with control over whether a short final chunk is emitted | [fs2_combinators](examples/fs2_combinators.rs) |
| `group_adjacent_by_rs2` | Group runs of adjacent elements sharing a key | [processing_stream_of_users](examples/processing_stream_of_users.rs) |
| `group_within_rs2` | Chunks bounded by both a size and a time limit — whichever comes first | [fs2_combinators](examples/fs2_combinators.rs) |
| `sliding_window_rs2` | A moving window of the last `n` elements | [sliding_window_example](examples/sliding_window_example.rs) |
| `batch_process_rs2` | Process the stream in batches with an async function | [batch_process_example](examples/batch_process_example.rs) |

## Combining

| Method | What it does | Example |
|---|---|---|
| `merge_rs2` | Interleave two streams as elements become ready | [transformations_combining](examples/transformations_combining.rs) |
| `merge_either_rs2` | Merge two differently-typed streams, tagging each side | [fs2_combinators](examples/fs2_combinators.rs) |
| `zip_rs2` | Pair elements positionally; stops at the shorter stream | [transformations_combining](examples/transformations_combining.rs) |
| `zip_with_rs2` | Zip, combining each pair with a function | [transformations_combining](examples/transformations_combining.rs) |
| `zip_with_index_rs2` | Pair each element with its 0-based index | [fs2_combinators](examples/fs2_combinators.rs) |
| `interleave_rs2` | Alternate strictly, stopping at the shorter stream | [fs2_combinators](examples/fs2_combinators.rs) |
| `interleave_all_rs2` | Alternate, continuing with whichever stream is longer | [fs2_combinators](examples/fs2_combinators.rs) |
| `interleave_many_rs2` | Round-robin across many streams, dropping them as they finish | [interleave_example](examples/interleave_example.rs) |
| `race_rs2` | Merge two streams as items arrive, preferring the left when both are ready | [transformations_combining](examples/transformations_combining.rs) |
| `par_join_rs2` | Flatten a stream of streams, running up to `n` concurrently | [processing_elements](examples/processing_elements.rs) |
| `prefetch_rs2` | Read ahead into a buffer so the producer runs ahead of the consumer | [processing_stream_of_users](examples/processing_stream_of_users.rs) |

## Time

| Method | What it does | Example |
|---|---|---|
| `throttle_rs2` | Cap the rate, slowing the stream rather than dropping | [stream_lifecycle](examples/stream_lifecycle.rs) |
| `metered_rs2` | Emit at a fixed minimum spacing | [fs2_combinators](examples/fs2_combinators.rs) |
| `debounce_rs2` | Emit only after a quiet period — the last value wins | [timeout_operations](examples/timeout_operations.rs) |
| `sample_rs2` | Emit the most recent value on a fixed tick | [timeout_operations](examples/timeout_operations.rs) |
| `timeout_rs2` | Fail if the gap between elements exceeds a duration | [timeout_operations](examples/timeout_operations.rs) |
| `interrupt_when_rs2` | Stop the stream when a future resolves | [fs2_combinators](examples/fs2_combinators.rs) |

## Parallelism

Picking the right one of these matters more than any other choice in the
library — the wrong one can be **65x slower than doing nothing**. The rule:

| Your work is... | Use | Why |
|---|---|---|
| **I/O-bound** (network, disk, sleep) | `par_eval_map_rs2` | Concurrency on one task is enough; 43x measured at concurrency 64 |
| **CPU-bound and non-trivial** (hashing, parsing, compression) | `map_parallel_rs2` | Needs real threads; 7.5x measured vs sequential |
| **CPU-bound but cheap** (arithmetic, field access) | nothing — leave it sequential | The thread hop costs ~65x the work itself |
| CPU-bound, and you need to bound the threads | `map_parallel_with_concurrency_rs2` | Same, with a ceiling |
| I/O-bound, order does not matter | `par_eval_map_unordered_rs2` | Results as they finish |
| CPU-bound work written as `async` futures | `par_eval_map_spawned_rs2` | Each future gets its own task, so they run on separate worker threads; order is still preserved |

`par_eval_map_rs2` on CPU-bound work is **not** parallel — it is concurrency on
a single task, so it measures the same as sequential (22.97 ms vs 20.83 ms).

| Method | What it does | Example |
|---|---|---|
| `par_eval_map_rs2` | Async function over `n` items concurrently, preserving order | [queue_message_processing](examples/queue_message_processing.rs) |
| `par_eval_map_unordered_rs2` | As above, emitting results as they complete | [processing_elements](examples/processing_elements.rs) |
| `par_eval_map_spawned_rs2` | As above, but each future runs on its own Tokio task | — |
| `map_parallel_rs2` | CPU-bound function across all cores via the blocking pool | [parallel_mapping](examples/parallel_mapping.rs) |
| `map_parallel_with_concurrency_rs2` | CPU-bound across cores, with an explicit concurrency cap | [parallel_mapping](examples/parallel_mapping.rs) |

## Backpressure

RS2 streams are pull-based, so a plain pipeline is **already** paced by its
consumer — you do not need anything here to stop a producer running away. What
these add is a *bounded buffer* so the producer can run ahead, plus a policy for
what happens when it fills.

`Block` is the do-nothing-special policy and is the same operation as
[`prefetch_rs2`](#combining). The lossy policies are the ones you cannot get by
pulling more slowly.

| Method | What it does | Example |
|---|---|---|
| `auto_backpressure_rs2` | Bounded buffer, blocking the producer when it fills | [processing_stream_of_users](examples/processing_stream_of_users.rs) |
| `auto_backpressure_with_rs2` | Bounded buffer with a chosen overflow policy: block, drop oldest, drop newest, or fail | [custom_backpressure](examples/custom_backpressure.rs) |
| `try_auto_backpressure_error_rs2` | Yield `Err(BackpressureError)` instead of blocking or dropping | [backpressure_strategies](examples/backpressure_strategies.rs) |
| `rate_limit_backpressure_rs2` | Rate-limit a `Result` stream to a number of items per interval | [rate_limit_backpressure_example](examples/rate_limit_backpressure_example.rs) |

`Block` preserves every element but paces the producer; the dropping strategies
are ~16x faster and lossy. That is the trade, measured:
`Block` 230.45 ms vs `DropNewest` 14.21 ms for the same 20K-item workload.

## Errors and retries

These live on `RS2ResultStreamExt`, for streams of `Result<T, E>`.

| Method | What it does | Example |
|---|---|---|
| `retry_rs2` | Retry a failing stream a fixed number of times | [error_handling](examples/error_handling.rs) |
| `retry_with_policy_rs2` | Retry with a policy — immediate, fixed delay, or exponential backoff | [error_handling](examples/error_handling.rs) |
| `recover_rs2` | Replace an error with a fallback value | [error_handling](examples/error_handling.rs) |
| `or_else_rs2` | Replace an error with another stream | [error_handling](examples/error_handling.rs) |
| `map_error_rs2` | Transform the error type | [error_handling](examples/error_handling.rs) |
| `handle_error_with_rs2` | Switch to a fallback stream on the first error, ending the source | [error_handling](examples/error_handling.rs) |
| `on_error_resume_next_rs2` | Skip failing elements and keep going | [error_handling](examples/error_handling.rs) |
| `attempt_rs2` | Stop at the first error, keeping it | [error_handling](examples/error_handling.rs) |
| `collect_ok_rs2` | Collect only the successes | [error_handling](examples/error_handling.rs) |
| `collect_err_rs2` | Collect only the failures | [error_handling](examples/error_handling.rs) |

## Resource safety

Acquire, use, release — with release guaranteed even when the consumer walks
away early.

| Method | What it does | Example |
|---|---|---|
| `bracket_rs` | Hold a resource for as long as this stream runs; release it on any exit | [bracket_rs_example](examples/bracket_rs_example.rs) |
| `bracket_case_rs2` | As above, telling the release function *how* it ended | [bracket_case_example](examples/bracket_case_example.rs) |
| `try_bracket_case_rs2` | Bracket a `Result` stream, treating an `Err` as an errored exit | [resource_finalizers](examples/resource_finalizers.rs) |
| `on_finalize_rs2` | Run an async action when the stream ends, however it ends | [resource_finalizers](examples/resource_finalizers.rs) |
| `on_finalize_case_rs2` | As above, distinguishing completion from cancellation | [resource_finalizers](examples/resource_finalizers.rs) |

The exit case is the point: a release that cannot tell completion from
cancellation from failure cannot clean up correctly.

## Collecting and metrics

| Method | What it does | Example |
|---|---|---|
| `collect_rs2` | Collect into any `FromIterator` collection | [collecting_and_metrics](examples/collecting_and_metrics.rs) |
| `collect_vec_with_config_rs2` | Collect into a `Vec` with a configured bound | [collecting_and_metrics](examples/collecting_and_metrics.rs) |
| `try_collect_bounded_rs2` | Collect, failing rather than growing past a limit | — |
| `with_metrics_rs2` | Attach throughput, count, and error metrics to a stream | [collecting_and_metrics](examples/collecting_and_metrics.rs) |
| `with_metrics_sized_rs2` | As above, when you can supply per-item sizes for byte-rate | [collecting_and_metrics](examples/collecting_and_metrics.rs) |

## Schema validation

| Method | What it does | Example |
|---|---|---|
| `with_schema_validation_rs2` | Validate each element against a schema, dropping failures | [kafka_data_pipeline](examples/kafka_data_pipeline.rs) |
| `try_with_schema_validation_rs2` | Validate, yielding `Result` so failures are visible | — |

## Stateful operations

This is what most distinguishes RS2 from the base streaming crates. Each
operator keeps **keyed state** in a pluggable store, so it survives across
elements the way Spark or Flink keyed state does — no external store required.

`stateful_map`, `filter`, and `flat_map` hand your closure a `StateAccess`
handle to read and write freely. `stateful_fold` and `stateful_reduce` instead
manage the accumulator for you, so their closure is a pure
`(state, event) -> state`.

| Method | What it does | Example |
|---|---|---|
| `stateful_map_rs2` | Map with access to per-key state | [stateful_map_example](examples/stateful_map_example.rs) |
| `stateful_filter_rs2` | Filter using per-key state | [stateful_filter_example](examples/stateful_filter_example.rs) |
| `stateful_fold_rs2` | Fold per key; the accumulator is loaded and persisted for you | [state_management_example](examples/state_management_example.rs) |
| `stateful_reduce_rs2` | Reduce per key, with the accumulator managed for you | [stateful_reduce_example](examples/stateful_reduce_example.rs) |
| `stateful_deduplicate_rs2` | Drop repeats of a key within a TTL | [stateful_deduplicate_example](examples/stateful_deduplicate_example.rs) |
| `stateful_window_rs2` | Windowed aggregation per key | [state_management_example](examples/state_management_example.rs) |
| `stateful_window_rs2_advanced` | Windowed aggregation with full window configuration | [state_management_example](examples/state_management_example.rs) |
| `stateful_join_rs2` | Join two streams on a key, with state held per side | [stateful_join_example](examples/stateful_join_example.rs) |
| `stateful_group_by_rs2` | Group by key, carrying state per group | [stateful_group_by_example](examples/stateful_group_by_example.rs) |
| `stateful_group_by_advanced_rs2` | Group by key with explicit group configuration | [stateful_group_by_example](examples/stateful_group_by_example.rs) |
| `stateful_session_rs2` | Track sessions per key, closing them after inactivity | [stateful_session_example](examples/stateful_session_example.rs) |
| `stateful_pattern_rs2` | Detect a sequence of events per key | [stateful_pattern_example](examples/stateful_pattern_example.rs) |
| `stateful_throttle_drop_rs2` | Rate-limit per key, dropping excess events | [stateful_throttle_example](examples/stateful_throttle_example.rs) |

State is kept per key until its `ttl` lapses; the default config sets no
`max_size`, so memory grows with key cardinality unless you bound it. Operators
sharing one custom backend should each set a `StateConfig::namespace`.

State is stored through the `StateStorage` trait, so the backend is
swappable — in-memory is the default, and
[custom_storage_example](examples/custom_storage_example.rs) implements one
from scratch. See also [state_storage_config](examples/state_storage_config.rs) and
[custom_state_config_example](examples/custom_state_config_example.rs) for
tuning TTLs, cleanup intervals, and cardinality limits.

## Analytics

| Method | What it does | Example |
|---|---|---|
| `window_by_time_rs2` | Tumbling windows over event time, with a watermark | [advanced_analytics_example](examples/advanced_analytics_example.rs) |
| `join_with_time_window_rs2` | Join two streams whose events fall within a time window | — |

## Pipes

A `Pipe<I, O>` is a reusable, composable transformation — build it once, apply
it to many streams.

| Item | What it does | Example |
|---|---|---|
| `Pipe::new` | Wrap a function as a reusable pipe | [pipe_basic_usage](examples/pipe_basic_usage.rs) |
| `Pipe::apply` | Run a pipe over a stream | [pipe_basic_usage](examples/pipe_basic_usage.rs) |
| `PipeExt::compose` | Chain two pipes into one | [pipe_composing](examples/pipe_composing.rs) |

## Queues

A bounded or unbounded queue with a stream interface on the read side. Only
`enqueue` is `async` — it is the one operation that can park.

| Item | What it does | Example |
|---|---|---|
| `Queue::bounded` / `Queue::unbounded` | Create a queue | [queue_basic_usage](examples/queue_basic_usage.rs) |
| `enqueue` | Add an item, waiting if the queue is full | [queue_producer_consumer](examples/queue_producer_consumer.rs) |
| `try_enqueue` | Add without waiting; fails when full | [queue_message_processing](examples/queue_message_processing.rs) |
| `dequeue` | Consume the queue as a stream | [queue_basic_usage](examples/queue_basic_usage.rs) |
| `close` | Stop accepting items; buffered items still drain | [queue_producer_consumer](examples/queue_producer_consumer.rs) |

`PriorityQueue<T, P>` adds a two-tier variant: a bounded priority buffer drained
highest-first, ahead of a FIFO overflow queue.

## Connectors

Connectors move streams in and out of external systems through the
`StreamConnector` trait — `from_source`, `to_sink`, `health_check`, `metadata`.

| Item | What it does | Example |
|---|---|---|
| Kafka connector | Produce and consume Kafka topics | [connector_kafka](examples/connector_kafka.rs) |
| `from_source_with_errors` | Consume, surfacing decode failures as `Err` instead of skipping | [kafka_errors_and_commits](examples/kafka_errors_and_commits.rs) |
| `to_sink_with_errors` | Produce, handing back undeliverable items instead of dropping them | [kafka_errors_and_commits](examples/kafka_errors_and_commits.rs) |
| `from_source_manual_commit` | Consume with manual offset commits via a `CommitHandle` | [kafka_errors_and_commits](examples/kafka_errors_and_commits.rs) |
| Writing your own | The full contract, with every `CommonConfig` field honoured | [connector_custom](examples/connector_custom.rs) |

## Performance

Measured on an Apple M3 Max (16 cores), macOS 26.6.2, rustc 1.98.0, release
profile, via Criterion.rs. Baseline saved as `v0.4.0`.
Full tables and analysis are in [PERFORMANCE.md](PERFORMANCE.md).

Reproduce with:

```bash
cargo bench
```

**Read these as ratios, not guarantees.** Absolute timings move with hardware
and load; the relationships between rows are the durable part.

### Core operations

| Operation | 1K items | 10K | 100K | 1M |
|---|---|---|---|---|
| `map_rs2` + `filter_rs2` | 4.5 µs | 41.6 µs | 384.5 µs | 3.82 ms |
| `fold` | 3.7 µs | 36.8 µs | 366.1 µs | 3.66 ms |
| chunk + process | 4.7 µs | 43.9 µs | 446.1 µs | 4.37 ms |

Throughput scales linearly with item count, as it should.

### Concurrency: the biggest lever in the library

`par_eval_map_rs2` gives concurrency on a single task. That is exactly what
I/O-bound work needs, and no help at all for CPU-bound work:

| Concurrency | I/O-bound | CPU-bound |
|---|---|---|
| 1 | 689.91 ms | 16.65 ms |
| 2 | 325.98 ms | 17.41 ms |
| 4 | 158.28 ms | 17.39 ms |
| 8 | 80.53 ms | 17.40 ms |
| 16 | 43.11 ms | 17.14 ms |
| 32 | 24.23 ms | — |
| 64 | 15.94 ms | — |

I/O-bound: **43x faster** at concurrency 64.
CPU-bound: **flat** — 16 concurrent futures on one task is still one thread.

For CPU-bound work reach for `map_parallel_rs2`, which uses the blocking pool:

| Approach (200 CPU-bound items) | Time | vs sequential |
|---|---|---|
| Sequential | 20.83 ms | 1.0x |
| `par_eval_map_rs2` | 22.97 ms | 0.91x |
| `map_parallel_rs2` | 2.76 ms | **7.5x** |

### `map_parallel_rs2`: threads are not free

Dispatching to the blocking pool costs something per batch, so this only wins
once the per-item work is heavy enough to cover it. Below that threshold it is
dramatically worse than doing nothing:

| Per-item work | Sequential | `map_parallel_rs2` | Result |
|---|---|---|---|
| Light — 2000 trivial items | 5.6 µs | 364.4 µs | **65x slower** |
| Medium — 500 items | 639.3 µs | 215.8 µs | 3.0x faster |
| Heavy — 100 items | 10.39 ms | 2.08 ms | 5.0x faster |

The crossover sits between "light" and "medium". If each item is a few
instructions, keep it sequential — the thread hop costs more than the work.

With an explicit cap (`map_parallel_with_concurrency_rs2`):

| Concurrency | Light (2000) | Medium (500) | Heavy (100) |
|---|---|---|---|
| sequential | 5.6 µs | 639.3 µs | 10.39 ms |
| 2 | 575.8 µs | 605.1 µs | 6.20 ms |
| 4 | 380.7 µs | 372.4 µs | 3.86 ms |
| 8 | — | 258.2 µs | 2.15 ms |
| 16 | — | — | 2.06 ms |
| all cores | 364.4 µs | 215.8 µs | 2.08 ms |

Returns flatten past 8 even on heavy work — 5.0x on a 16-core machine, not 16x,
because batching, dispatch, and collection are all serial. Note that a cap of 2
barely beats sequential on medium work (605.1 µs vs 639.3 µs): too few
threads to amortise the dispatch.

### Backpressure strategies

Same 20K-item fast-producer/slow-consumer workload:

| Strategy | Time | Loses data? |
|---|---|---|
| `Block` | 230.45 ms | No |
| `DropOldest` | 14.16 ms | Yes |
| `DropNewest` | 14.21 ms | Yes |

Dropping is ~16x faster than blocking. That is the trade, stated plainly:
throughput or completeness.

### Stateful operations

| Operation | 1K items | 10K items |
|---|---|---|
| `stateful_map_rs2` | 856.9 µs | 8.55 ms |
| `stateful_filter_rs2` | 909.8 µs | 9.27 ms |
| `stateful_fold_rs2` | 794.3 µs | 7.93 ms |
| `stateful_window_rs2` | 207.4 µs | 2.34 ms |

Roughly 800-900 ns per item for the keyed operators, scaling linearly — that is
the cost of a state load and store per event. `stateful_window` is cheaper
because it touches state once per window (ten events here) rather than once
per item.

### Ordered vs unordered

| Workload | Ordered | Unordered |
|---|---|---|
| Uniform, fast | 71.0 µs | 69.6 µs |
| Uniform, slow | 361.4 µs | 354.7 µs |
| Variable latency | 475.0 µs | 470.7 µs |

Under 1.5% apart across all three. Ordering is close to free here, so choose
`par_eval_map_unordered_rs2` for semantics, not for speed.

---

## License

Apache-2.0. See [ContributionGuidelines.md](ContributionGuidelines.md) to
contribute.
