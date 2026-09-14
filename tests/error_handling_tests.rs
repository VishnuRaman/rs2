use futures_util::stream::StreamExt;
use rs2_stream::error::RetryPolicy;
use rs2_stream::rs2::*;
use std::time::{Duration, Instant};
use tokio::runtime::Runtime;

#[test]
fn test_retry_with_policy_immediate() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        // Create a rs2_stream with errors
        let stream = from_iter(vec![Ok(1), Err("error1"), Ok(3), Err("error2"), Ok(5)]);

        // Create a retry policy
        let policy = RetryPolicy::Immediate { max_retries: 2 };

        // Apply the retry policy with a rs2_stream factory
        let result = stream
            .retry_with_policy_rs2(policy, || {
                from_iter(vec![Ok(1), Err("error1"), Ok(3), Err("error2"), Ok(5)])
            })
            .collect::<Vec<_>>()
            .await;

        // The retry_with_policy function yields all items from all attempts
        // First attempt: Ok(1), Err("error1")
        // Second attempt: Ok(1), Err("error1")
        // Third attempt: Ok(1), Err("error1")
        // Since we hit max_retries, we stop
        assert_eq!(
            result,
            vec![
                Ok(1),
                Err("error1"), // First attempt
                Ok(1),
                Err("error1"), // Second attempt
                Ok(1),
                Err("error1"), // Third attempt
            ]
        );
    });
}

#[test]
fn test_retry_with_policy_fixed_delay() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        // Create a rs2_stream with errors
        let stream = from_iter(vec![Ok(1), Err("error1"), Ok(3)]);

        // Create a retry policy with a fixed delay
        let delay = Duration::from_millis(100);
        let policy = RetryPolicy::Fixed {
            max_retries: 1,
            delay,
        };

        // Measure the time it takes to process the rs2_stream with retries
        let start = Instant::now();
        let result = stream
            .retry_with_policy_rs2(policy, || from_iter(vec![Ok(1), Err("error1"), Ok(3)]))
            .collect::<Vec<_>>()
            .await;
        let elapsed = start.elapsed();

        // The retry_with_policy function yields all items from all attempts
        // First attempt: Ok(1), Err("error1")
        // Second attempt: Ok(1), Err("error1")
        assert_eq!(
            result,
            vec![
                Ok(1),
                Err("error1"), // First attempt
                Ok(1),
                Err("error1"), // Second attempt
            ]
        );

        // Verify that the delay was applied
        assert!(
            elapsed.as_millis() >= 100,
            "Expected delay of at least 100ms"
        );
    });
}

#[test]
fn test_map_error() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        // Create a rs2_stream with errors
        let stream = from_iter(vec![Ok(1), Err("error1"), Ok(3), Err("error2")]);

        // Map errors to a different type
        let result = stream
            .map_error_rs2(|e| format!("Mapped: {}", e))
            .collect::<Vec<_>>()
            .await;

        assert_eq!(
            result,
            vec![
                Ok(1),
                Err("Mapped: error1".to_string()),
                Ok(3),
                Err("Mapped: error2".to_string()),
            ]
        );
    });
}

#[test]
fn test_or_else() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        // Create a rs2_stream with errors
        let stream = from_iter(vec![Ok(1), Err("error1"), Ok(3), Err("error2")]);

        // Replace errors with fallback values
        let result = stream
            .or_else_rs2(|e| match e {
                "error1" => 42,
                "error2" => 43,
                _ => 0,
            })
            .collect::<Vec<_>>()
            .await;

        assert_eq!(result, vec![1, 42, 3, 43]);
    });
}

#[test]
fn test_collect_ok() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        // Create a rs2_stream with errors
        let stream = from_iter(vec![Ok(1), Err("error1"), Ok(3), Err("error2"), Ok(5)]);

        // Collect only successful values
        let result = stream.collect_ok_rs2().collect::<Vec<_>>().await;

        // Should contain a single Vec with all successful values
        assert_eq!(result, vec![vec![1, 3, 5]]);
    });
}

#[test]
fn test_collect_err() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        // Create a rs2_stream with errors
        let stream = from_iter(vec![Ok(1), Err("error1"), Ok(3), Err("error2"), Ok(5)]);

        // Collect only errors
        let result = stream.collect_err_rs2().collect::<Vec<_>>().await;

        // Should contain a single Vec with all errors
        assert_eq!(result, vec![vec!["error1", "error2"]]);
    });
}

// ---------------------------------------------------------------------------
// The paths the file never covered: retry that SUCCEEDS, None, Exponential
// ---------------------------------------------------------------------------

#[test]
fn test_retry_recovers_when_a_later_attempt_succeeds() {
    // The entire point of retry, and previously untested anywhere in this
    // file: both existing tests cover only permanent failure. A transient
    // error must stop retrying the moment an attempt runs clean.
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let factory_calls = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&factory_calls);

        let result = from_iter(vec![Ok(1), Err("transient"), Ok(99)])
            .retry_with_policy_rs2(RetryPolicy::Immediate { max_retries: 5 }, move || {
                calls.fetch_add(1, Ordering::SeqCst);
                // The retry attempt runs clean.
                from_iter(vec![Ok(10), Ok(11), Ok(12)])
            })
            .collect::<Vec<_>>()
            .await;

        // Restart semantics: the failing attempt's items up to and including
        // the error, then the clean attempt in full — and no further retries.
        assert_eq!(
            result,
            vec![Ok(1), Err("transient"), Ok(10), Ok(11), Ok(12)]
        );
        assert_eq!(
            factory_calls.load(Ordering::SeqCst),
            1,
            "a clean attempt must stop the retry loop; 5 retries were allowed"
        );
    });
}

#[test]
fn test_retry_policy_none_never_retries() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let factory_calls = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&factory_calls);

        let result = from_iter(vec![Ok(1), Err("boom"), Ok(3)])
            .retry_with_policy_rs2(RetryPolicy::None, move || {
                calls.fetch_add(1, Ordering::SeqCst);
                from_iter(vec![Ok(1), Err("boom"), Ok(3)])
            })
            .collect::<Vec<_>>()
            .await;

        assert_eq!(result, vec![Ok(1), Err("boom")]);
        assert_eq!(
            factory_calls.load(Ordering::SeqCst),
            0,
            "RetryPolicy::None must never invoke the factory"
        );
    });
}

#[test]
fn test_retry_exponential_backoff_grows_the_delay() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        // initial 40ms, multiplier 3.0, two retries: sleeps 40ms then 120ms,
        // so at least 160ms in total. A backoff that ignores the multiplier
        // sleeps only 80ms. One-sided bound: load can slow it, never speed it.
        let policy = RetryPolicy::Exponential {
            max_retries: 2,
            initial_delay: Duration::from_millis(40),
            multiplier: 3.0,
        };

        let start = Instant::now();
        let result = from_iter(vec![Err::<i32, _>("always")])
            .retry_with_policy_rs2(policy, || from_iter(vec![Err::<i32, _>("always")]))
            .collect::<Vec<_>>()
            .await;
        let elapsed = start.elapsed();

        assert_eq!(result, vec![Err("always"), Err("always"), Err("always")]);
        assert!(
            elapsed.as_millis() >= 155,
            "exponential backoff must sleep ~40ms + ~120ms, took only {:?}",
            elapsed
        );
    });
}

#[test]
fn test_retry_leaves_a_clean_stream_untouched() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let factory_calls = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&factory_calls);

        let result = from_iter(vec![Ok::<_, &str>(1), Ok(2), Ok(3)])
            .retry_with_policy_rs2(RetryPolicy::Immediate { max_retries: 3 }, move || {
                calls.fetch_add(1, Ordering::SeqCst);
                from_iter(vec![Ok(1), Ok(2), Ok(3)])
            })
            .collect::<Vec<_>>()
            .await;

        assert_eq!(result, vec![Ok(1), Ok(2), Ok(3)]);
        assert_eq!(factory_calls.load(Ordering::SeqCst), 0);
    });
}

// ---------------------------------------------------------------------------
// Edges for the collectors and mappers
// ---------------------------------------------------------------------------

#[test]
fn test_collectors_on_empty_and_one_sided_streams() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        // An empty stream still yields exactly one (empty) Vec — the collector
        // is a fold, not a filter.
        let ok: Vec<Vec<i32>> = from_iter(Vec::<Result<i32, &str>>::new())
            .collect_ok_rs2()
            .collect()
            .await;
        assert_eq!(ok, vec![Vec::<i32>::new()]);

        let err: Vec<Vec<&str>> = from_iter(Vec::<Result<i32, &str>>::new())
            .collect_err_rs2()
            .collect()
            .await;
        assert_eq!(err, vec![Vec::<&str>::new()]);

        // All-error input: collect_ok yields an empty Vec, not nothing.
        let ok: Vec<Vec<i32>> = from_iter(vec![Err::<i32, _>("a"), Err("b")])
            .collect_ok_rs2()
            .collect()
            .await;
        assert_eq!(ok, vec![Vec::<i32>::new()]);
    });
}

#[test]
fn test_map_error_does_not_reorder_or_lose_oks() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        // 100 interleaved items: every Ok must pass through untouched and in
        // position; every Err must be mapped exactly once.
        let input: Vec<Result<usize, usize>> = (0..100)
            .map(|i| if i % 3 == 0 { Err(i) } else { Ok(i) })
            .collect();
        let expected: Vec<Result<usize, String>> = (0..100)
            .map(|i| {
                if i % 3 == 0 {
                    Err(format!("e{}", i))
                } else {
                    Ok(i)
                }
            })
            .collect();

        let result: Vec<Result<usize, String>> = from_iter(input)
            .map_error_rs2(|e| format!("e{}", e))
            .collect()
            .await;
        assert_eq!(result, expected);
    });
}

// ---------------------------------------------------------------------------
// bracket_case_rs2 — runs the RECEIVER between acquire and release
// ---------------------------------------------------------------------------

#[test]
fn test_bracket_case_rs2_brackets_the_receiver() {
    // The old form took a `use_fn` and silently discarded its receiver:
    // `s.bracket_case_rs2(acq, use_fn, rel)` returned use_fn's stream and
    // threw `s` away. The receiver's items are now the output.
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        use rs2_stream::rs2::ExitCase;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Arc, Mutex as StdMutex};

        let released = Arc::new(AtomicBool::new(false));
        let case = Arc::new(StdMutex::new(None));
        let released_c = Arc::clone(&released);
        let case_c = Arc::clone(&case);

        let out: Vec<Result<i32, String>> =
            from_iter(vec![Ok(1), Err("mid".to_string()), Ok(3)])
                .bracket_case_rs2(
                    async { "resource" },
                    move |res, exit: ExitCase<String>| async move {
                        assert_eq!(res, "resource");
                        released_c.store(true, Ordering::SeqCst);
                        *case_c.lock().unwrap() = Some(exit);
                    },
                )
                .collect()
                .await;

        // Receiver items flow through — including in-band Errs, which are
        // data, not stream failure.
        assert_eq!(out, vec![Ok(1), Err("mid".to_string()), Ok(3)]);
        assert!(released.load(Ordering::SeqCst), "release must run");
        assert_eq!(
            *case.lock().unwrap(),
            Some(ExitCase::Completed),
            "a stream that runs out completes; in-band Err is not a failure"
        );
    });
}

#[test]
fn test_bracket_case_rs2_reports_cancellation() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        use rs2_stream::rs2::ExitCase;
        use std::sync::{Arc, Mutex as StdMutex};

        let case: Arc<StdMutex<Option<ExitCase<String>>>> = Arc::new(StdMutex::new(None));
        let case_c = Arc::clone(&case);

        {
            let mut s = from_iter((0..100).map(Ok::<_, String>)).bracket_case_rs2(
                async { () },
                move |_res, exit| async move {
                    *case_c.lock().unwrap() = Some(exit);
                },
            );
            // Take two items and walk away.
            assert_eq!(s.next().await, Some(Ok(0)));
            assert_eq!(s.next().await, Some(Ok(1)));
        } // dropped here

        // Release is spawned from Drop; give it a moment.
        for _ in 0..50 {
            if case.lock().unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            *case.lock().unwrap(),
            Some(ExitCase::Canceled),
            "abandoning the stream early must release with Canceled"
        );
    });
}

// ---------------------------------------------------------------------------
// try_bracket_case_rs2 — the failing-stream reading of Err on the receiver
// ---------------------------------------------------------------------------

#[test]
fn test_try_bracket_case_rs2_err_terminates_and_reports_errored() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        use rs2_stream::rs2::ExitCase;
        use std::sync::{Arc, Mutex as StdMutex};

        let case: Arc<StdMutex<Option<ExitCase<String>>>> = Arc::new(StdMutex::new(None));
        let case_c = Arc::clone(&case);

        let out: Vec<Result<i32, String>> =
            from_iter(vec![Ok(1), Ok(2), Err("boom".to_string()), Ok(3), Ok(4)])
                .try_bracket_case_rs2(
                    async { "resource" },
                    move |res, exit| async move {
                        assert_eq!(res, "resource");
                        *case_c.lock().unwrap() = Some(exit);
                    },
                )
                .collect()
                .await;

        // Consumption stops AT the error: Ok(3), Ok(4) are never emitted —
        // the exact opposite of bracket_case_rs2, where Err is data.
        assert_eq!(out, vec![Ok(1), Ok(2), Err("boom".to_string())]);
        assert_eq!(
            *case.lock().unwrap(),
            Some(ExitCase::Errored("boom".to_string())),
            "release must be told the stream failed, and with which error"
        );
    });
}

#[test]
fn test_try_bracket_case_rs2_clean_stream_completes() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        use rs2_stream::rs2::ExitCase;
        use std::sync::{Arc, Mutex as StdMutex};

        let case: Arc<StdMutex<Option<ExitCase<String>>>> = Arc::new(StdMutex::new(None));
        let case_c = Arc::clone(&case);

        let out: Vec<Result<i32, String>> = from_iter(vec![Ok(1), Ok(2), Ok(3)])
            .try_bracket_case_rs2(
                async { () },
                move |_res, exit| async move {
                    *case_c.lock().unwrap() = Some(exit);
                },
            )
            .collect()
            .await;

        assert_eq!(out, vec![Ok(1), Ok(2), Ok(3)]);
        assert_eq!(*case.lock().unwrap(), Some(ExitCase::Completed));
    });
}

#[test]
fn test_try_bracket_case_rs2_reports_cancellation() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        use rs2_stream::rs2::ExitCase;
        use std::sync::{Arc, Mutex as StdMutex};

        let case: Arc<StdMutex<Option<ExitCase<String>>>> = Arc::new(StdMutex::new(None));
        let case_c = Arc::clone(&case);

        {
            let mut s = from_iter((0..100).map(Ok::<_, String>)).try_bracket_case_rs2(
                async { () },
                move |_res, exit| async move {
                    *case_c.lock().unwrap() = Some(exit);
                },
            );
            assert_eq!(s.next().await, Some(Ok(0)));
        } // dropped mid-stream

        for _ in 0..50 {
            if case.lock().unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            *case.lock().unwrap(),
            Some(ExitCase::Canceled),
            "walking away before any error must release with Canceled"
        );
    });
}
