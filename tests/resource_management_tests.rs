use futures_util::stream::StreamExt;
use rs2_stream::rs2::*;
use std::sync::{Arc, Mutex};
use tokio::runtime::Runtime;

#[test]
fn test_bracket() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        // Track resource acquisition and release
        let acquired = Arc::new(Mutex::new(false));
        let released = Arc::new(Mutex::new(false));

        let acquired_clone = Arc::clone(&acquired);
        let released_clone = Arc::clone(&released);

        // Create a rs2_stream using bracket
        let stream = bracket(
            async move {
                *acquired_clone.lock().unwrap() = true;
                "resource"
            },
            |resource| {
                assert_eq!(resource, "resource");
                from_iter(vec![1, 2, 3])
            },
            move |resource| async move {
                assert_eq!(resource, "resource");
                *released_clone.lock().unwrap() = true;
            },
        );

        // Collect the rs2_stream
        let result = stream.collect::<Vec<_>>().await;

        // Verify the rs2_stream produced the expected values
        assert_eq!(result, vec![1, 2, 3]);

        // Verify resource was acquired and released
        assert!(*acquired.lock().unwrap());
        assert!(*released.lock().unwrap());
    });
}

#[test]
fn test_bracket_case_success() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        // Track resource acquisition and release
        let acquired = Arc::new(Mutex::new(false));
        let released = Arc::new(Mutex::new(false));
        let exit_case = Arc::new(Mutex::new(None));

        let acquired_clone = Arc::clone(&acquired);
        let released_clone = Arc::clone(&released);
        let exit_case_clone = Arc::clone(&exit_case);

        // Create a rs2_stream using bracket_case with successful results
        let stream = bracket_case(
            async move {
                *acquired_clone.lock().unwrap() = true;
                "resource"
            },
            |resource| {
                assert_eq!(resource, "resource");
                from_iter(vec![Ok(1), Ok(2), Ok(3)])
            },
            move |resource, case: ExitCase<&str>| async move {
                assert_eq!(resource, "resource");
                *released_clone.lock().unwrap() = true;
                *exit_case_clone.lock().unwrap() = Some(case);
            },
        );

        // Collect the rs2_stream
        let result = stream.collect::<Vec<_>>().await;

        // Verify the rs2_stream produced the expected values
        assert_eq!(result, vec![Ok(1), Ok(2), Ok(3)]);

        // Verify resource was acquired and released
        assert!(*acquired.lock().unwrap());
        assert!(*released.lock().unwrap());

        // Enum equality, not a format-string `contains` (which would also
        // match hypothetical variants like "NotCompleted").
        assert_eq!(
            exit_case.lock().unwrap().clone().unwrap(),
            ExitCase::Completed
        );
    });
}

#[test]
fn test_bracket_case_error() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        // Track resource acquisition and release
        let acquired = Arc::new(Mutex::new(false));
        let released = Arc::new(Mutex::new(false));
        let exit_case = Arc::new(Mutex::new(None));

        let acquired_clone = Arc::clone(&acquired);
        let released_clone = Arc::clone(&released);
        let exit_case_clone = Arc::clone(&exit_case);

        // Create a rs2_stream using bracket_case with an error
        let stream = bracket_case(
            async move {
                *acquired_clone.lock().unwrap() = true;
                "resource"
            },
            |resource| {
                assert_eq!(resource, "resource");
                from_iter(vec![Ok(1), Err("error"), Ok(3)])
            },
            move |resource, case: ExitCase<&str>| async move {
                assert_eq!(resource, "resource");
                *released_clone.lock().unwrap() = true;
                *exit_case_clone.lock().unwrap() = Some(case);
            },
        );

        // Collect the rs2_stream
        let result = stream.collect::<Vec<_>>().await;

        // Verify the rs2_stream produced the expected values (including the error)
        assert_eq!(result, vec![Ok(1), Err("error"), Ok(3)]);

        // Verify resource was acquired and released
        assert!(*acquired.lock().unwrap());
        assert!(*released.lock().unwrap());

        // In-band `Err` items are data, not stream failure — as `Left` is in
        // FS2. The rs2_stream ran to exhaustion, so the exit case is Completed.
        assert_eq!(
            exit_case.lock().unwrap().clone().unwrap(),
            ExitCase::Completed,
            "a stream containing Err items still completes"
        );
    });
}

#[test]
fn test_bracket_case_cancellation() {
    // The marquee resource-safety property, previously untested for the FREE
    // function in the file that owns it: a consumer that walks away
    // mid-stream still releases the resource, and release is told Canceled.
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let released = Arc::new(Mutex::new(None));
        let released_clone = Arc::clone(&released);

        {
            let mut stream = bracket_case(
                async { "resource" },
                |_resource| from_iter((0..100).map(Ok::<_, String>)),
                move |resource, case: ExitCase<String>| async move {
                    assert_eq!(resource, "resource");
                    *released_clone.lock().unwrap() = Some(case);
                },
            );
            assert_eq!(stream.next().await, Some(Ok(0)));
            assert_eq!(stream.next().await, Some(Ok(1)));
        } // dropped here, 98 items unconsumed

        // Release is spawned from Drop; give the runtime a moment.
        for _ in 0..50 {
            if released.lock().unwrap().is_some() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(
            released.lock().unwrap().clone(),
            Some(ExitCase::Canceled),
            "abandoning the stream must release with Canceled"
        );
    });
}

#[test]
fn test_bracket_with_empty_use_stream() {
    // An empty used stream is still a completed lifecycle: acquire, nothing,
    // release. Release must not be skipped just because no item ever flowed.
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let released = Arc::new(Mutex::new(false));
        let released_clone = Arc::clone(&released);

        let result: Vec<i32> = bracket(
            async { "resource" },
            |_resource| from_iter(Vec::<i32>::new()),
            move |_resource| async move {
                *released_clone.lock().unwrap() = true;
            },
        )
        .collect()
        .await;

        assert_eq!(result, Vec::<i32>::new());
        assert!(
            *released.lock().unwrap(),
            "release must run even when the stream yields nothing"
        );
    });
}

#[test]
fn test_nested_brackets_release_inner_before_outer() {
    // The RAII-style guarantee: a resource acquired inside another releases
    // first — the connection goes back before the pool shuts down. On the
    // completion path releases are awaited in-stream, so the order is
    // deterministic and must be exactly LIFO.
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let log: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));

        let log_a = Arc::clone(&log);
        let log_ar = Arc::clone(&log);
        let log_b = Arc::clone(&log);
        let log_br = Arc::clone(&log);

        let stream = bracket(
            async move {
                log_a.lock().unwrap().push("acquire outer");
                "pool"
            },
            move |_pool| {
                bracket(
                    async move {
                        log_b.lock().unwrap().push("acquire inner");
                        "conn"
                    },
                    |_conn| from_iter(vec![1, 2]),
                    move |_conn| {
                        let log = Arc::clone(&log_br);
                        async move {
                            log.lock().unwrap().push("release inner");
                        }
                    },
                )
            },
            move |_pool| {
                let log = Arc::clone(&log_ar);
                async move {
                    log.lock().unwrap().push("release outer");
                }
            },
        );

        let result = stream.collect::<Vec<_>>().await;
        assert_eq!(result, vec![1, 2]);

        assert_eq!(
            *log.lock().unwrap(),
            vec!["acquire outer", "acquire inner", "release inner", "release outer"],
            "nested lifecycles must unwind LIFO, like RAII"
        );
    });
}

#[test]
fn test_nested_brackets_both_release_on_abandonment() {
    // Cancel path: both releases are spawned from Drop, so only the SET is
    // guaranteed (both must run), not the order between them.
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let log: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        let log_ar = Arc::clone(&log);
        let log_br = Arc::clone(&log);

        {
            let mut stream = bracket(
                async { "pool" },
                move |_pool| {
                    bracket(
                        async { "conn" },
                        |_conn| from_iter(0..100),
                        move |_conn| {
                            let log = Arc::clone(&log_br);
                            async move {
                                log.lock().unwrap().push("release inner");
                            }
                        },
                    )
                },
                move |_pool| {
                    let log = Arc::clone(&log_ar);
                    async move {
                        log.lock().unwrap().push("release outer");
                    }
                },
            );
            assert_eq!(stream.next().await, Some(0));
        } // abandoned with 99 items unconsumed

        for _ in 0..50 {
            if log.lock().unwrap().len() == 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let mut got = log.lock().unwrap().clone();
        got.sort();
        assert_eq!(
            got,
            vec!["release inner", "release outer"],
            "abandoning a nested bracket must release BOTH resources"
        );
    });
}
