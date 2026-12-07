//! Port of `TestTestScheduler` from `test_scheduler.py`.

mod support;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kirk_core::KirkError;
use kirk_core::data::Test;
use kirk_events::{EventArgs, EventPayload, EventRegistry};
use kirk_scheduler::TestScheduler;
use support::{FakeFramework, FakeSut, echo_test, sleep_test};

fn scheduler(
    sut: FakeSut,
    test_timeout: f64,
    workers: usize,
) -> TestScheduler<FakeSut, FakeFramework> {
    TestScheduler::new(
        sut,
        FakeFramework::new(),
        EventRegistry::new(),
        test_timeout,
        workers,
    )
}

#[tokio::test]
async fn schedule_runs_all_tests() {
    for workers in [1, 10] {
        let tests: Vec<Test> = (0..10).map(echo_test).collect();
        let sched = scheduler(FakeSut::new(), 3600.0, workers);

        sched.schedule(&tests).await.expect("schedule succeeds");

        let mut results = sched.results().await;
        assert_eq!(results.len(), tests.len());
        results.sort_by(|left, right| left.test().name().cmp(right.test().name()));
        for (index, result) in results.iter().enumerate() {
            assert_eq!(result.test().name(), format!("test{index}"));
            assert_eq!(result.passed(), 1);
            assert_eq!(result.failed(), 0);
            assert_eq!(result.broken(), 0);
            assert_eq!(result.skipped(), 0);
            assert_eq!(result.warnings(), 0);
            assert!(result.exec_time() > 0.0 && result.exec_time() < 1.0);
            assert_eq!(result.return_code(), 0);
            assert_eq!(result.stdout(), "ciao");
        }
    }
}

#[tokio::test]
async fn schedule_rejects_empty_jobs() {
    let sched = scheduler(FakeSut::new(), 3600.0, 1);
    let error = sched.schedule(&[]).await.unwrap_err();
    assert!(matches!(error, KirkError::Scheduler(_)));
}

#[tokio::test]
async fn sequential_mode_preserves_order() {
    let tests: Vec<Test> = (0..10).map(echo_test).collect();
    let sched = scheduler(FakeSut::new(), 3600.0, 1);

    sched.schedule(&tests).await.expect("schedule succeeds");

    let results = sched.results().await;
    assert_eq!(results.len(), 10);
    for (index, result) in results.iter().enumerate() {
        assert_eq!(result.test().name(), format!("test{index}"));
    }
}

#[tokio::test]
async fn max_workers_bounds_concurrency() {
    let sut = FakeSut::new();
    let sched = scheduler(sut.clone(), 3600.0, 3);
    let tests: Vec<Test> = (0..9).map(|index| sleep_test(index, "0.02")).collect();

    sched.schedule(&tests).await.expect("schedule succeeds");

    assert_eq!(sched.results().await.len(), 9);
    assert!(sut.max_concurrent() > 1 && sut.max_concurrent() <= 3);
}

#[tokio::test]
async fn single_worker_runs_one_at_a_time() {
    let sut = FakeSut::new();
    let sched = scheduler(sut.clone(), 3600.0, 1);
    let tests: Vec<Test> = (0..4).map(|index| sleep_test(index, "0.05")).collect();

    sched.schedule(&tests).await.expect("schedule succeeds");

    assert_eq!(sut.max_concurrent(), 1);
}

#[tokio::test]
async fn schedule_stop_cuts_execution_short() {
    for workers in [1, 10] {
        let count = workers * 2;
        let tests: Vec<Test> = (0..count).map(|index| sleep_test(index, "0.1")).collect();
        let sut = FakeSut::new();
        let sched = scheduler(sut.clone(), 3600.0, workers);

        tokio::join!(sched.schedule(&tests), async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            sched.stop().await;
        })
        .0
        .expect("stopped schedule succeeds");

        assert!(sched.stopped());
        // A single stop lets tests finish: the SUT is never forced down.
        assert_eq!(sut.stops(), 0);
        assert!(sched.results().await.len() < count);
    }
}

#[tokio::test]
async fn schedule_raises_on_kernel_tainted() {
    for workers in [1, 10] {
        let tests: Vec<Test> = (0..10).map(echo_test).collect();
        let sched = scheduler(FakeSut::tainting(), 3600.0, workers);

        let error = sched.schedule(&tests).await.unwrap_err();

        assert!(matches!(error, KirkError::KernelTainted(_)));
        assert_ne!(
            sched.results().await,
            [] as [kirk_core::results::TestResults; 0]
        );
    }
}

#[tokio::test]
async fn kernel_tainted_fires_once_per_message() {
    let events = EventRegistry::new();
    let seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let store = Arc::clone(&seen);
    events
        .register(
            "kernel_tainted",
            Arc::new(move |args: EventArgs| {
                let store = Arc::clone(&store);
                Box::pin(async move {
                    if let EventPayload::Text(message) = args.payload {
                        store
                            .lock()
                            .map_err(|_| String::from("poisoned"))?
                            .push(message);
                    }
                    Ok(())
                })
            }),
            false,
        )
        .await
        .expect("register handler");
    let pump = {
        let events = events.clone();
        tokio::spawn(async move { events.start().await })
    };

    let sched = TestScheduler::new(
        FakeSut::tainting(),
        FakeFramework::new(),
        events.clone(),
        3600.0,
        1,
    );
    let error = sched.schedule(&[echo_test(0)]).await.unwrap_err();
    assert!(matches!(error, KirkError::KernelTainted(_)));

    events.stop();
    pump.await.expect("event pump");
    assert_eq!(
        *seen.lock().expect("event store"),
        [String::from("proprietary module was loaded")]
    );
}

#[tokio::test]
async fn schedule_raises_on_kernel_panic() {
    let mut panic = Test::new("test0", "echo")
        .expect("valid test")
        .with_args(vec![String::from("Kernel"), String::from("panic")]);
    panic.force_parallel();
    let mut tests = vec![panic];
    tests.extend((1..10).map(|index| sleep_test(index, "0.2")));

    let sut = FakeSut::new();
    let sched = scheduler(sut.clone(), 3600.0, 1);
    let error = sched.schedule(&tests).await.unwrap_err();
    assert!(matches!(error, KirkError::KernelPanic(_)));
    // Rebooting is the suite scheduler's job: the test scheduler only raises.
    assert_eq!(sut.restarts(), 0);

    // Sequential mode aborts on the first error: only the panic row exists.
    let results = sched.results().await;
    assert_eq!(results.len(), 1);
    let result = &results[0];
    assert_eq!(result.test().name(), "test0");
    assert_eq!(result.passed(), 0);
    assert_eq!(result.failed(), 0);
    assert_eq!(result.broken(), 1);
    assert_eq!(result.skipped(), 0);
    assert_eq!(result.warnings(), 0);
    assert!(result.exec_time() >= 0.0 && result.exec_time() < 0.2);
    assert_eq!(result.return_code(), -1);
    assert_eq!(result.stdout(), "Kernel panic\n");
}

#[tokio::test]
async fn kernel_error_cancels_batch_siblings() {
    let mut panic = Test::new("test0", "echo")
        .expect("valid test")
        .with_args(vec![String::from("Kernel"), String::from("panic")]);
    panic.force_parallel();
    let mut tests = vec![panic, sleep_test(1, "5")];
    tests.extend((2..4).map(|index| sleep_test(index, "0.5")));

    let sut = FakeSut::new();
    let sched = scheduler(sut.clone(), 3600.0, 2);
    let begin = Instant::now();
    let error = sched.schedule(&tests).await.unwrap_err();

    assert!(matches!(error, KirkError::KernelPanic(_)));
    assert!(begin.elapsed() < Duration::from_secs(2));
    let results = sched.results().await;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].test().name(), "test0");
    assert_eq!(results[0].broken(), 1);
    assert_eq!(results[0].return_code(), -1);
    assert!(!sut.started().iter().any(|command| command == "sleep 0.5"));
}

#[tokio::test]
async fn parallel_taint_checked_per_batch() {
    let tests: Vec<Test> = (0..4).map(echo_test).collect();
    let sched = scheduler(FakeSut::tainting(), 3600.0, 2);

    let error = sched.schedule(&tests).await.unwrap_err();

    assert!(matches!(error, KirkError::KernelTainted(_)));
    let results = sched.results().await;
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|result| result.passed() == 1));
}

#[tokio::test]
async fn non_parallel_tests_check_taint_per_test_with_workers() {
    let tests: Vec<Test> = (0..4)
        .map(|index| echo_test(index).with_parallelizable(false))
        .collect();
    let sched = scheduler(FakeSut::tainting(), 3600.0, 4);

    let error = sched.schedule(&tests).await.unwrap_err();

    assert!(matches!(error, KirkError::KernelTainted(_)));
    assert_eq!(sched.results().await.len(), 1);
}

#[tokio::test]
async fn schedule_raises_on_kernel_timeout() {
    for workers in [1, 10] {
        let tests: Vec<Test> = (0..10).map(|index| sleep_test(index, "0.01")).collect();
        let sched = scheduler(FakeSut::hanging(), 0.02, workers);

        let error = sched.schedule(&tests).await.unwrap_err();

        assert!(matches!(error, KirkError::KernelTimeout(_)));
    }
}

#[tokio::test]
async fn schedule_records_test_timeout_without_raising() {
    for workers in [1, 10] {
        let tests: Vec<Test> = (0..10).map(|index| sleep_test(index, "0.05")).collect();
        let sched = scheduler(FakeSut::new(), 0.02, workers);

        sched.schedule(&tests).await.expect("schedule succeeds");

        let results = sched.results().await;
        assert_eq!(results.len(), tests.len());
        for result in &results {
            assert!(result.test().name().starts_with("test"));
            assert_eq!(result.passed(), 0);
            assert_eq!(result.failed(), 0);
            assert_eq!(result.broken(), 1);
            assert_eq!(result.skipped(), 0);
            assert_eq!(result.warnings(), 0);
            assert!(result.exec_time() > 0.0 && result.exec_time() < 0.4);
            assert_eq!(result.return_code(), -1);
            assert_eq!(result.stdout(), "");
        }
    }
}
