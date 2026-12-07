// Project:   scalo
// File:      src/off_worker.rs
// Purpose:   Run blocking work without holding a tokio runtime worker
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Run blocking work so it doesn't hold a runtime worker.

/// Run `work` through [`tokio::task::block_in_place`] on a multi-thread
/// runtime's worker, which hands the worker's other tasks to another thread,
/// and in place everywhere else.
///
/// [`tokio::runtime::worker_index`] is `None` off a worker, which covers a
/// `LocalSet` polled by a multi-thread `block_on`, where `block_in_place`
/// panics. It is `Some(0)` on a current-thread runtime too, so the flavor
/// check keeps that runtime in place. Polling on a current-thread runtime
/// with a multi-thread handle entered still panics: tokio has no stable call
/// naming the scheduler that runs the thread.
pub(crate) fn off_worker<T>(work: impl FnOnce() -> T) -> T {
    let on_multi_thread_worker = tokio::runtime::worker_index().is_some()
        && tokio::runtime::Handle::try_current()
            .is_ok_and(|rt| rt.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    if on_multi_thread_worker {
        tokio::task::block_in_place(work)
    } else {
        work()
    }
}

#[cfg(test)]
mod tests {
    use super::off_worker;

    #[test]
    fn runs_in_place_in_a_local_set_and_on_a_current_thread_runtime() {
        let multi = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .expect("multi-thread runtime");
        let local = tokio::task::LocalSet::new();
        let under_block_on = multi.block_on(local.run_until(async {
            tokio::task::spawn_local(async { off_worker(|| 1) })
                .await
                .expect("local task joins")
        }));
        assert_eq!(
            under_block_on, 1,
            "a LocalSet under a multi-thread block_on"
        );

        let current = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("current-thread runtime");
        let in_task = current.block_on(current.spawn(async { off_worker(|| 2) }));
        assert_eq!(in_task.expect("task joins"), 2, "a current-thread task");
        let local = tokio::task::LocalSet::new();
        let in_local = current.block_on(local.run_until(async { off_worker(|| 3) }));
        assert_eq!(in_local, 3, "a LocalSet on a current-thread runtime");
    }

    #[test]
    fn runs_on_every_multi_thread_worker_and_the_block_on_thread() {
        let multi = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .build()
            .expect("multi-thread runtime");
        let sums: Vec<u32> = multi.block_on(async {
            let tasks: Vec<_> = (0..64u32)
                .map(|n| tokio::spawn(async move { off_worker(|| n + 1) }))
                .collect();
            let mut sums = vec![off_worker(|| 0)];
            for task in tasks {
                sums.push(task.await.expect("task joins"));
            }
            sums
        });
        assert_eq!(sums, (0..=64).collect::<Vec<u32>>());
    }
}
