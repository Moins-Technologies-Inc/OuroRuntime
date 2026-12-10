//! Unified [`Job`] handle for async tasks and blocking jobs (Spike 1a-1 zero-timer `Wake`+`park`).

use core::future::{Future, IntoFuture};
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Wake;
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;
use tokio::task::{JoinError, JoinHandle};

use crate::blocking_pool::{BlockingCancelHandle, BlockingOutcome};
use crate::cpu_queue::CpuCancelHandle;
use crate::error::{self, Trace};
use crate::errors::JobError;
use crate::exec_shared::ExecShared;
use crate::tls::{
    RuntimeLogGuard, StealDepthGuard, can_steal, in_cpu_job, on_async_worker, on_pool_thread,
};

struct ThreadWaker(Thread);

impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

pub(crate) enum WaitOutcome<T> {
    Completed(T),
    TimedOut,
}

/// Poll an `Unpin` future to completion on the calling thread using local `Wake` + `thread::park`
/// / `park_timeout`, stealing queued blocking tasks when called from a pool thread (B1).
pub(crate) fn wait_future_with_stealing<F: Future + Unpin>(
    mut fut: F,
    timeout: Option<Duration>,
    shared: Option<&ExecShared>,
) -> WaitOutcome<F::Output> {
    let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
    let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut pending_baton = false;
    let mut pending_cpu_baton = false;

    let baton_pass_on_exit = |pending: bool, pending_cpu: bool| {
        if let Some(sh) = shared {
            if pending && sh.blocking_queue.blocking_queued.load(Ordering::SeqCst) > 0 {
                sh.blocking_queue.wake_one_waiter();
            }
            if pending_cpu && sh.cpu_queue.cpu_queued.load(Ordering::SeqCst) > 0 {
                sh.cpu_queue.wake_one_waiter();
            }
        }
    };

    loop {
        if let Poll::Ready(res) = Pin::new(&mut fut).poll(&mut cx) {
            baton_pass_on_exit(pending_baton, pending_cpu_baton);
            return WaitOutcome::Completed(res);
        }
        if let Some(d) = timeout
            && d.is_zero()
        {
            baton_pass_on_exit(pending_baton, pending_cpu_baton);
            return WaitOutcome::TimedOut;
        }
        if let Some(dl) = deadline
            && Instant::now() >= dl
        {
            baton_pass_on_exit(pending_baton, pending_cpu_baton);
            return WaitOutcome::TimedOut;
        }

        let cpu_waiter_guard = if in_cpu_job()
            && can_steal()
            && let Some(sh) = shared
        {
            if sh.cpu_queue.cpu_queued.load(Ordering::SeqCst) > 0
                && let Some(_steal_guard) = StealDepthGuard::try_enter()
            {
                let ran = sh.cpu_queue.try_run_one();
                pending_cpu_baton = false;
                if ran {
                    continue;
                }
            }
            let guard = sh.cpu_queue.register_cpu_waiter(thread::current());
            if sh.cpu_queue.cpu_queued.load(Ordering::SeqCst) > 0
                && let Some(_steal_guard) = StealDepthGuard::try_enter()
            {
                let ran = sh.cpu_queue.try_run_one();
                if ran {
                    pending_cpu_baton = guard.disarm_after_park();
                    continue;
                }
                pending_cpu_baton = false;
            }
            Some(guard)
        } else {
            None
        };

        let mut cap_park_1ms = false;
        let waiter_guard = if on_pool_thread()
            && can_steal()
            && let Some(sh) = shared
        {
            if sh.blocking_queue.is_saturated()
                && let Some(_steal_guard) = StealDepthGuard::try_enter()
            {
                let ran = sh.blocking_queue.try_run_one();
                pending_baton = false;
                if ran {
                    if let Some(cguard) = cpu_waiter_guard {
                        pending_cpu_baton |= cguard.disarm_after_park();
                    }
                    continue;
                }
            }
            let guard = sh.blocking_queue.register_pool_waiter(thread::current());
            if sh.blocking_queue.is_saturated() {
                if let Some(_steal_guard) = StealDepthGuard::try_enter() {
                    let ran = sh.blocking_queue.try_run_one();
                    if ran {
                        pending_baton = guard.disarm_after_park();
                        if let Some(cguard) = cpu_waiter_guard {
                            pending_cpu_baton |= cguard.disarm_after_park();
                        }
                        continue;
                    }
                    pending_baton = false;
                }
            } else if sh.blocking_queue.pool_at_cap()
                && sh.blocking_queue.blocking_queued.load(Ordering::SeqCst) > 0
            {
                cap_park_1ms = true;
            }
            Some(guard)
        } else {
            None
        };

        match (timeout, deadline) {
            (Some(_), Some(dl)) => {
                let now = Instant::now();
                if now >= dl {
                    if let Some(guard) = waiter_guard {
                        pending_baton |= guard.disarm_after_park();
                    }
                    if let Some(cguard) = cpu_waiter_guard {
                        pending_cpu_baton |= cguard.disarm_after_park();
                    }
                    baton_pass_on_exit(pending_baton, pending_cpu_baton);
                    return WaitOutcome::TimedOut;
                }
                let remaining = dl.saturating_duration_since(now);
                let park_dur = if cap_park_1ms {
                    remaining.min(Duration::from_millis(1))
                } else {
                    remaining
                };
                thread::park_timeout(park_dur);
            }
            _ if cap_park_1ms => thread::park_timeout(Duration::from_millis(1)),
            _ => thread::park(),
        }
        if let Some(guard) = waiter_guard {
            pending_baton |= guard.disarm_after_park();
        }
        if let Some(cguard) = cpu_waiter_guard {
            pending_cpu_baton |= cguard.disarm_after_park();
        }
    }
}

type ErrReporter<R> = Box<dyn FnOnce(R) + Send>;

enum ReportSlotState<R> {
    Pending,
    Reporter(ErrReporter<R>),
    Ready(R),
    Taken,
}

/// Shared result/detach-report handoff slot between a spawned job and its [`Job`] handle (B4).
pub(crate) struct ReportSlot<R> {
    state: Mutex<ReportSlotState<R>>,
}

impl<R> ReportSlot<R> {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ReportSlotState::Pending),
        })
    }

    pub(crate) fn deliver(&self, val: R) {
        let reporter = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match core::mem::replace(&mut *guard, ReportSlotState::Taken) {
                ReportSlotState::Reporter(f) => Some(f),
                ReportSlotState::Pending | ReportSlotState::Ready(_) | ReportSlotState::Taken => {
                    *guard = ReportSlotState::Ready(val);
                    return;
                }
            }
        };
        if let Some(f) = reporter {
            f(val);
        }
    }

    pub(crate) fn take_ready(&self) -> Option<R> {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match core::mem::replace(&mut *guard, ReportSlotState::Taken) {
            ReportSlotState::Ready(val) => Some(val),
            other => {
                *guard = other;
                None
            }
        }
    }

    pub(crate) fn attach_or_report(&self, f: ErrReporter<R>) {
        let ready = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match core::mem::replace(&mut *guard, ReportSlotState::Taken) {
                ReportSlotState::Pending => {
                    *guard = ReportSlotState::Reporter(f);
                    None
                }
                ReportSlotState::Ready(val) => Some((val, f)),
                ReportSlotState::Reporter(prev) => {
                    *guard = ReportSlotState::Reporter(prev);
                    None
                }
                ReportSlotState::Taken => None,
            }
        };
        if let Some((val, f)) = ready {
            f(val);
        }
    }
}

pub(crate) enum JobHandle {
    Async(JoinHandle<()>),
    Blocking {
        rx: oneshot::Receiver<BlockingOutcome>,
        cancel: Arc<BlockingCancelHandle>,
    },
    Cpu {
        rx: oneshot::Receiver<BlockingOutcome>,
        cancel: Arc<CpuCancelHandle>,
    },
    CpuMap {
        rx: oneshot::Receiver<BlockingOutcome>,
        chunk_cancels: Vec<Arc<CpuCancelHandle>>,
        abort: tokio::task::AbortHandle,
    },
    #[cfg(target_os = "linux")]
    Oneshot {
        rx: oneshot::Receiver<BlockingOutcome>,
    },
}

pub(crate) enum JobInner<R> {
    Live {
        handle: JobHandle,
        slot: Arc<ReportSlot<R>>,
        explicit_abort: Arc<AtomicBool>,
        shared: Arc<ExecShared>,
    },
    ShuttingDown,
}

/// Handle to a spawned async task or blocking job.
///
/// Dropping a `Job` detaches the underlying task without cancelling it; use [`Job::abort`] to
/// cancel, [`Job::wait`] / `.await` to collect the output, or [`Job::detach`] /
/// [`Job::detach_report`] to explicitly release the handle.
#[must_use = "jobs must be awaited, waited on, detached, or aborted"]
pub struct Job<R> {
    inner: JobInner<R>,
    name: &'static str,
}

impl<R> Job<R> {
    pub(crate) fn from_async(
        name: &'static str,
        handle: JoinHandle<()>,
        slot: Arc<ReportSlot<R>>,
        shared: Arc<ExecShared>,
    ) -> Self {
        Self {
            inner: JobInner::Live {
                handle: JobHandle::Async(handle),
                slot,
                explicit_abort: Arc::new(AtomicBool::new(false)),
                shared,
            },
            name,
        }
    }

    pub(crate) fn from_blocking(
        name: &'static str,
        rx: oneshot::Receiver<BlockingOutcome>,
        cancel: Arc<BlockingCancelHandle>,
        slot: Arc<ReportSlot<R>>,
        shared: Arc<ExecShared>,
    ) -> Self {
        Self {
            inner: JobInner::Live {
                handle: JobHandle::Blocking { rx, cancel },
                slot,
                explicit_abort: Arc::new(AtomicBool::new(false)),
                shared,
            },
            name,
        }
    }

    pub(crate) fn from_cpu(
        name: &'static str,
        rx: oneshot::Receiver<BlockingOutcome>,
        cancel: Arc<CpuCancelHandle>,
        slot: Arc<ReportSlot<R>>,
        shared: Arc<ExecShared>,
    ) -> Self {
        Self {
            inner: JobInner::Live {
                handle: JobHandle::Cpu { rx, cancel },
                slot,
                explicit_abort: Arc::new(AtomicBool::new(false)),
                shared,
            },
            name,
        }
    }

    pub(crate) fn from_cpu_map(
        name: &'static str,
        rx: oneshot::Receiver<BlockingOutcome>,
        chunk_cancels: Vec<Arc<CpuCancelHandle>>,
        abort: tokio::task::AbortHandle,
        slot: Arc<ReportSlot<R>>,
        shared: Arc<ExecShared>,
    ) -> Self {
        Self {
            inner: JobInner::Live {
                handle: JobHandle::CpuMap {
                    rx,
                    chunk_cancels,
                    abort,
                },
                slot,
                explicit_abort: Arc::new(AtomicBool::new(false)),
                shared,
            },
            name,
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn from_oneshot(
        name: &'static str,
        rx: oneshot::Receiver<BlockingOutcome>,
        slot: Arc<ReportSlot<R>>,
        explicit_abort: Arc<AtomicBool>,
        shared: Arc<ExecShared>,
    ) -> Self {
        Self {
            inner: JobInner::Live {
                handle: JobHandle::Oneshot { rx },
                slot,
                explicit_abort,
                shared,
            },
            name,
        }
    }

    pub(crate) fn shutting_down(name: &'static str) -> Self {
        Self {
            inner: JobInner::ShuttingDown,
            name,
        }
    }

    /// Synchronously wait for the job to finish.
    ///
    /// Returns [`JobError::Reentrant`] if called on an async worker thread (R10).
    pub fn wait(self) -> Result<R, JobError> {
        self.wait_inner(None)
    }

    /// Synchronously wait up to `d` for the job to finish.
    ///
    /// Returns [`JobError::Reentrant`] if called on an async worker thread (R10), checked before
    /// any fast path or shutdown check. `Duration::ZERO` polls once before returning
    /// [`JobError::Timeout`].
    pub fn wait_timeout(self, d: Duration) -> Result<R, JobError> {
        self.wait_inner(Some(d))
    }

    fn wait_inner(self, timeout: Option<Duration>) -> Result<R, JobError> {
        if on_async_worker() {
            let trace = Trace::capture();
            if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                tracing::error!(job = self.name, "reentrant Job::wait on async worker");
            }
            return Err(JobError::Reentrant { trace });
        }
        match self.inner {
            JobInner::ShuttingDown => Err(JobError::ShuttingDown),
            JobInner::Live {
                handle,
                slot,
                explicit_abort,
                shared,
            } => match handle {
                JobHandle::Async(jh) => {
                    match wait_future_with_stealing(jh, timeout, Some(&shared)) {
                        WaitOutcome::TimedOut => Err(JobError::Timeout),
                        WaitOutcome::Completed(res) => {
                            map_async_join(self.name, &explicit_abort, &slot, res)
                        }
                    }
                }
                JobHandle::Blocking { rx, cancel } => {
                    if timeout.is_none()
                        && on_pool_thread()
                        && let Some(_steal_guard) = StealDepthGuard::try_enter()
                    {
                        let _ran = cancel.try_run_self();
                    }
                    match wait_future_with_stealing(rx, timeout, Some(&shared)) {
                        WaitOutcome::TimedOut => Err(JobError::Timeout),
                        WaitOutcome::Completed(res) => {
                            map_blocking_join(self.name, &explicit_abort, &slot, res)
                        }
                    }
                }
                JobHandle::Cpu { rx, cancel } => {
                    if timeout.is_none()
                        && in_cpu_job()
                        && let Some(_steal_guard) = StealDepthGuard::try_enter()
                    {
                        let _ran = cancel.try_run_self();
                    }
                    match wait_future_with_stealing(rx, timeout, Some(&shared)) {
                        WaitOutcome::TimedOut => Err(JobError::Timeout),
                        WaitOutcome::Completed(res) => {
                            map_blocking_join(self.name, &explicit_abort, &slot, res)
                        }
                    }
                }
                JobHandle::CpuMap { rx, .. } => {
                    match wait_future_with_stealing(rx, timeout, Some(&shared)) {
                        WaitOutcome::TimedOut => Err(JobError::Timeout),
                        WaitOutcome::Completed(res) => {
                            map_blocking_join(self.name, &explicit_abort, &slot, res)
                        }
                    }
                }
                #[cfg(target_os = "linux")]
                JobHandle::Oneshot { rx } => {
                    match wait_future_with_stealing(rx, timeout, Some(&shared)) {
                        WaitOutcome::TimedOut => Err(JobError::Timeout),
                        WaitOutcome::Completed(res) => {
                            map_blocking_join(self.name, &explicit_abort, &slot, res)
                        }
                    }
                }
            },
        }
    }

    /// Request cancellation of the job.
    ///
    /// Async tasks cancel at their next `.await`; blocking jobs cancel only if not yet started.
    pub fn abort(&self) {
        if let JobInner::Live {
            handle,
            explicit_abort,
            ..
        } = &self.inner
        {
            explicit_abort.store(true, Ordering::Release);
            match handle {
                JobHandle::Async(jh) => jh.abort(),
                JobHandle::Blocking { cancel, .. } => cancel.cancel_if_unstarted(),
                JobHandle::Cpu { cancel, .. } => cancel.cancel_if_unstarted(),
                JobHandle::CpuMap {
                    chunk_cancels,
                    abort,
                    ..
                } => {
                    abort.abort();
                    for cancel in chunk_cancels {
                        cancel.cancel_if_unstarted();
                    }
                }
                #[cfg(target_os = "linux")]
                JobHandle::Oneshot { .. } => {}
            }
        }
    }
}

impl Job<()> {
    /// Release the handle without cancelling the background task.
    pub fn detach(self) {
        drop(self);
    }
}

impl<T: Send + 'static, E: std::error::Error + Send + 'static> Job<Result<T, E>> {
    /// Release the handle and report any `Err` via [`crate::error::report`] when the job finishes.
    ///
    /// Costs zero extra tasks and zero extra admission permits; reports synchronously if the job
    /// already completed (including after [`crate::Runtime::shutdown`]).
    pub fn detach_report(self) {
        let JobInner::Live { slot, .. } = self.inner else {
            return;
        };
        slot.attach_or_report(Box::new(|res: Result<T, E>| {
            if let Err(err) = res {
                error::report(&err);
            }
        }));
    }
}

/// Future returned by `IntoFuture` for [`Job`].
pub struct JobFuture<R> {
    inner: JobInner<R>,
    name: &'static str,
}

impl<R> Unpin for JobFuture<R> {}

impl<R> Future for JobFuture<R> {
    type Output = Result<R, JobError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let name = self.name;
        match &mut self.inner {
            JobInner::ShuttingDown => Poll::Ready(Err(JobError::ShuttingDown)),
            JobInner::Live {
                handle,
                slot,
                explicit_abort,
                ..
            } => match handle {
                JobHandle::Async(jh) => match Pin::new(jh).poll(cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(res) => {
                        Poll::Ready(map_async_join(name, explicit_abort, slot, res))
                    }
                },
                JobHandle::Blocking { rx, .. }
                | JobHandle::Cpu { rx, .. }
                | JobHandle::CpuMap { rx, .. } => match Pin::new(rx).poll(cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(res) => {
                        Poll::Ready(map_blocking_join(name, explicit_abort, slot, res))
                    }
                },
                #[cfg(target_os = "linux")]
                JobHandle::Oneshot { rx } => match Pin::new(rx).poll(cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(res) => {
                        Poll::Ready(map_blocking_join(name, explicit_abort, slot, res))
                    }
                },
            },
        }
    }
}

impl<R> IntoFuture for Job<R> {
    type Output = Result<R, JobError>;
    type IntoFuture = JobFuture<R>;

    fn into_future(self) -> Self::IntoFuture {
        JobFuture {
            inner: self.inner,
            name: self.name,
        }
    }
}

fn map_async_join<R>(
    name: &'static str,
    explicit_abort: &AtomicBool,
    slot: &ReportSlot<R>,
    res: Result<(), JoinError>,
) -> Result<R, JobError> {
    match res {
        Ok(()) => slot.take_ready().ok_or(JobError::ShuttingDown),
        Err(err) if err.is_panic() => Err(JobError::Panicked {
            name,
            trace: Trace::capture(),
        }),
        Err(_) => {
            if explicit_abort.load(Ordering::Acquire) {
                Err(JobError::Cancelled)
            } else {
                Err(JobError::ShuttingDown)
            }
        }
    }
}

fn map_blocking_join<R>(
    name: &'static str,
    explicit_abort: &AtomicBool,
    slot: &ReportSlot<R>,
    res: Result<BlockingOutcome, oneshot::error::RecvError>,
) -> Result<R, JobError> {
    match res {
        Ok(BlockingOutcome::Completed) => slot.take_ready().ok_or(JobError::ShuttingDown),
        Ok(BlockingOutcome::Panicked) => Err(JobError::Panicked {
            name,
            trace: Trace::capture(),
        }),
        Err(_) => {
            if explicit_abort.load(Ordering::Acquire) {
                Err(JobError::Cancelled)
            } else {
                Err(JobError::ShuttingDown)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RuntimeConfig;
    use crate::tls::{MAX_STEAL_DEPTH, mark_pool_thread};
    use std::sync::Barrier;

    #[test]
    fn max_steal_depth_skips_pool_waiter_registration() {
        let (shared, _s_rx, _b_rx) = ExecShared::new(&RuntimeConfig::default(), 1);
        let shared = Arc::new(shared);
        let shared_obs = Arc::clone(&shared);

        let started = Arc::new(Barrier::new(2));
        let started_obs = Arc::clone(&started);
        let done = Arc::new(AtomicBool::new(false));
        let done_obs = Arc::clone(&done);

        let observer = thread::spawn(move || {
            started_obs.wait();
            let mut max_waiters = 0usize;
            while !done_obs.load(Ordering::Acquire) {
                max_waiters = max_waiters.max(shared_obs.blocking_queue.pool_waiters_len());
                thread::sleep(Duration::from_millis(1));
            }
            max_waiters
        });

        let pool_thread = thread::spawn(move || {
            mark_pool_thread();
            let mut guards = Vec::with_capacity(MAX_STEAL_DEPTH);
            for _ in 0..MAX_STEAL_DEPTH {
                guards.push(StealDepthGuard::try_enter().expect("enter steal depth"));
            }
            assert!(
                StealDepthGuard::try_enter().is_none(),
                "must be at MAX_STEAL_DEPTH"
            );

            started.wait();
            let outcome = wait_future_with_stealing(
                core::future::pending::<()>(),
                Some(Duration::from_millis(40)),
                Some(&shared),
            );
            done.store(true, Ordering::Release);
            drop(guards);
            matches!(outcome, WaitOutcome::TimedOut)
        });

        let timed_out = pool_thread.join().expect("pool thread join");
        let max_waiters = observer.join().expect("observer join");
        assert!(timed_out, "timed wait must return WaitOutcome::TimedOut");
        assert_eq!(
            max_waiters, 0,
            "pool_waiters must stay empty during timed wait at MAX_STEAL_DEPTH"
        );
    }
}
