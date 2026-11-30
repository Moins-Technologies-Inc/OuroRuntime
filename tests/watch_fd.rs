//! Hermetic integration tests for Slice 2 Linux `Exec::watch_fd`.

#![cfg(target_os = "linux")]

use core::future::Future;
use core::pin::Pin;
use std::fs::File;
use std::io::Write;
use std::os::fd::OwnedFd;
use std::process::Command;
use std::time::{Duration, Instant};

use futures_core::Stream;
use ouro_runtime::{AppInfo, AppKind, Interest, RunError, exec, init};
use rustix::fs::inotify;
use rustix::pipe::{PipeFlags, pipe_with};
use rustix::process::{Pid, PidfdFlags, pidfd_open};

fn make_temp_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("ouro-runtime-{tag}-{}", std::process::id()));
    drop(std::fs::remove_dir_all(&dir));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

#[test]
fn watch_fd_hermetic_pipe_inotify_pidfd_and_regular_file_error() {
    let rt = init(AppInfo {
        name: "watch-fd-test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    // 1. Pipe: readiness delivered promptly on write (async ready(), stream(), and wait_blocking()).
    let (rfd, wfd) = pipe_with(PipeFlags::NONBLOCK | PipeFlags::CLOEXEC).expect("pipe_with");
    let watch = ex
        .watch_fd("test-pipe", rfd, Interest::READABLE)
        .expect("watch_fd pipe");
    let mut writer = File::from(wfd);

    // R10: wait_blocking refused on async worker.
    let watch_r10 = ex
        .watch_fd(
            "test-pipe-r10",
            pipe_with(PipeFlags::NONBLOCK | PipeFlags::CLOEXEC)
                .expect("pipe")
                .0,
            Interest::READABLE,
        )
        .expect("watch_fd r10");
    let r10_res = ex
        .async_spawn("watch-r10", async move { watch_r10.wait_blocking() })
        .wait()
        .expect("async job");
    assert!(
        matches!(r10_res, Err(RunError::Reentrant { .. })),
        "wait_blocking must return Reentrant on async worker, got {r10_res:?}"
    );

    // Warm up reactor and measure steady-state pipe readiness latency.
    writer.write_all(b"w").expect("warmup write");
    let watch = ex
        .run(
            async move {
                let r = watch.ready().await?;
                assert!(r.is_readable(), "pipe must report readable");
                let mut buf = [0u8; 8];
                assert_eq!(
                    rustix::io::read(watch.get_ref(), &mut buf).expect("read warmup"),
                    1
                );
                Ok::<_, RunError>(watch)
            },
            Duration::from_secs(2),
        )
        .expect("run warmup")
        .expect("warmup ready");

    // Steady-state write -> ready latency (< 1 ms on idle Linux epoll).
    let t0 = Instant::now();
    writer.write_all(b"x").expect("write pipe");
    let (ready, watch) = ex
        .run(
            async move {
                let r = watch.ready().await?;
                let mut buf = [0u8; 8];
                assert_eq!(
                    rustix::io::read(watch.get_ref(), &mut buf).expect("read pipe"),
                    1
                );
                Ok::<_, RunError>((r, watch))
            },
            Duration::from_secs(2),
        )
        .expect("run")
        .expect("ready");
    let latency = t0.elapsed();
    assert!(ready.is_readable(), "pipe must report readable");
    assert!(
        latency < Duration::from_millis(5),
        "pipe readiness took too long: {latency:?}"
    );

    // Stream yields readiness on next write.
    let mut stream = watch.stream();
    writer.write_all(b"y").expect("write pipe 2");
    let stream_ready = ex
        .run(
            async move { core::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await },
            Duration::from_secs(2),
        )
        .expect("run stream")
        .expect("stream item")
        .expect("stream ready ok");
    assert!(stream_ready.is_readable());
    let mut drain = [0u8; 8];
    assert_eq!(
        rustix::io::read(watch.get_ref(), &mut drain).expect("drain pipe"),
        1
    );

    // wait_blocking succeeds on a blocking pool thread.
    let pool_job = ex.blocking("watch-wait-blocking", move || watch.wait_blocking());
    std::thread::sleep(Duration::from_millis(10));
    writer.write_all(b"z").expect("write pipe 3");
    let block_ready = pool_job
        .wait()
        .expect("pool job")
        .expect("wait_blocking ok");
    assert!(block_ready.is_readable());

    // 1b. M3: Edge-triggered partial read — write 2 bytes, ready().await, read 1 byte,
    //     next ex.run(watch.ready(), 25ms) must return Err(RunError::Timeout).
    let (prfd, pwfd) = pipe_with(PipeFlags::NONBLOCK | PipeFlags::CLOEXEC).expect("partial pipe");
    let pwatch = ex
        .watch_fd("test-pipe-partial", prfd, Interest::READABLE)
        .expect("watch_fd partial");
    let mut pwriter = File::from(pwfd);
    pwriter.write_all(b"ab").expect("write 2 bytes");
    let pwatch = ex
        .run(
            async move {
                let r = pwatch.ready().await?;
                assert!(r.is_readable());
                let mut one = [0u8; 1];
                assert_eq!(
                    rustix::io::read(pwatch.get_ref(), &mut one).expect("read 1"),
                    1
                );
                Ok::<_, RunError>(pwatch)
            },
            Duration::from_secs(2),
        )
        .expect("run partial 1")
        .expect("ready partial 1");
    let pwatch_res = ex.run(
        async move { pwatch.ready().await },
        Duration::from_millis(25),
    );
    assert!(
        matches!(pwatch_res, Err(RunError::Timeout)),
        "edge-triggered partial read must time out without re-arming readiness, got {pwatch_res:?}"
    );

    // 2. Inotify on a temp dir.
    let tmp = make_temp_dir("inotify");
    let ino_fd = inotify::init(inotify::CreateFlags::NONBLOCK | inotify::CreateFlags::CLOEXEC)
        .expect("inotify init");
    let _wd = inotify::add_watch(&ino_fd, &tmp, inotify::WatchFlags::CREATE).expect("add_watch");
    let ino_watch = ex
        .watch_fd("test-inotify", ino_fd, Interest::READABLE)
        .expect("watch_fd inotify");
    let file_path = tmp.join("created.txt");
    File::create(&file_path).expect("create file");
    let ino_ready = ex
        .run(
            async move { ino_watch.ready().await },
            Duration::from_secs(2),
        )
        .expect("run inotify")
        .expect("inotify ready");
    assert!(ino_ready.is_readable());

    // 3. Pidfd of a short-lived child process.
    let mut child = Command::new("/bin/true").spawn().expect("spawn /bin/true");
    let pid = Pid::from_raw(i32::try_from(child.id()).expect("pid i32")).expect("valid pid");
    let pfd = pidfd_open(pid, PidfdFlags::NONBLOCK).expect("pidfd_open");
    let pfd_watch = ex
        .watch_fd("test-pidfd", pfd, Interest::READABLE)
        .expect("watch_fd pidfd");
    let pfd_ready = ex
        .run(
            async move { pfd_watch.ready().await },
            Duration::from_secs(2),
        )
        .expect("run pidfd")
        .expect("pidfd ready");
    assert!(pfd_ready.is_readable());
    drop(child.wait());

    // 4. Regular file is non-pollable on Linux epoll -> RunError::Io.
    let reg_file = File::open(&file_path).expect("open regular file");
    let reg_fd: OwnedFd = reg_file.into();
    let reg_res = ex.watch_fd("regular-file", reg_fd, Interest::READABLE);
    assert!(
        matches!(reg_res, Err(RunError::Io { .. })),
        "regular file watch_fd must return RunError::Io"
    );

    // 5. M2: Mid-shutdown and post-shutdown ready(), stream(), wait_blocking(), and watch_fd()
    //    must return Err(RunError::ShuttingDown).
    let (srfd1, _swfd1) = pipe_with(PipeFlags::NONBLOCK | PipeFlags::CLOEXEC).expect("shut pipe 1");
    let swatch_mid_ready = ex
        .watch_fd("shut-mid-ready", srfd1, Interest::READABLE)
        .expect("watch_fd mid ready");
    let (srfd2, _swfd2) = pipe_with(PipeFlags::NONBLOCK | PipeFlags::CLOEXEC).expect("shut pipe 2");
    let swatch_mid_block = ex
        .watch_fd("shut-mid-block", srfd2, Interest::READABLE)
        .expect("watch_fd mid block");
    let (srfd3, _swfd3) = pipe_with(PipeFlags::NONBLOCK | PipeFlags::CLOEXEC).expect("shut pipe 3");
    let swatch_post = ex
        .watch_fd("shut-post", srfd3, Interest::READABLE)
        .expect("watch_fd post");

    let (srfd_s, _swfd_s) =
        pipe_with(PipeFlags::NONBLOCK | PipeFlags::CLOEXEC).expect("shut pipe stream");
    let swatch_mid_stream = ex
        .watch_fd("shut-mid-stream", srfd_s, Interest::READABLE)
        .expect("watch_fd mid stream");

    let (mid_ready_tx, mid_ready_rx) = std::sync::mpsc::channel();
    let ex_bol1 = ex.clone();
    let mid_ready_thread = std::thread::spawn(move || {
        let res = ex_bol1.block_on_local(async move { swatch_mid_ready.ready().await });
        drop(mid_ready_tx.send(res));
    });
    let (mid_stream_tx, mid_stream_rx) = std::sync::mpsc::channel();
    let ex_bol2 = ex.clone();
    let mid_stream_thread = std::thread::spawn(move || {
        let mut st = swatch_mid_stream.stream();
        let res = ex_bol2.block_on_local(async move {
            core::future::poll_fn(|cx| Pin::new(&mut st).poll_next(cx)).await
        });
        drop(mid_stream_tx.send(res));
    });
    let (mid_block_tx, mid_block_rx) = std::sync::mpsc::channel();
    let mid_block_thread = std::thread::spawn(move || {
        let res = swatch_mid_block.wait_blocking();
        drop(mid_block_tx.send(res));
    });
    std::thread::sleep(Duration::from_millis(20));

    // Racing watch_fd() during shutdown: every call either succeeds before shutdown or returns ShuttingDown.
    let ex_race = ex.clone();
    let race_thread = std::thread::spawn(move || {
        for _ in 0..32 {
            let (r, _w) = pipe_with(PipeFlags::NONBLOCK | PipeFlags::CLOEXEC).expect("race pipe");
            match ex_race.watch_fd("race-shut", r, Interest::READABLE) {
                Ok(_w) => {}
                Err(RunError::ShuttingDown) => return,
                Err(other) => {
                    panic!("racing watch_fd must return Ok or ShuttingDown, got {other:?}")
                }
            }
            std::thread::yield_now();
        }
    });

    drop(std::fs::remove_dir_all(&tmp));
    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);

    race_thread.join().expect("race_thread join");
    mid_ready_thread.join().expect("mid_ready_thread join");
    let mid_ready_res = mid_ready_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("mid-shutdown ready must complete");
    mid_stream_thread.join().expect("mid_stream_thread join");
    let mid_stream_res = mid_stream_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("mid-shutdown stream must complete");
    assert!(
        matches!(mid_stream_res, Some(Err(RunError::ShuttingDown))),
        "mid-shutdown stream() must yield Err(RunError::ShuttingDown), got {mid_stream_res:?}"
    );
    assert!(
        matches!(mid_ready_res, Err(RunError::ShuttingDown)),
        "mid-shutdown ready() must return RunError::ShuttingDown, got {mid_ready_res:?}"
    );
    mid_block_thread.join().expect("mid_block_thread join");
    let mid_block_res = mid_block_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("mid-shutdown wait_blocking must complete");
    assert!(
        matches!(mid_block_res, Err(RunError::ShuttingDown)),
        "mid-shutdown wait_blocking() must return RunError::ShuttingDown, got {mid_block_res:?}"
    );

    // Post-shutdown wait_blocking(), ready() (polled via dummy waker / stream()), and watch_fd().
    let post_wb = swatch_post.wait_blocking();
    assert!(
        matches!(post_wb, Err(RunError::ShuttingDown)),
        "post-shutdown wait_blocking() must return RunError::ShuttingDown, got {post_wb:?}"
    );
    let mut post_stream = swatch_post.stream();
    let post_stream_item = {
        let mut fut = Box::pin(core::future::poll_fn(|cx| {
            Pin::new(&mut post_stream).poll_next(cx)
        }));
        let waker = std::task::Waker::noop();
        let mut cx = core::task::Context::from_waker(waker);
        fut.as_mut().poll(&mut cx)
    };
    assert!(
        matches!(
            post_stream_item,
            core::task::Poll::Ready(Some(Err(RunError::ShuttingDown)))
        ),
        "post-shutdown stream() must yield Err(RunError::ShuttingDown), got {post_stream_item:?}"
    );
    let (srfd4, _swfd4) = pipe_with(PipeFlags::NONBLOCK | PipeFlags::CLOEXEC).expect("shut pipe 4");
    let post_watch = ex.watch_fd("shut-after", srfd4, Interest::READABLE);
    assert!(
        matches!(post_watch, Err(RunError::ShuttingDown)),
        "post-shutdown watch_fd() must return RunError::ShuttingDown"
    );
}

#[test]
#[ignore = "opt-in live sysfs POLLPRI test (CORE-010 acceptance 13)"]
fn live_watch_fd_sysfs() {
    let rt = init(AppInfo {
        name: "watch-fd-sysfs",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    let candidate = std::path::Path::new("/sys/firmware/acpi/platform_profile");
    if candidate.exists() {
        let mut f = File::open(candidate).expect("open sysfs");
        let mut buf = String::new();
        drop(std::io::Read::read_to_string(&mut f, &mut buf));
        let watch = ex
            .watch_fd("sysfs-pri", f.into(), Interest::PRIORITY)
            .expect("watch_fd sysfs POLLPRI");
        let res = ex.run(
            async move { watch.ready().await },
            Duration::from_millis(50),
        );
        // No change expected during 50ms idle -> Timeout confirms zero spurious wakeups after baseline read.
        assert!(matches!(res, Err(RunError::Timeout)));
    }

    let report = rt.shutdown();
    assert!(!report.timed_out);
}
