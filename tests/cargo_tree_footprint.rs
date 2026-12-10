//! Acceptance 17 dependency footprint check:
//! `cargo tree -p ouro-runtime -e normal` contains only `tokio` (`rt, net, time, sync`)
//! and zero `rayon`, `smol`, `async-executor`, `async-io`, `blocking`, `futures-executor`,
//! or `parking_lot`.

use std::process::Command;

#[test]
fn cargo_tree_normal_dependencies_match_acceptance_17() {
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let out = Command::new("cargo")
        .current_dir(manifest_dir)
        .args([
            "tree",
            "-p",
            "ouro-runtime",
            "-e",
            "normal",
            "--locked",
            "-f",
            "{p} [{f}]",
        ])
        .output()
        .expect("run cargo tree");

    assert!(
        out.status.success(),
        "cargo tree failed:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let tree = String::from_utf8_lossy(&out.stdout);

    let forbidden = [
        "rayon ",
        "smol ",
        "async-executor ",
        "async-io ",
        "blocking ",
        "futures-executor ",
        "parking_lot ",
    ];
    for crate_prefix in forbidden {
        assert!(
            !tree.contains(crate_prefix),
            "forbidden crate {crate_prefix:?} found in cargo tree:\n{tree}"
        );
    }

    let tokio_line = tree
        .lines()
        .find(|line| line.contains("tokio v"))
        .expect("tokio must be present in normal dependencies");
    for req_feat in ["rt", "net", "time", "sync"] {
        assert!(
            tokio_line.contains(req_feat),
            "tokio missing required feature {req_feat:?}: {tokio_line}"
        );
    }
    for bad_feat in [
        "rt-multi-thread",
        "fs",
        "process",
        "signal",
        "macros",
        "io-util",
        "full",
    ] {
        assert!(
            !tokio_line.contains(bad_feat),
            "tokio has forbidden feature {bad_feat:?}: {tokio_line}"
        );
    }
}
