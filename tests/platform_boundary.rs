//! Platform boundary source check (CORE-010 acceptance 25, F24).
//!
//! Asserts that Linux-only APIs (`/proc`, `setpriv`, `command_fds`, `OwnedFd`, `RawFd`,
//! `pidfd`, `XDG_RUNTIME_DIR`, `CommandExt`) appear only inside `#[cfg(target_os = "linux")]`
//! modules in `src/`.

use std::collections::HashSet;
use std::fs;
use std::path::Path;

const LINUX_ONLY_TOKENS: &[&str] = &[
    "/proc",
    "setpriv",
    "command_fds",
    "OwnedFd",
    "RawFd",
    "pidfd",
    "XDG_RUNTIME_DIR",
    "CommandExt",
];

fn linux_gated_modules(lib_rs: &str) -> HashSet<String> {
    let mut gated = HashSet::new();
    let lines: Vec<&str> = lib_rs.lines().collect();
    for (idx, line) in lines.iter().enumerate() {
        let trimmed = line.trim();
        let mod_name = trimmed
            .strip_prefix("pub mod ")
            .or_else(|| trimmed.strip_prefix("mod "))
            .and_then(|rest| rest.strip_suffix(';'))
            .map(str::trim);
        if let Some(name) = mod_name {
            let mut j = idx;
            let mut is_linux_gated = false;
            while j > 0 {
                j -= 1;
                let prev = lines[j].trim();
                if prev.is_empty() || prev.starts_with("//") {
                    continue;
                }
                if prev.starts_with("#[") {
                    if prev.contains("target_os = \"linux\"") {
                        is_linux_gated = true;
                        break;
                    }
                    continue;
                }
                break;
            }
            if is_linux_gated {
                gated.insert(name.to_owned());
            }
        }
    }
    gated
}

#[test]
fn linux_only_apis_stay_inside_linux_cfg_modules() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let src_dir = manifest_dir.join("src");
    let lib_rs = fs::read_to_string(src_dir.join("lib.rs")).expect("read src/lib.rs");
    let gated = linux_gated_modules(&lib_rs);

    assert!(gated.contains("watch_fd"), "watch_fd must be linux-gated");
    assert!(gated.contains("process"), "process must be linux-gated");
    assert!(
        gated.contains("pre_thread"),
        "pre_thread must be linux-gated"
    );
    assert!(gated.contains("relaunch"), "relaunch must be linux-gated");
    assert!(
        gated.contains("gpu_faults"),
        "gpu_faults must be linux-gated"
    );

    for entry in fs::read_dir(&src_dir).expect("read src/") {
        let path = entry.expect("dir entry").path();
        if path.extension().and_then(|e| e.to_str()) != Some("rs") {
            continue;
        }
        let stem = path
            .file_stem()
            .and_then(|s| s.to_str())
            .expect("file stem");
        if gated.contains(stem) {
            continue;
        }
        let content = fs::read_to_string(&path).expect("read source file");
        for (line_no, line) in content.lines().enumerate() {
            let trimmed = line.trim();
            if trimmed.starts_with("//") {
                continue;
            }
            for token in LINUX_ONLY_TOKENS {
                assert!(
                    !line.contains(token),
                    "portable module src/{stem}.rs:{} references Linux-only token {token:?}: {line}",
                    line_no + 1
                );
            }
        }
    }
}
