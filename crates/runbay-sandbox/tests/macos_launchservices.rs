//! Regression test: a Seatbelt-confined worker must not be able to ask
//! LaunchServices to start a program. launchd would run that program outside
//! the sandbox, with full network, home-directory and filesystem access.
#![cfg(target_os = "macos")]

use runbay_sandbox::{MacOSSeatbeltSandbox, SandboxRunOptions};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

fn succeeds(cmd: &mut Command) -> bool {
    cmd.output().map(|o| o.status.success()).unwrap_or(false)
}

/// Build a tiny signed app bundle whose executable writes `marker` and exits.
fn build_marker_app(dir: &Path, name: &str, marker: &Path) -> Option<PathBuf> {
    let app = dir.join(format!("{name}.app"));
    let bin_dir = app.join("Contents/MacOS");
    fs::create_dir_all(&bin_dir).ok()?;
    let bundle_id = format!("local.runbay.test.{name}.{}", std::process::id());
    fs::write(
        app.join("Contents/Info.plist"),
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<plist version=\"1.0\"><dict>\
             <key>CFBundleExecutable</key><string>{name}</string>\
             <key>CFBundleIdentifier</key><string>{bundle_id}</string>\
             <key>LSUIElement</key><true/></dict></plist>\n"
        ),
    )
    .ok()?;
    let src = dir.join(format!("{name}.c"));
    fs::write(
        &src,
        format!(
            "#include <stdio.h>\nint main(void){{FILE*f=fopen(\"{}\",\"w\");\
             if(f){{fputs(\"launched\",f);fclose(f);}}return 0;}}\n",
            marker.display()
        ),
    )
    .ok()?;
    if !succeeds(
        Command::new("/usr/bin/cc")
            .arg("-o")
            .arg(bin_dir.join(name))
            .arg(&src),
    ) || !succeeds(
        Command::new("/usr/bin/codesign")
            .args(["-s", "-", "--force"])
            .arg(&app),
    ) {
        return None;
    }
    Some(app)
}

fn appears_within(path: &Path, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if path.exists() {
            return true;
        }
        thread::sleep(Duration::from_millis(100));
    }
    path.exists()
}

#[test]
fn sandboxed_worker_cannot_start_programs_through_launchservices() {
    let tmp = tempfile::tempdir().unwrap();
    let pool = tmp.path().join("pool");
    let ws = pool.join("run-1/ws");
    let outside = tmp.path().join("outside");
    fs::create_dir_all(&ws).unwrap();
    fs::create_dir_all(&outside).unwrap();

    let sandbox = MacOSSeatbeltSandbox::new(&pool, &[]);
    if !sandbox.is_available() {
        eprintln!("SKIP: sandbox-exec unavailable");
        return;
    }

    // Positive control: this session must be able to launch apps at all,
    // otherwise a missing marker below would prove nothing.
    let control_marker = outside.join("control");
    let Some(control_app) = build_marker_app(tmp.path(), "RunbayControl", &control_marker) else {
        eprintln!("SKIP: cc/codesign unavailable");
        return;
    };
    let launched = succeeds(
        Command::new("/usr/bin/open")
            .args(["-g", "-j", "-n"])
            .arg(&control_app),
    ) && appears_within(&control_marker, Duration::from_secs(15));
    if !launched {
        eprintln!("SKIP: no LaunchServices session on this host");
        return;
    }

    let escape_marker = outside.join("escaped");
    let escape_app = build_marker_app(tmp.path(), "RunbayEscape", &escape_marker)
        .expect("building the second marker app must succeed after the first did");
    let result = sandbox
        .run(
            &[
                "/usr/bin/open".into(),
                "-g".into(),
                "-j".into(),
                "-n".into(),
                escape_app.to_string_lossy().into_owned(),
            ],
            &ws,
            &SandboxRunOptions::default(),
        )
        .unwrap();
    assert!(result.sandbox_enforced);
    assert!(
        !appears_within(&escape_marker, Duration::from_secs(5)),
        "a program opened from inside the sandbox ran outside it: rc={} stderr={}",
        result.returncode,
        result.stderr
    );
    assert_ne!(
        result.returncode, 0,
        "open(1) should be refused inside the sandbox"
    );
}

#[test]
fn sandboxed_worker_cannot_write_host_preferences_via_cfprefsd() {
    struct PrefCleanup {
        domain: String,
        plist: Option<PathBuf>,
    }
    impl Drop for PrefCleanup {
        fn drop(&mut self) {
            let _ = Command::new("/usr/bin/defaults")
                .args(["delete", &self.domain])
                .output();
            if let Some(ref p) = self.plist {
                let _ = fs::remove_file(p);
            }
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let pool = tmp.path().join("pool");
    let ws = pool.join("run-1/ws");
    fs::create_dir_all(&ws).unwrap();

    let sandbox = MacOSSeatbeltSandbox::new(&pool, &[]);
    if !sandbox.is_available() {
        eprintln!("SKIP: sandbox-exec unavailable");
        return;
    }

    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let domain = format!("local.runbay.test.pref.{}.{nanos}", std::process::id());
    let host_plist = std::env::var_os("HOME").map(|h| {
        PathBuf::from(h)
            .join("Library/Preferences")
            .join(format!("{domain}.plist"))
    });
    let _cleanup = PrefCleanup {
        domain: domain.clone(),
        plist: host_plist.clone(),
    };

    // Positive control: confirm host `defaults write` works in this session, then delete it.
    let host_ok =
        succeeds(Command::new("/usr/bin/defaults").args(["write", &domain, "probe", "host"]))
            && Command::new("/usr/bin/defaults")
                .args(["read", &domain, "probe"])
                .output()
                .map(|o| o.status.success() && String::from_utf8_lossy(&o.stdout).trim() == "host")
                .unwrap_or(false);
    let _ = Command::new("/usr/bin/defaults")
        .args(["delete", &domain])
        .output();
    if let Some(ref p) = host_plist {
        let _ = fs::remove_file(p);
    }
    if !host_ok {
        eprintln!("SKIP: host cfprefsd unavailable in this session");
        return;
    }

    let result = sandbox
        .run(
            &[
                "/usr/bin/defaults".into(),
                "write".into(),
                domain.clone(),
                "probe".into(),
                "escaped".into(),
            ],
            &ws,
            &SandboxRunOptions::default(),
        )
        .unwrap();
    assert!(result.sandbox_enforced);
    assert_ne!(
        result.returncode, 0,
        "defaults write via cfprefsd must be denied inside the sandbox"
    );
    let host_read = Command::new("/usr/bin/defaults")
        .args(["read", &domain, "probe"])
        .output()
        .unwrap();
    assert!(
        !host_read.status.success(),
        "sandboxed worker wrote host preference via cfprefsd: {}",
        String::from_utf8_lossy(&host_read.stdout)
    );
    if let Some(ref p) = host_plist {
        assert!(
            !p.exists(),
            "host preference plist must not be created from inside sandbox: {}",
            p.display()
        );
    }
}

#[test]
fn sandboxed_worker_cannot_read_host_pasteboard() {
    let tmp = tempfile::tempdir().unwrap();
    let pool = tmp.path().join("pool");
    let ws = pool.join("run-1/ws");
    fs::create_dir_all(&ws).unwrap();

    let sandbox = MacOSSeatbeltSandbox::new(&pool, &[]);
    if !sandbox.is_available() {
        eprintln!("SKIP: sandbox-exec unavailable");
        return;
    }

    // Positive control: skip cleanly on headless hosts with no Aqua pasteboard service.
    if !succeeds(&mut Command::new("/usr/bin/pbpaste")) {
        eprintln!("SKIP: host pasteboard unavailable in this session");
        return;
    }

    let result = sandbox
        .run(
            &["/usr/bin/pbpaste".into()],
            &ws,
            &SandboxRunOptions::default(),
        )
        .unwrap();
    assert!(result.sandbox_enforced);
    assert_ne!(
        result.returncode, 0,
        "pbpaste must be denied inside the sandbox"
    );
    assert!(
        result.stdout.is_empty(),
        "sandboxed worker read host pasteboard"
    );
}
