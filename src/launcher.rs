use std::{
    env, fs,
    path::{Path, PathBuf},
    process::{Command, ExitCode},
};

fn usage(program: &str) {
    eprintln!("{program} [main.rs|bot.rs] [--config FILE] [--fetch-schema] [--check-config]");
}

fn runtime_rlibs() -> Result<Vec<PathBuf>, String> {
    let exe = env::current_exe().map_err(|e| format!("cannot locate launcher: {e}"))?;
    let target = exe
        .ancestors()
        .find(|path| path.join("deps").is_dir() && path.join("build").is_dir())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/debug"));
    let deps = target.join("deps");
    let mut candidates = fs::read_dir(&deps)
        .ok()
        .into_iter()
        .flat_map(|entries| entries.filter_map(|entry| entry.ok().map(|e| e.path())))
        .collect::<Vec<_>>();
    let build = target.join("build");
    if let Ok(entries) = fs::read_dir(&build) {
        for entry in entries.flatten() {
            if let Ok(hashes) = fs::read_dir(entry.path()) {
                for hash in hashes.flatten() {
                    let out = hash.path().join("out");
                    if let Ok(files) = fs::read_dir(out) {
                        candidates.extend(files.flatten().map(|file| file.path()));
                    }
                }
            }
        }
    }
    candidates.retain(|path| {
        path.file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("libll_rust-") && n.ends_with(".rlib"))
    });
    candidates.sort_by_key(|path| fs::metadata(path).and_then(|m| m.modified()).ok());
    candidates.reverse();
    if candidates.is_empty() {
        Err({
            format!(
                "libll_rust rlib not found below {}; build with Cargo first",
                target.display()
            )
        })
    } else {
        Ok(candidates)
    }
}

fn compile_and_run(source: &Path, child_args: &[String]) -> Result<ExitCode, String> {
    let source = fs::canonicalize(source)
        .map_err(|e| format!("cannot read entrypoint {}: {e}", source.display()))?;
    let temp = env::temp_dir().join(format!("ll-rust-entrypoint-{}", std::process::id()));
    fs::create_dir_all(&temp)
        .map_err(|e| format!("cannot create temporary build directory: {e}"))?;
    let unit = temp.join("main.rs");
    let output = temp.join("entrypoint");
    let escaped = source
        .to_string_lossy()
        .replace('\\', "\\\\")
        .replace('"', "\\\"");
    let generated = format!(
        r#"#![allow(dead_code, unused_imports)]
use ll_rust::{{Bot, Context, NativeBot, Result, Store}};
include!("{escaped}");
fn main() -> std::process::ExitCode {{
    ll_rust::run_entrypoint(std::env::args().skip(1), bot)
}}
"#
    );
    fs::write(&unit, generated).map_err(|e| format!("cannot write temporary build unit: {e}"))?;
    let mut compiled = false;
    for rlib in runtime_rlibs()? {
        let deps = rlib.parent().unwrap();
        let mut command = Command::new("rustc");
        command
            .args([
                "--edition",
                "2021",
                unit.to_str().unwrap(),
                "-o",
                output.to_str().unwrap(),
            ])
            .arg("--extern")
            .arg(format!("ll_rust={}", rlib.display()))
            .arg("-L")
            .arg(format!("dependency={}", deps.display()))
            .arg("-L")
            .arg(format!(
                "dependency={}",
                PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                    .join("target/debug/deps")
                    .display()
            ));
        if let Ok(packages) =
            fs::read_dir(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/debug/build"))
        {
            for package in packages.flatten() {
                if let Ok(hashes) = fs::read_dir(package.path()) {
                    for hash in hashes.flatten() {
                        let out = hash.path().join("out");
                        if out.is_dir() {
                            command
                                .arg("-L")
                                .arg(format!("dependency={}", out.display()));
                        }
                    }
                }
            }
        }
        let status = command
            .status()
            .map_err(|e| format!("cannot invoke rustc: {e}"))?;
        if status.success() {
            compiled = true;
            break;
        }
    }
    if !compiled {
        let _ = fs::remove_dir_all(&temp);
        return Err("entrypoint compilation failed".into());
    }
    let mut child = Command::new(&output)
        .args(child_args)
        .spawn()
        .map_err(|e| format!("cannot run compiled entrypoint: {e}"))?;
    #[cfg(unix)]
    {
        let child_pid = child.id() as libc::pid_t;
        ctrlc::set_handler(move || unsafe {
            // Signal handlers run on ctrlc's dedicated thread, not in the OS
            // signal context; forwarding SIGINT lets the runtime drain cleanly.
            libc::kill(child_pid, libc::SIGINT);
        })
        .map_err(|e| format!("cannot install launcher signal forwarder: {e}"))?;
    }
    let status = child
        .wait()
        .map_err(|e| format!("cannot wait for compiled entrypoint: {e}"))?;
    let _ = fs::remove_dir_all(&temp);
    Ok(status
        .code()
        .and_then(|code| u8::try_from(code).ok())
        .map(ExitCode::from)
        .unwrap_or_else(|| ExitCode::from(1)))
}

fn main() -> ExitCode {
    let mut args = env::args().skip(1).collect::<Vec<_>>();
    let program = env::args().next().unwrap_or_else(|| "ll-rust".into());
    let defaults = if program.ends_with("/bot") || program == "bot" {
        [
            PathBuf::from("bot.rs"),
            PathBuf::from("src/launcher/bot.rs"),
        ]
    } else {
        [PathBuf::from("main.rs"), PathBuf::from("src/main.rs")]
    };
    let source = if args.first().is_some_and(|a| !a.starts_with('-')) {
        PathBuf::from(args.remove(0))
    } else {
        defaults
            .into_iter()
            .find(|path| path.exists())
            .unwrap_or_else(|| PathBuf::from("main.rs"))
    };
    if !source.exists() {
        usage(&program);
        eprintln!("entrypoint not found: {}", source.display());
        return ExitCode::from(2);
    }
    let source_text = match fs::read_to_string(&source) {
        Ok(text) => text,
        Err(error) => {
            eprintln!("cannot read entrypoint {}: {error}", source.display());
            return ExitCode::from(1);
        }
    };
    if ll_rust::dsl_runtime::is_dsl_source(&source, &source_text) {
        return ll_rust::dsl_runtime::run(&source, args);
    }
    match compile_and_run(&source, &args) {
        Ok(code) => code,
        Err(error) => {
            eprintln!("launcher error: {error}");
            ExitCode::from(1)
        }
    }
}
