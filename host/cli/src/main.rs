//! `roc-temporal`: build one Temporal worker executable from a Roc workflow app and a Roc
//! activity app.
//!
//! A Roc executable normally holds exactly one app, but a worker should host both workflows
//! (deterministic, on the `workflow` platform) and Activities (side effects, on the `activity`
//! platform). So this tool:
//!   1. compiles each app with `roc build` against the platform's empty host archive, which makes
//!      Roc stop at "missing host symbols" but keep the compiled app object (`--keep-temp`);
//!   2. merges each app's objects and makes everything except its entry points local, because
//!      every Roc app's static data uses the same global names (`_roc__d0`, ...);
//!   3. checks that every Roc runtime/hosted symbol the apps import is provided by the host
//!      (they are weak imports: a missing one would only fail at runtime);
//!   4. links both objects with the worker host (`libroc_temporal_worker.a`) using `cc`.

use std::{
    collections::BTreeSet,
    env, fs,
    path::{Path, PathBuf},
    process::{Command, ExitCode, Stdio},
    time::SystemTime,
};

const ROC_VERSION: &str = "0.1.0";
const WORKER_LIB: &str = "libroc_temporal_worker.a";

struct App {
    kind: &'static str,
    file: &'static str,
    exports: &'static [&'static str],
}

const WORKFLOWS: App = App { kind: "workflow", file: "workflows.roc", exports: &["roc_workflow_run", "roc_workflow_names_json"] };
const ACTIVITIES: App = App { kind: "activity", file: "activities.roc", exports: &["roc_activity_run", "roc_activity_names_json"] };

/// Every symbol a Roc app may import that the worker host defines.
const HOST_SYMBOLS: &[&str] = &[
    "roc_alloc", "roc_dealloc", "roc_realloc", "roc_dbg", "roc_expect_failed", "roc_crashed",
    "roc_tw_start_activity", "roc_tw_start_timer", "roc_tw_await", "roc_tw_await_any", "roc_tw_log",
    "roc_ta_log", "roc_ta_sleep_ms", "roc_ta_heartbeat", "roc_ta_is_cancelled", "roc_ta_attempt",
];

const USAGE: &str = "\
roc-temporal: build one Temporal worker binary from Roc workflow and activity apps

Usage:
  roc-temporal init [PROJECT_DIR]                Create a new project (an example to edit)
  roc-temporal build [PROJECT_DIR] [-o OUTPUT]   Build PROJECT_DIR/workflows.roc and/or
                                                 PROJECT_DIR/activities.roc into one worker
  roc-temporal check [PROJECT_DIR]               Type-check the apps (roc check)
  roc-temporal sync [PROJECT_DIR]                Rewrite PROJECT_DIR/.roc-temporal (the platforms
                                                 and `temporal` package) for this roc-temporal
  roc-temporal --version

A project's apps import the platforms from PROJECT_DIR/.roc-temporal/, which init creates and
build/check keep in sync with this roc-temporal version (it is generated: don't edit or commit it).

Options:
  -o, --output <path>     Output executable          [default: PROJECT_DIR/worker]
  --roc <path>            Roc compiler                [default: $ROC, else `roc` on PATH]
  --worker-lib <path>     Worker host static library  [default: $ROC_TEMPORAL_WORKER_LIB, else
                          libroc_temporal_worker.a next to this executable]
  -v, --verbose           Print the commands being run

Run the built worker with --help for its connection options.
";

struct Opts {
    command: String,
    project: PathBuf,
    output: Option<PathBuf>,
    roc: Option<PathBuf>,
    worker_lib: Option<PathBuf>,
    verbose: bool,
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn parse_args() -> Result<Opts, String> {
    let mut args = env::args().skip(1);
    let mut o = Opts { command: String::new(), project: PathBuf::from("."), output: None, roc: None, worker_lib: None, verbose: false };
    let mut positional = vec![];
    while let Some(a) = args.next() {
        match a.as_str() {
            "-h" | "--help" => {
                print!("{USAGE}");
                std::process::exit(0);
            }
            "--version" | "-V" => {
                println!("roc-temporal {} (for Roc {ROC_VERSION})", env!("CARGO_PKG_VERSION"));
                std::process::exit(0);
            }
            "-o" | "--output" => o.output = Some(args.next().ok_or("-o needs a path")?.into()),
            "--roc" => o.roc = Some(args.next().ok_or("--roc needs a path")?.into()),
            "--worker-lib" => o.worker_lib = Some(args.next().ok_or("--worker-lib needs a path")?.into()),
            "-v" | "--verbose" => o.verbose = true,
            s if s.starts_with('-') => return Err(format!("unknown option {s}\n\n{USAGE}")),
            s => positional.push(s.to_string()),
        }
    }
    let mut positional = positional.into_iter();
    o.command = positional.next().ok_or(format!("missing command\n\n{USAGE}"))?;
    if let Some(p) = positional.next() {
        o.project = p.into();
    }
    if let Some(extra) = positional.next() {
        return Err(format!("unexpected argument {extra}"));
    }
    Ok(o)
}

fn run() -> Result<(), String> {
    let o = parse_args()?;
    match o.command.as_str() {
        "init" => init(&o),
        "sync" => sync(&o.project),
        "build" => {
            sync_if_vendored(&o.project)?;
            build(&o)
        }
        "check" => {
            sync_if_vendored(&o.project)?;
            check(&o)
        }
        other => Err(format!("unknown command {other}\n\n{USAGE}")),
    }
}

// ---------------------------------------------------------------- helpers

fn find_in_path(name: &str) -> Option<PathBuf> {
    env::var_os("PATH").and_then(|paths| env::split_paths(&paths).map(|d| d.join(name)).find(|p| p.is_file()))
}

fn roc_path(o: &Opts) -> Result<PathBuf, String> {
    let roc = o
        .roc
        .clone()
        .or_else(|| env::var_os("ROC").map(PathBuf::from))
        .or_else(|| find_in_path("roc"))
        .ok_or("Roc not found: install Roc 0.1.0 and put `roc` on PATH, or set $ROC / pass --roc")?;
    let out = Command::new(&roc).arg("version").output().map_err(|e| format!("running {}: {e}", roc.display()))?;
    let version = String::from_utf8_lossy(&out.stdout);
    if !version.contains(ROC_VERSION) {
        eprintln!("warning: roc-temporal is built for Roc {ROC_VERSION}, found: {}", version.trim());
    }
    Ok(roc)
}

fn apps_in(project: &Path) -> Result<Vec<(&'static App, PathBuf)>, String> {
    let apps: Vec<_> = [&WORKFLOWS, &ACTIVITIES]
        .into_iter()
        .map(|a| (a, project.join(a.file)))
        .filter(|(_, p)| p.is_file())
        .collect();
    if apps.is_empty() {
        return Err(format!("{} has neither workflows.roc nor activities.roc", project.display()));
    }
    Ok(apps)
}

fn run_cmd(cmd: &mut Command, verbose: bool) -> Result<String, String> {
    if verbose {
        eprintln!("+ {cmd:?}");
    }
    let out = cmd.output().map_err(|e| format!("could not run {:?}: {e}", cmd.get_program()))?;
    let text = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    if !out.status.success() {
        return Err(format!("{:?} failed:\n{text}", cmd.get_program()));
    }
    Ok(text)
}

/// (roc target name, ld -arch name)
fn native_target() -> Result<(&'static str, &'static str), String> {
    match (env::consts::OS, env::consts::ARCH) {
        ("macos", "aarch64") => Ok(("arm64mac", "arm64")),
        ("macos", "x86_64") => Ok(("x64mac", "x86_64")),
        ("linux", "aarch64") => Ok(("arm64linux", "aarch64")),
        ("linux", "x86_64") => Ok(("x64linux", "x86_64")),
        (os, arch) => Err(format!("unsupported platform {os}/{arch}")),
    }
}

/// System libraries the Rust worker host needs (`cargo rustc --print native-static-libs`).
fn native_link_args() -> Vec<String> {
    if let Ok(v) = env::var("ROC_TEMPORAL_LINK_ARGS") {
        return v.split_whitespace().map(String::from).collect();
    }
    let args: &[&str] = match env::consts::OS {
        "macos" => &["-framework", "CoreFoundation", "-framework", "Security", "-framework", "IOKit", "-liconv", "-lc", "-lm"],
        _ => &["-lgcc_s", "-lutil", "-lrt", "-lpthread", "-lm", "-ldl", "-lc"],
    };
    args.iter().map(|s| s.to_string()).collect()
}

fn worker_lib(o: &Opts) -> Result<PathBuf, String> {
    let lib = o
        .worker_lib
        .clone()
        .or_else(|| env::var_os("ROC_TEMPORAL_WORKER_LIB").map(PathBuf::from))
        .or_else(|| env::current_exe().ok().and_then(|e| e.parent().map(|d| d.join(WORKER_LIB))))
        .ok_or("cannot locate libroc_temporal_worker.a")?;
    if !lib.is_file() {
        return Err(format!(
            "worker host library not found at {}: pass --worker-lib or set ROC_TEMPORAL_WORKER_LIB",
            lib.display()
        ));
    }
    Ok(lib)
}

/// Roc's cache of temp directories (where `--keep-temp` leaves the compiled objects).
fn roc_tmp_root() -> Option<PathBuf> {
    let home = env::var_os("HOME").map(PathBuf::from)?;
    Some(match env::consts::OS {
        "macos" => home.join("Library/Caches/roc/tmp"),
        _ => env::var_os("XDG_CACHE_HOME").map(PathBuf::from).unwrap_or(home.join(".cache")).join("roc/tmp"),
    })
}

/// The directory `roc build --keep-temp` reported. Roc wraps long paths across lines, so join
/// the lines that follow the "Kept temporary directory:" heading. Falls back to the newest temp
/// dir created since `started` that holds an app object.
fn kept_temp_dir(log: &str, started: SystemTime) -> Option<PathBuf> {
    let mut lines = log.lines().skip_while(|l| !l.contains("Kept temporary directory"));
    lines.next();
    let joined: String = lines.take_while(|l| !l.trim().is_empty()).map(str::trim).collect();
    let joined = joined.trim_end_matches('.');
    if !joined.is_empty() {
        let p = PathBuf::from(joined);
        if p.is_dir() {
            return Some(p);
        }
    }
    let root = roc_tmp_root()?;
    fs::read_dir(root)
        .ok()?
        .filter_map(Result::ok)
        .filter(|e| e.metadata().and_then(|m| m.modified()).is_ok_and(|t| t >= started))
        .map(|e| e.path())
        .filter(|p| app_objects(p).is_ok_and(|v| !v.is_empty()))
        .max_by_key(|p| fs::metadata(p).and_then(|m| m.modified()).ok())
}

fn app_objects(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let mut objs: Vec<_> = fs::read_dir(dir)
        .map_err(|e| format!("reading {}: {e}", dir.display()))?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| {
            let n = p.file_name().unwrap_or_default().to_string_lossy();
            n.ends_with(".o") && (n.starts_with("roc_app_") || n.starts_with("roc_static_data_"))
        })
        .collect();
    objs.sort();
    Ok(objs)
}

fn undefined_symbols(obj: &Path, verbose: bool) -> Result<BTreeSet<String>, String> {
    let out = run_cmd(Command::new("nm").arg("-u").arg(obj), verbose)?;
    Ok(out
        .lines()
        .map(|l| l.trim().trim_start_matches('_').to_string())
        .filter(|s| !s.is_empty())
        .collect())
}

// ---------------------------------------------------------------- commands

fn check(o: &Opts) -> Result<(), String> {
    let roc = roc_path(o)?;
    for (_, file) in apps_in(&o.project)? {
        let out = run_cmd(Command::new(&roc).arg("check").arg(&file), o.verbose)?;
        print!("{out}");
    }
    Ok(())
}

fn build(o: &Opts) -> Result<(), String> {
    let roc = roc_path(o)?;
    let lib = worker_lib(o)?;
    let (target, arch) = native_target()?;
    let apps = apps_in(&o.project)?;
    let output = o.output.clone().unwrap_or_else(|| o.project.join("worker"));
    let work = env::temp_dir().join(format!("roc-temporal-{}", std::process::id()));
    fs::create_dir_all(&work).map_err(|e| format!("creating {}: {e}", work.display()))?;

    let mut link_objects = vec![];
    for (app, file) in &apps {
        eprintln!("compiling {} ({} app)", file.display(), app.kind);
        let started = SystemTime::now();
        let mut cmd = Command::new(&roc);
        cmd.args(["build", "--keep-temp", "--no-cache"])
            .arg(format!("--target={target}"))
            .arg(format!("--output={}", work.join("roc_stub_exe").display()))
            .arg(file)
            .stdin(Stdio::null());
        if o.verbose {
            eprintln!("+ {cmd:?}");
        }
        let out = cmd.output().map_err(|e| format!("running roc: {e}"))?;
        let log = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        // The platforms ship an empty host archive, so a clean compile ends in "missing host
        // symbols". Anything else that failed is a real error in the app.
        let compile_ok = out.status.success() || only_missing_host_symbols(&log);
        if !compile_ok {
            return Err(format!("roc build {} failed:\n{log}", file.display()));
        }
        let dir = kept_temp_dir(&log, started).ok_or_else(|| format!("could not find Roc's temp directory in:\n{log}"))?;
        let objs = app_objects(&dir)?;
        if !objs.iter().any(|p| p.file_name().unwrap_or_default().to_string_lossy().starts_with("roc_app_")) {
            return Err(format!("no compiled app object in {}", dir.display()));
        }

        // Merge and localise everything except the entry points.
        let merged = work.join(format!("{}_app.o", app.kind));
        localise(&objs, &merged, app.exports, arch, o.verbose)?;
        let _ = fs::remove_dir_all(&dir);

        // Every roc_* import must be something the host defines.
        let unknown: Vec<_> = undefined_symbols(&merged, o.verbose)?
            .into_iter()
            .filter(|s| s.starts_with("roc_") && !HOST_SYMBOLS.contains(&s.as_str()))
            .collect();
        if !unknown.is_empty() {
            return Err(format!(
                "{} imports host functions this roc-temporal does not provide: {}\n\
                 (is the app using a platform from a different roc-temporal version?)",
                file.display(),
                unknown.join(", ")
            ));
        }
        link_objects.push(merged);
    }

    // A project may have only one of the two apps: stub out the other's entry points.
    let missing: Vec<_> = [&WORKFLOWS, &ACTIVITIES].into_iter().filter(|a| !apps.iter().any(|(b, _)| b.kind == a.kind)).collect();
    if !missing.is_empty() {
        let src = work.join("absent_apps.c");
        let mut c = String::from(ABSENT_PRELUDE);
        for a in missing {
            c.push_str(&format!(
                "RocStr {names}(void) {{ return empty_list_json(); }}\nTry {run}(RocStr a, RocStr b) {{ (void)a; (void)b; abort(); }}\n",
                names = a.exports[1],
                run = a.exports[0]
            ));
        }
        fs::write(&src, c).map_err(|e| e.to_string())?;
        let obj = work.join("absent_apps.o");
        run_cmd(Command::new("cc").arg("-c").arg(&src).arg("-o").arg(&obj), o.verbose)?;
        link_objects.push(obj);
    }

    eprintln!("linking {}", output.display());
    let mut cmd = Command::new("cc");
    cmd.arg("-o").arg(&output).args(&link_objects).arg(&lib).args(native_link_args());
    let out = run_cmd(&mut cmd, o.verbose)?;
    // Roc objects carry no platform load command and the crypto objects in the host may target a
    // newer macOS than the link: both are harmless linker noise.
    for line in out.lines().filter(|l| {
        o.verbose || !(l.contains("no platform load command") || l.contains("was built for newer") || l.trim().is_empty())
    }) {
        eprintln!("{line}");
    }
    let _ = fs::remove_dir_all(&work);
    eprintln!("built {}", output.display());
    Ok(())
}

/// True if the only error Roc reported is the expected "missing host symbols".
fn only_missing_host_symbols(log: &str) -> bool {
    let errors: Vec<_> = log.lines().filter(|l| l.contains("── ✗")).collect();
    !errors.is_empty() && errors.iter().all(|l| l.contains("missing host symbols"))
}

fn localise(objs: &[PathBuf], out: &Path, exports: &[&str], arch: &str, verbose: bool) -> Result<(), String> {
    if env::consts::OS == "macos" {
        let mut cmd = Command::new("ld");
        cmd.args(["-r", "-arch", arch]).args(objs);
        for e in exports {
            cmd.arg("-exported_symbol").arg(format!("_{e}"));
        }
        cmd.arg("-o").arg(out);
        run_cmd(&mut cmd, verbose)?;
    } else {
        let merged = out.with_extension("merged.o");
        run_cmd(Command::new("ld").arg("-r").args(objs).arg("-o").arg(&merged), verbose)?;
        let mut cmd = Command::new("objcopy");
        for e in exports {
            cmd.arg(format!("--keep-global-symbol={e}"));
        }
        cmd.arg(&merged).arg(out);
        run_cmd(&mut cmd, verbose)?;
    }
    Ok(())
}

const ABSENT_PRELUDE: &str = "\
// Generated by roc-temporal: entry points for an app this worker does not include.
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
typedef struct { uint8_t *bytes; size_t cap; size_t len; } RocStr;
typedef struct { RocStr payload; uint8_t tag; } Try;
static RocStr empty_list_json(void) {
  RocStr s; memset(&s, 0, sizeof s); memcpy(&s, \"[]\", 2); ((uint8_t *)&s)[23] = 2 | 0x80; return s;
}
";

// ---------------------------------------------------------------- init / sync
//
// Roc only accepts relative (or URL) platform paths, and a project's platforms must match the
// worker host this CLI links, so each project carries a generated copy in `.roc-temporal/`.

const VENDOR_DIR: &str = ".roc-temporal";

/// (path inside .roc-temporal, contents)
const VENDORED: &[(&str, &str)] = &[
    ("platform/workflow/main.roc", include_str!("../../../platform/workflow/main.roc")),
    ("platform/workflow/Host.roc", include_str!("../../../platform/workflow/Host.roc")),
    ("platform/workflow/Workflow.roc", include_str!("../../../platform/workflow/Workflow.roc")),
    ("platform/activity/main.roc", include_str!("../../../platform/activity/main.roc")),
    ("platform/activity/Host.roc", include_str!("../../../platform/activity/Host.roc")),
    ("platform/activity/Activity.roc", include_str!("../../../platform/activity/Activity.roc")),
    ("temporal/main.roc", include_str!("../../../temporal/main.roc")),
    ("temporal/Temporal.roc", include_str!("../../../temporal/Temporal.roc")),
];

/// Roc targets the platforms declare; each gets an empty host archive (see module docs).
const TARGETS: &[&str] = &["arm64mac", "x64mac", "arm64linux", "x64linux"];

/// The starter project: examples/hello, with paths pointing into .roc-temporal.
const STARTER: &[(&str, &str)] = &[
    ("workflows.roc", include_str!("../../../examples/hello/workflows.roc")),
    ("activities.roc", include_str!("../../../examples/hello/activities.roc")),
    ("api/main.roc", include_str!("../../../examples/hello/api/main.roc")),
    ("api/Api.roc", include_str!("../../../examples/hello/api/Api.roc")),
];

fn write(path: &Path, contents: &[u8]) -> Result<(), String> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir).map_err(|e| format!("creating {}: {e}", dir.display()))?;
    }
    fs::write(path, contents).map_err(|e| format!("writing {}: {e}", path.display()))
}

fn sync(project: &Path) -> Result<(), String> {
    let dir = project.join(VENDOR_DIR);
    for (rel, text) in VENDORED {
        write(&dir.join(rel), text.as_bytes())?;
    }
    for platform in ["workflow", "activity"] {
        for t in TARGETS {
            write(&dir.join(format!("platform/{platform}/targets/{t}/libhost.a")), b"!<arch>\n")?;
        }
    }
    write(&dir.join("VERSION"), env!("CARGO_PKG_VERSION").as_bytes())
}

fn sync_if_vendored(project: &Path) -> Result<(), String> {
    if project.join(VENDOR_DIR).is_dir() { sync(project) } else { Ok(()) }
}

fn init(o: &Opts) -> Result<(), String> {
    let p = &o.project;
    if apps_in(p).is_ok() {
        return Err(format!("{} already has workflows.roc or activities.roc", p.display()));
    }
    for (rel, text) in STARTER {
        let text = text
            .replace("\"../../platform/", "\".roc-temporal/platform/")
            .replace("\"../../../temporal/", "\"../.roc-temporal/temporal/");
        write(&p.join(rel), text.as_bytes())?;
    }
    write(&p.join(".gitignore"), b"# generated by roc-temporal\n.roc-temporal/\nworker\n")?;
    sync(p)?;
    println!("created a roc-temporal project in {}", p.display());
    println!();
    println!("  api/Api.roc       workflow and Activity definitions (names and types)");
    println!("  workflows.roc     workflow implementations (deterministic: workflow platform)");
    println!("  activities.roc    Activity implementations (side effects: activity platform)");
    println!();
    println!("next:");
    println!("  roc-temporal build {}", p.display());
    println!("  {} --task-queue hello", p.join("worker").display());
    println!("  temporal workflow execute --type greeting --task-queue hello --input '{{\"name\": \"Roc\", \"pause_secs\": 2}}'");
    Ok(())
}
