extern crate bimap;
extern crate clap;
extern crate console;
extern crate crossbeam;
extern crate ctrlc;
extern crate env_logger;
extern crate execute as ex;
extern crate eyre;
extern crate ignore;
extern crate indicatif;
extern crate num_cpus;
extern crate parking_lot;
extern crate rayon;
extern crate regex;
extern crate tupcompat;
extern crate tupdb;

use std::borrow::Cow;
use std::env::{current_dir, set_current_dir};
use std::fs::{File, OpenOptions};
use std::io::BufWriter;
use std::io::{self, IsTerminal};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use clap::Parser;
use eyre::{eyre, Context, Result};
use indicatif::{
    HumanDuration, MultiProgress, ProgressBar, ProgressDrawTarget, ProgressState, ProgressStyle,
};

use crate::parse::{gather_modified_tupfiles, parse_tupfiles_in_db, parse_tupfiles_in_db_for_dump};
use std::time::{SystemTime, UNIX_EPOCH};
use tupdb::db::{
    delete_db, init_db, is_initialized, log_sqlite_version, start_tup_connection, MiscStatements,
    TupConnectionPool,
};
use tupdb::db::{Node, RowType};
use tupdb::queries::LibSqlQueries;
use tupparser::buffers::NormalPath;
use tupparser::locate_file;
mod build_graph;
mod build_log;
mod build_profile;
mod cancellation;
#[cfg(windows)]
mod elevation;
mod execute;
mod install;
mod monitor;
mod parse;
mod scan;
mod tasks;
use tasks::TaskTargets;
#[cfg(target_os = "linux")]
mod trace_daemon;

static APPNAME: &str = "tuporc";
const SPINNER_TICKS: &[&str] = &["-", "\\", "|", "/", " "];
const PROGRESS_REFRESH_HZ: u8 = 10;
static HIDE_PROGRESS: AtomicBool = AtomicBool::new(false);
#[derive(Clone, Debug)]
pub(crate) struct TermProgress {
    mb: MultiProgress,
    pb_main: ProgressBar,
}

impl TermProgress {
    pub fn new(msg: &'static str) -> Self {
        let pb_main = ProgressBar::hidden();
        let draw_target = if !HIDE_PROGRESS.load(Ordering::Relaxed)
            && io::stdout().is_terminal()
            && io::stderr().is_terminal()
        {
            // The standard stderr target also consults TERM.
            ProgressDrawTarget::term_like_with_hz(
                Box::new(console::Term::buffered_stderr()),
                PROGRESS_REFRESH_HZ,
            )
        } else {
            ProgressDrawTarget::hidden()
        };
        let mb = MultiProgress::with_draw_target(draw_target);
        let pb_main = mb.add(pb_main);
        TermProgress { mb, pb_main }.set_main_with_ticker(msg)
    }

    pub fn get_main(&self) -> ProgressBar {
        self.pb_main.clone()
    }

    pub fn set_main_len(&self, len: u64, msg: &'static str) {
        self.set_counted_main(
            len,
            msg,
            ProgressStyle::with_template(
                "{spinner:.green} [{elapsed_precise}] [{bar:40.cyan/blue}] {pos}/{len} {msg}",
            )
            .unwrap(),
        );
    }

    pub fn set_rule_execution_len(
        &self,
        len: u64,
        eta: impl Fn(&ProgressState) -> Duration + Clone + Send + Sync + 'static,
    ) {
        self.set_counted_main(
            len,
            "Executing rules",
            ProgressStyle::with_template(
                "{spinner:.green} [{elapsed_precise}] [{wide_bar:.cyan/blue}] {pos}/{len} ETA {eta} {msg}",
            )
            .unwrap()
            .with_key(
                "eta",
                move |state: &ProgressState, out: &mut dyn std::fmt::Write| {
                    write!(out, "{:#}", HumanDuration(eta(state))).unwrap();
                },
            ),
        );
    }

    fn set_counted_main(&self, len: u64, msg: &'static str, style: ProgressStyle) {
        self.pb_main.reset();
        self.pb_main.set_length(len);
        self.pb_main
            .set_style(style.progress_chars("#>-").tick_strings(SPINNER_TICKS));
        self.pb_main.set_message(msg);
        self.start_ticker();
    }

    fn start_ticker(&self) {
        if !self.mb.is_hidden() {
            self.pb_main
                .enable_steady_tick(Duration::from_secs(1) / u32::from(PROGRESS_REFRESH_HZ));
        }
    }

    fn set_main_with_ticker(self, msg: &'static str) -> TermProgress {
        self.pb_main.reset();
        self.pb_main.set_style(
            ProgressStyle::with_template("{spinner:.green} [{elapsed_precise}] {msg}")
                .unwrap()
                .tick_strings(SPINNER_TICKS),
        );
        self.pb_main.set_message(msg);
        self.start_ticker();
        self
    }

    fn update_main(&self) {
        if let Some(l) = self.pb_main.length() {
            if self.pb_main.position() < l {
                self.pb_main.inc(1);
            }
        } else {
            self.pb_main.tick();
        }
    }

    pub fn finish(&self, pb: &ProgressBar, _: impl Into<Cow<'static, str>>) {
        pb.finish_and_clear();
    }

    pub fn finish_main(&self, msg: impl Into<Cow<'static, str>>) {
        self.finish(&self.pb_main, msg);
    }

    pub fn abandon(&self, pb: &ProgressBar, msg: impl Into<Cow<'static, str>>) {
        self.println(msg.into());
        pb.finish_and_clear();
    }
    pub fn abandon_main(&self, msg: impl Into<Cow<'static, str>>) {
        self.abandon(&self.pb_main, msg);
    }

    pub fn set_message(&self, msg: impl Into<Cow<'static, str>>) {
        // Update the main progress bar message without printing a new line,
        // to avoid shifting the MultiProgress layout.
        self.pb_main.set_message(msg);
    }

    pub fn println(&self, msg: impl AsRef<str>) {
        build_log::line(format_args!("{}", msg.as_ref()));
        if self.mb.is_hidden() {
            println!("{}", msg.as_ref());
        } else {
            self.mb.suspend(|| println!("{}", msg.as_ref()));
        }
    }

    fn eprintln(&self, msg: &str) {
        if self.mb.is_hidden() {
            build_log::stderr(format_args!("{msg}"));
        } else {
            build_log::line(format_args!("{msg}"));
            self.mb.suspend(|| println!("{}", msg));
        }
    }

    fn rule_style(&self) -> console::Style {
        let style = console::Style::new().for_stderr();
        if self.mb.is_hidden() {
            style.force_styling(false)
        } else {
            style
        }
    }

    fn println_rule(&self, headline: &str, failed: bool, details: &str) {
        if failed {
            let status = self.rule_style().red().apply_to("Fail");
            self.eprintln(&format!("{headline} {status}{details}"));
        } else {
            self.println(format!("{headline}{details}"));
        }
    }

    pub fn clear(&self) {
        self.mb.clear().expect("Failed to clear progress bars");
    }
}

#[derive(clap::Parser)]
#[clap(author, version = "0.1", about = "Tup build system implemented in rust", long_about = None)]
struct Args {
    #[clap(subcommand)]
    command: Option<Action>,
    /// Verbose output of the build steps
    #[clap(long)]
    verbose: bool,
    /// Terminal type for progress rendering. Use dumb to hide progress bars.
    #[clap(long, global = true, value_name = "TERM")]
    term: Option<String>,

    #[clap(long, default_value_t = num_cpus::get() as u32)]
    /// Number of database connections in the pool
    db_pool_size: u32,

    #[cfg(windows)]
    #[clap(long, hide = true, exclusive = true)]
    trace_helper: Option<String>,
}

#[derive(clap::Subcommand)]
enum Action {
    #[clap(about = "Creates a tup database")]
    Init,

    #[clap(about = "Clean and initialize database again")]
    ReInit {
        #[clap(short = 'g', default_value = "false")]
        keep_gen_files: bool,
    },

    #[clap(about = "Scans the file system for changes since the last scan")]
    Scan {
        /// Number of jobs to run in parallel
        #[arg(short = 'j', long = "num-jobs", default_value_t = num_cpus::get() as usize)]
        num_jobs: usize,
    },

    #[clap(about = "Parses the tup files in a tup database")]
    Parse {
        /// Space separated targets to parse
        target: Vec<String>,
        /// keep_going when set, allows builds to continue on error
        #[arg(short = 'k', default_value = "false")]
        keep_going: bool,
        /// skip scanning the filesystem before parse
        #[arg(short = 's', long = "skip-scan", default_value = "false")]
        skip_scan: bool,
        /// Number of jobs to run in parallel
        #[arg(short = 'j', long = "num-jobs", default_value_t = num_cpus::get() as usize)]
        num_jobs: usize,
    },

    /// Print expanded definetask shell recipes without running them.
    PrintTask {
        /// Print the original task body without substituting variables or evaluating its branches.
        #[arg(long, conflicts_with = "json")]
        raw: bool,
        /// Include the source, current preview and commands with deferred wildcards.
        #[arg(long)]
        json: bool,
        /// Task names in the order to print
        #[arg(required = true)]
        name: Vec<String>,
        /// Tupfile containing the tasks
        #[arg(short = 'f', long, default_value = "Tupfile")]
        tupfile: PathBuf,
    },

    /// Build selected targets without installing (default).
    Build(BuildArgs),

    /// Build selected targets, then install after successful verification.
    Install(BuildArgs),
    #[cfg(windows)]
    #[clap(about = "Manage the per-sign-in ETW daemon")]
    TraceDaemon {
        #[command(subcommand)]
        action: elevation::DaemonAction,
    },
    #[cfg(target_os = "linux")]
    #[clap(about = "Manage the Linux eBPF tracing daemon")]
    TraceDaemon {
        #[command(subcommand)]
        action: trace_daemon::DaemonAction,
    },
    #[cfg(windows)]
    #[clap(about = "Stop ETW traces left by exited Tuporc builds")]
    StopTraces {
        /// Check only the trace belonging to this exited build process
        #[arg(long)]
        build_pid: Option<u32>,
    },
    #[clap(
        about = "Monitor the filesystem for changes",
        args_conflicts_with_subcommands = true
    )]
    Monitor {
        #[clap(short = 's', long = "stop")]
        stop: bool,
        #[command(subcommand)]
        action: Option<monitor::MonitorAction>,
    },
    #[clap(about = "Dump variables assigned in tupfiles")]
    DumpVars {
        #[clap(short = 'v', long = "var", default_value = "")]
        var: String,
        #[clap(short = 's', long = "skip-scan", default_value = "false")]
        skip_scan: bool,
    },
}

#[derive(clap::Args)]
struct BuildArgs {
    /// Directories to build recursively or explicit tasks such as '&task{greet}'
    target: Vec<String>,
    /// Continue independent work after an error
    #[arg(short = 'k')]
    keep_going: bool,
    #[arg(short = 'j', long = "num-jobs")]
    num_jobs: Option<NonZeroUsize>,
    /// Skip scanning the filesystem before the build
    #[arg(short = 's', long = "skip-scan")]
    skip_scan: bool,
    #[arg(short = 't', long = "timeout", default_value_t = 3600)]
    timeout: u64,
    /// Write build messages to this path relative to the workspace root.
    #[arg(long)]
    log_file: Option<PathBuf>,
    /// Print elapsed times for scanning, parsing, and running targets.
    #[arg(long)]
    timings: bool,
}

fn is_tupfile<S: AsRef<str>>(s: S) -> bool {
    s.as_ref().eq("Tupfile") || s.as_ref().eq("Tupfile.lua")
}

#[derive(Default)]
struct BuildTimings {
    skip_scan: bool,
    monitor_sync: Option<Duration>,
    scan: Option<Duration>,
    parse: Option<Duration>,
    targets: Option<Duration>,
}

impl BuildTimings {
    fn measure<T>(elapsed: &mut Option<Duration>, phase: impl FnOnce() -> T) -> T {
        let start = Instant::now();
        let result = phase();
        *elapsed = Some(start.elapsed());
        result
    }

    fn print(&self, total: Duration) {
        let format_elapsed = |elapsed: Option<Duration>| match elapsed {
            Some(duration) => format!("{:.3}s", duration.as_secs_f64()),
            None => "not run".to_owned(),
        };
        let scan = if let Some(sync) = self.monitor_sync {
            format!("skipped (monitor sync {:.3}s)", sync.as_secs_f64())
        } else if self.skip_scan {
            "skipped".to_owned()
        } else {
            format_elapsed(self.scan)
        };
        build_log::stdout(format_args!(
            "Build timings: scan {scan}, parse {}, target runs {}, total {:.3}s",
            format_elapsed(self.parse),
            format_elapsed(self.targets),
            total.as_secs_f64(),
        ));
    }
}

fn main() -> ExitCode {
    let start = Instant::now();
    let mut timings = None;
    let status = match run(&mut timings) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            build_log::stderr(format_args!("Error: {error:#}"));
            ExitCode::FAILURE
        }
    };
    if let Some(timings) = timings {
        timings.print(start.elapsed());
    }
    status
}

fn run(timing_summary: &mut Option<BuildTimings>) -> Result<()> {
    let args = Args::parse();
    let command = std::iter::once(APPNAME.to_owned())
        .chain(
            std::env::args_os()
                .skip(1)
                .map(|argument| argument.to_string_lossy().into_owned()),
        )
        .collect::<Vec<_>>()
        .join(" ");
    HIDE_PROGRESS.store(args.term.as_deref() == Some("dumb"), Ordering::Relaxed);
    #[cfg(windows)]
    if let Some(bootstrap) = args.trace_helper {
        return elevation::trace_daemon(&bootstrap);
    }
    let mut logger = env_logger::Builder::from_default_env();
    if matches!(&args.command, Some(Action::Build(opts) | Action::Install(opts)) if opts.log_file.is_some())
    {
        logger.target(env_logger::Target::Pipe(Box::new(build_log::LogStderr)));
    }
    logger.init();
    log_sqlite_version();
    let db_pool_size = args.db_pool_size;
    if let Some(act) = args.command.or_else(|| {
        Some(Action::Build(BuildArgs {
            target: vec![".".to_string()],
            keep_going: false,
            num_jobs: None,
            skip_scan: false,
            timeout: 3600,
            log_file: None,
            timings: false,
        }))
    }) {
        if matches!(
            &act,
            Action::Build(_)
                | Action::Install(_)
                | Action::Parse { .. }
                | Action::Scan { .. }
                | Action::DumpVars { .. }
        ) {
            cancellation::check()?;
        }
        let install = matches!(act, Action::Install(_));
        match act {
            Action::Init => {
                init_db().wrap_err("Failed to initialize .tup/db")?;
            }
            Action::ReInit { keep_gen_files } => {
                change_root()?;
                let root = current_dir()?;
                let _monitor_control = monitor::lock_stopped(&root)?;
                let _build_lock = lock_for_build(&root)?;
                {
                    let pool = start_tup_connection(db_pool_size)
                        .wrap_err("Failed to connect to tup database during reinitialization")?;
                    let conn = pool
                        .get()
                        .wrap_err("Failed to get database connection from pool")?;
                    // check if there is DirPathBuf table in the database
                    if is_initialized(&conn, "DirPathBuf") && !keep_gen_files {
                        conn.for_each_gen_file(|node| {
                            if node.get_type().eq(&RowType::GenF) {
                                let _ = std::fs::remove_file(node.get_name()).or_else(|_| {
                                    log::warn!("No such file {}", node.get_name());
                                    Ok::<(), io::Error>(())
                                });
                            }
                            Ok(())
                        })?;
                        conn.for_each_gen_file(|node| {
                            if node.get_type().eq(&RowType::DirGen) {
                                std::fs::remove_dir_all(node.get_name()).unwrap_or_else(|e| {
                                    eprintln!(
                                        "Failed to remove dir {} due to {}",
                                        node.get_name(),
                                        e
                                    )
                                });
                            }
                            Ok(())
                        })?;
                    }
                }
                delete_db().wrap_err("Reinit: failed to delete the workspace databases")?;
                init_db().wrap_err("Reinit: failed to initialize .tup/db")?;
            }
            Action::Scan {
                num_jobs: _num_jobs,
            } => {
                change_root()?;
                let root = current_dir()?;
                let _workspace_lock = lock_workspace(&root)?;
                let pool = start_tup_connection(args.db_pool_size)
                    .wrap_err("Scan action: could not establish connection to .tup/db")?;

                let term_progress = TermProgress::new("Scanning for files");
                scan::scan_root(&root, pool, &term_progress).wrap_err("Scan failed")?;
                println!("Scan was successful");
            }
            Action::Parse {
                mut target,
                keep_going,
                skip_scan,
                num_jobs: _,
            } => {
                let root = change_root_update_targets(&mut target)?;
                if !target.is_empty() {
                    eprintln!(
                        "Warning: parse action on specific targets is for debug purposes only,\
                     and it may not correctly update all dependencies. Use `tup parse` instead."
                    );
                }

                let tasks = TaskTargets::default();
                let (_build_lock, _workspace_lock, monitor_sync) =
                    lock_for_update(&root, skip_scan)?;
                let skip_scan = skip_scan || monitor_sync.is_some();
                let pool = start_tup_connection(args.db_pool_size)
                    .wrap_err("Parse action: could not establish connection to .tup/db")?;
                let tupfiles = {
                    let term_progress = TermProgress::new("Scanning ");
                    scan_for_modified_tupfiles(&root, &pool, &term_progress, skip_scan)
                        .and_then(|()| get_modified_tupfiles(&pool, &target, &tasks))
                        .inspect_err(|e| {
                            term_progress.abandon_main(format!("Scan failed with error:{}", e))
                        })?
                };
                parse_tupfiles_in_db(pool, tupfiles, root.as_path(), keep_going, &tasks)?;
            }
            Action::PrintTask {
                name,
                tupfile,
                raw,
                json,
            } => {
                use tupparser::transform::TaskRecipeMode;
                let mode = if raw {
                    TaskRecipeMode::Raw
                } else if json {
                    TaskRecipeMode::Report
                } else {
                    TaskRecipeMode::Expanded
                };
                for line in parse::task_recipes(&tupfile, &name, mode)? {
                    println!("{line}");
                }
                return Ok(());
            }
            Action::Build(options) | Action::Install(options) => {
                let BuildArgs {
                    mut target,
                    keep_going,
                    num_jobs,
                    skip_scan,
                    timeout,
                    log_file,
                    timings,
                } = options;
                let profile = build_profile::BuildProfile::detect();
                let num_jobs = num_jobs.map_or_else(|| profile.default_jobs(), NonZeroUsize::get);
                #[cfg(windows)]
                elevation::require_unelevated()?;
                let root = change_root_update_targets(&mut target)?;
                let tasks = TaskTargets::new(&target)?;
                let (_build_lock, _workspace_lock, monitor_sync) =
                    lock_for_update(&root, skip_scan)?;
                if let Some(path) = log_file {
                    let path = root.join(path);
                    build_log::start(&path, &command)
                        .wrap_err_with(|| format!("Could not open build log {}", path.display()))?;
                }
                build_log::stdout(format_args!("Updating db {}", target.join(" ")));
                let term_progress = TermProgress::new("Building ");
                let mut build_timings = BuildTimings {
                    skip_scan,
                    monitor_sync,
                    ..BuildTimings::default()
                };
                let skip_scan = skip_scan || monitor_sync.is_some();
                {
                    let connection_pool = start_tup_connection(args.db_pool_size)
                        .wrap_err("Update action: could not establish connection to .tup/db")?;
                    // Track run status and handle interrupted runs.
                    let previous_mean_rule_time = {
                        let mut conn = connection_pool.get()?;
                        let tx = conn.transaction()?;
                        let now = SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_secs() as i64;
                        let previous_mean = tupdb::db::reset_build_timings(&tx, num_jobs)?;
                        tx.set_run_status("update", "in_progress", now)?;
                        tx.commit()?;
                        previous_mean
                    };
                    let result = (|| -> Result<()> {
                        BuildTimings::measure(&mut build_timings.scan, || {
                            scan_for_modified_tupfiles(
                                &root,
                                &connection_pool,
                                &term_progress,
                                skip_scan,
                            )
                        })?;
                        cancellation::check()?;
                        BuildTimings::measure(&mut build_timings.parse, || {
                            // Refresh producers outside the requested targets before selecting rules.
                            let tupfiles = get_modified_tupfiles(&connection_pool, &[], &tasks)?;
                            parse_tupfiles_in_db(
                                connection_pool.clone(),
                                tupfiles,
                                &root,
                                keep_going,
                                &tasks,
                            )
                        })?;
                        cancellation::check()?;
                        let exec_options = execute::ExecOptions {
                            keep_going,
                            verbose: args.verbose,
                            num_jobs,
                            profile,
                            previous_mean_rule_time,
                            term_progress: TermProgress::new("Executing "),
                            timeout: Duration::from_secs(timeout),
                        };
                        BuildTimings::measure(&mut build_timings.targets, || {
                            execute::execute_targets(
                                &connection_pool,
                                &target,
                                root,
                                &exec_options,
                                install,
                                &tasks,
                            )
                        })?;
                        cancellation::check()
                    })();

                    let status = if result.is_ok() { "success" } else { "failed" };
                    let now = SystemTime::now()
                        .duration_since(SystemTime::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_secs() as i64;
                    let status_result =
                        connection_pool
                            .get()
                            .map_err(eyre::Report::from)
                            .and_then(|conn| {
                                conn.set_run_status("update", status, now)
                                    .map_err(Into::into)
                            });
                    if timings {
                        *timing_summary = Some(build_timings);
                    }
                    if let Err(error) = result {
                        if let Err(status_error) = status_result {
                            log::warn!("Could not record build failure: {status_error}");
                        }
                        return Err(error);
                    }
                    status_result?;
                }
            }
            #[cfg(windows)]
            Action::TraceDaemon { action } => return elevation::manage_daemon(action),
            #[cfg(target_os = "linux")]
            Action::TraceDaemon { action } => return trace_daemon::manage(action),
            #[cfg(windows)]
            Action::StopTraces { build_pid } => return elevation::stop_traces(build_pid),
            Action::Monitor { stop, action } => {
                change_root()?;
                let action = action.unwrap_or(if stop {
                    monitor::MonitorAction::Stop
                } else {
                    monitor::MonitorAction::Start
                });
                return monitor::dispatch(&current_dir()?, db_pool_size, action);
            }
            Action::DumpVars { var, skip_scan, .. } => {
                change_root()?;
                let root = current_dir()?;
                let pool = start_tup_connection(args.db_pool_size)
                    .wrap_err("DumpVars action: could not establish connection to .tup/db")?;
                let term_progress = TermProgress::new("Scanning ");
                let tupfiles =
                    scan_and_get_all_tupfiles(&root, pool.clone(), &term_progress, skip_scan)
                        .inspect_err(|e| {
                            term_progress.abandon_main(format!("Scan failed with error:{}", e))
                        })?;

                let tupfiles_with_vars = {
                    let term_progress = term_progress.set_main_with_ticker("Parsing tupfiles");
                    let tupfiles_with_vars = parse_tupfiles_in_db_for_dump(
                        pool.clone(),
                        tupfiles,
                        root.as_path(),
                        &term_progress,
                        &var,
                    )
                    .inspect_err(|e| {
                        term_progress.abandon_main(format!("Parsing failed with error: {}", e));
                    })?;
                    tupfiles_with_vars
                };
                {
                    let vars_file =
                        File::create("vars.txt").wrap_err("Failed to open vars.txt for write")?;
                    let mut writer = BufWriter::new(vars_file);
                    use std::io::Write;
                    for (tupfile, val) in tupfiles_with_vars {
                        writeln!(&mut writer, "Tupfile: {}", tupfile)?;
                        writeln!(&mut writer, "{}:= {}", var, val)?;
                    }
                    println!("wrote to vars.txt");
                }
            }
        }
    }
    build_log::stdout(format_args!("✔ Done"));
    Ok(())
}

fn change_root_update_targets(target: &mut Vec<String>) -> Result<PathBuf> {
    let curdir = current_dir().wrap_err("Failed to get current directory before changing root")?;
    change_root().wrap_err("Failed to locate and change to tup root")?;
    let root = current_dir().wrap_err("Failed to get current directory after changing root")?;
    if root.ne(&curdir) {
        println!("Changed root to {}", root.display());
        let prefix = curdir.strip_prefix(&root).wrap_err_with(|| {
            format!(
                "Failed to strip new root '{}' from previous cwd '{}'",
                root.display(),
                curdir.display()
            )
        })?;
        // adjust the target paths to be relative to the new root
        for t in target {
            let path: PathBuf = prefix.join(&*t).components().collect();
            *t = NormalPath::new_from_cow_path(Cow::Owned(path)).to_string();
        }
    }
    Ok(root)
}

fn change_root() -> Result<()> {
    let (_, parent) = locate_file(current_dir()?, ".tup/db", "root").ok_or(eyre!(
        ".tup/db not found in current directory or any parent directory\n\
        Please run `{APPNAME} init' to initialize the database"
    ))?;
    set_current_dir(parent.as_path()).map_err(|e| {
        eyre!(
            "Failed to change root to {} due to {}",
            parent.display(),
            &e
        )
    })
}

fn scan_for_modified_tupfiles(
    root: &Path,
    connection_pool: &TupConnectionPool,
    term_progress: &TermProgress,
    skip_scan: bool,
) -> Result<()> {
    cancellation::check()?;
    if !skip_scan {
        scan::scan_root(root, connection_pool.clone(), term_progress)
            .wrap_err("Scan failed while preparing modified tupfiles list")?;
    }
    cancellation::check()?;
    term_progress.finish_main("Finished scanning");
    Ok(())
}

fn get_modified_tupfiles(
    connection_pool: &TupConnectionPool,
    targets: &[String],
    tasks: &TaskTargets,
) -> Result<Vec<Node>> {
    cancellation::check()?;
    let mut conn = connection_pool
        .get()
        .wrap_err("Failed to get database connection from pool")?;
    // conn.execute("PRAGMA optimize" ,[])?;
    let inspect_dirpath_buf = std::env::var("INSPECT_DIRPATHBUF").is_ok();
    gather_modified_tupfiles(&mut conn, targets, inspect_dirpath_buf, tasks)
}

fn scan_and_get_all_tupfiles(
    root: &PathBuf,
    pool: TupConnectionPool,
    term_progress: &TermProgress,
    skip_scan: bool,
) -> Result<Vec<Node>> {
    let _scan_lock = lock_for_build(root)?;
    // Apply an exclusive lock

    if !skip_scan {
        scan::scan_root(root.as_path(), pool.clone(), &term_progress)
            .wrap_err("Scan failed while gathering all tupfiles")?;
    }
    cancellation::check()?;
    term_progress.finish_main("Finished scanning");
    parse::gather_tupfiles(
        pool.get()
            .wrap_err("Failed to get database connection from pool")?,
    )
}

const BUILD_LOCK_PATH: &str = ".tup/build_lock";

fn lock_for_build(root: &Path) -> Result<(File, File)> {
    Ok((lock_build(root)?, lock_workspace(root)?))
}

fn lock_for_update(root: &Path, skip_scan: bool) -> Result<(File, File, Option<Duration>)> {
    let build = lock_build(root)?;
    // The monitor needs the workspace lock to commit and acknowledge changes.
    let sync = if skip_scan {
        None
    } else {
        monitor::synchronize(root).unwrap_or_else(|error| {
            log::warn!("Could not synchronize with the workspace monitor: {error:#}");
            None
        })
    };
    Ok((build, lock_workspace(root)?, sync))
}

fn lock_build(root: &Path) -> Result<File> {
    let lock_file_path = root.join(BUILD_LOCK_PATH);
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_file_path)
        .wrap_err_with(|| {
            format!(
                "Failed to open/create build lock file at '{}'",
                lock_file_path.display()
            )
        })?;
    match file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => {
            return Err(eyre!("Another Tup build is active in this workspace"));
        }
        Err(std::fs::TryLockError::Error(error)) => {
            return Err(error).wrap_err("Failed to acquire the workspace build lock");
        }
    }
    Ok(file)
}

fn lock_workspace(root: &Path) -> Result<File> {
    let workspace = monitor::open_workspace_lock(root)?;
    workspace
        .lock()
        .wrap_err("Failed to acquire the workspace database lock")?;
    Ok(workspace)
}
