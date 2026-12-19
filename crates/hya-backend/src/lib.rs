//! `hya` — the unified command-line entry point and backend library.
#![recursion_limit = "256"]

extern crate self as hya_backend;

pub mod app;
pub mod bundle_tooling;
#[cfg(test)]
#[path = "../../../tests/fixtures/offline_catalogs.rs"]
mod offline_catalogs;
#[cfg(test)]
#[path = "../../../tests/fixtures/native_package.rs"]
mod package_fixture;
pub use hya_daemon::install_layout;
#[cfg(test)]
#[path = "../../../tests/fixtures/engine.rs"]
mod fixtures;
pub mod migrate;
#[cfg(test)]
#[path = "../../../tests/fixtures/provider_test_support.rs"]
pub(crate) mod provider_test_support;
pub mod server;
#[cfg(test)]
#[path = "../../../tests/fixtures/sigstore.rs"]
#[allow(clippy::unwrap_used)]
mod sigstore_fixture;

pub use hya_bundle_package::bundle;
pub use hya_bundle_trust::bundle_trust;
pub use hya_code_mode::code_mode;
pub use hya_engine::{core_kernel, engine};
pub use hya_plugin_host::plugin;
pub use hya_providers::provider;
pub use hya_relay_net::relay_net;
pub use hya_store::store;
pub use hya_tool_runtime::tool;
pub use hya_version as version;

pub use hya_native_v3_host::tool_loader;

mod acp;
mod admin;
mod bundle_cli;
mod cli_args;
mod cli_io;
mod daemon;
use hya_daemon::handoff as daemon_handoff;
mod discovery;
mod frontend;
mod headless;
mod relay;
mod release;
mod remote;
mod signals;
mod update;

use std::io::IsTerminal as _;

use anyhow::{Context as _, Result, ensure};
use app::config::state::{absolute_db, active_state_dir, resolve_default_db};
use cli_args::{
    AttachTarget, Cli, Command, DEFAULT_WEB_PORT, ExecArgs, FlagCaps, RelayCommand, ServerCommand,
    command_caps, validate_flag_caps,
};

#[macro_export]
#[doc(hidden)]
macro_rules! __cli_jobj {
    ($($k:literal : $v:expr),* $(,)?) => {{
        let mut m = serde_json::Map::new();
        $(m.insert($k.into(), serde_json::json!($v));)*
        serde_json::Value::Object(m)
    }};
}
pub(crate) use __cli_jobj as jobj;

fn print_abi_info(json: bool) -> Result<()> {
    let revs = crate::tool_loader::ABI_V3_REVISIONS;
    let ifaces: std::collections::BTreeMap<_, _> =
        revs.iter().map(|(n, id, _)| (*n, *id)).collect();
    let revmap: std::collections::BTreeMap<_, _> = revs.iter().map(|(n, _, r)| (*n, *r)).collect();
    let mut info = jobj! {
        "hya_version": crate::version::VERSION, "target": crate::version::TARGET,
        "abi_major": crate::tool_loader::ABI_VERSION_V3, "abi_semver": crate::version::ABI_VERSION,
        "interfaces": ifaces, "revisions": revmap,
    };
    let ledger: hya_native_v3_wire::lifecycle::Ledger =
        serde_json::from_str(hya_native_v3_wire::lifecycle::LEDGER)?;
    let minor = semver::Version::parse(crate::version::VERSION)?.minor;
    let mk = |name: &str,
              id: u32,
              rev: u32,
              lc: hya_native_v3_wire::lifecycle::Lifecycle<'_>,
              ret: bool| {
        let st = if ret { "retired" } else { lc.status(minor) };
        jobj! { "name": name, "id": id, "revision": rev, "introduced_in": lc.introduced_in, "deprecated_in": lc.deprecated_in, "remove_after": lc.remove_after, "status": st }
    };
    let table: Vec<_> = ledger
        .interfaces
        .iter()
        .map(|i| {
            let mut e = mk(&i.name, i.id, i.revision, i.lifecycle(), false);
            e["methods"] = i
                .methods
                .iter()
                .map(|m| mk(&m.name, m.id, m.revision, m.lifecycle(), i.retired))
                .collect();
            e
        })
        .collect();
    if json {
        info["interface_table"] = serde_json::Value::Array(table);
        return cli_io::print_json(&info);
    }
    for (k, v) in info.as_object().into_iter().flatten() {
        println!("{k}={}", v.as_str().unwrap_or(&v.to_string()));
    }
    println!("\nID   REV  INTRODUCED  DEPRECATED  REMOVE AFTER  STATUS      INTERFACE / METHOD");
    let show = |r: &serde_json::Value, ind: &str| {
        let t = |k: &str| r[k].as_str().unwrap_or("-");
        println!(
            "{:<4} {:<4} {:<11} {:<11} {:<13} {:<11} {ind}{}",
            r["id"],
            r["revision"],
            t("introduced_in"),
            t("deprecated_in"),
            t("remove_after"),
            t("status"),
            t("name")
        );
    };
    for i in &table {
        show(i, "");
        for m in i["methods"].as_array().into_iter().flatten() {
            show(m, "  ");
        }
    }
    Ok(())
}

fn build_rt(multi: bool) -> Result<tokio::runtime::Runtime> {
    let mut b = if multi {
        tokio::runtime::Builder::new_multi_thread()
    } else {
        tokio::runtime::Builder::new_current_thread()
    };
    b.enable_all().build().context("build the Tokio runtime")
}

/// Runs the `hya` command line; the binary's `main` only calls this.
pub fn cli_main() -> Result<()> {
    daemon::take_ready_fd();
    install_layout::acquire_startup_leases();
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    unsafe {
        libc::mallopt(libc::M_MMAP_THRESHOLD, 4 << 20);
    }
    let argv: Vec<_> = std::env::args_os().collect();
    match bundle_cli::parse_core(&argv)? {
        Ok(cli) => run(cli, None),
        Err(pending) => {
            let rt = build_rt(false)?;
            match rt.block_on(bundle_cli::parse_bundled(argv, pending))? {
                bundle_cli::Parsed::Core(cli) => {
                    let single = cli.print.is_none() && uses_single_rt(&cli);
                    run(cli, single.then_some(rt))
                }
                bundle_cli::Parsed::Bundle {
                    cli,
                    route,
                    args,
                    label,
                } => {
                    drop(rt);
                    build_rt(true)?.block_on(run_bundle_command(cli, route, args, &label))
                }
            }
        }
    }
}

fn uses_single_rt(cli: &Cli) -> bool {
    use ServerCommand::{List as ServerList, Logs, Reload, Restart, Start, Status, Stop, Upgrade};
    use bundle_tooling::cli::BundleCommand::List;
    matches!(
        &cli.command,
        None | Some(
            Command::Attach(_)
                | Command::Permissions { .. }
                | Command::Config { .. }
                | Command::Auth { .. }
                | Command::Provider { .. }
                | Command::Bundle {
                    command: List { .. }
                }
                | Command::Server {
                    action: Start { .. }
                        | Stop { .. }
                        | Restart { .. }
                        | Reload { .. }
                        | Upgrade { .. }
                        | Status(_)
                        | ServerList(_)
                        | Logs { .. }
                }
        )
    )
}

async fn run_bundle_command(
    cli: Cli,
    route: bundle_cli::Route,
    args: serde_json::Value,
    label: &str,
) -> Result<()> {
    ensure!(
        cli.print.is_none(),
        "-p/--print cannot be combined with `{label}`"
    );
    cli_args::reject_bare_only_flags(&cli)?;
    validate_flag_caps(&cli, label, route.flag_caps())?;
    if matches!(&route, bundle_cli::Route::Api { bundle, .. } if bundle == "hya/workflow") {
        headless::preflight_project_trust(&cli)?;
    }
    let flags = cli.run_flags()?;
    if let bundle_cli::Route::Api {
        bundle,
        api,
        database: Some(db_cfg),
    } = &route
    {
        return headless::cmd_database_api(&cli, bundle, api, db_cfg, args, flags).await;
    }
    let err_lbl = route.label().to_owned();
    let res = match route {
        bundle_cli::Route::Driver(d) => headless::cmd_driver(&d, args, flags).await,
        bundle_cli::Route::Api { bundle, api, .. } => {
            let cwd = std::env::current_dir()?;
            let body = jobj! { "args": &args, "cwd": cwd.to_string_lossy() };
            let rt = &flags.runtime;
            if let Some(r) = app::invoke_stateless_bundle_api_for(
                &bundle,
                &api,
                body,
                cwd,
                rt,
                &app::bundle_registry::installed(),
            )
            .await?
            {
                headless::print_api_report(&bundle, &api, r.body)
            } else {
                headless::cmd_bundle_api(
                    &bundle,
                    &api,
                    args,
                    app::open_store("").await?,
                    None,
                    &api,
                    flags,
                    false,
                )
                .await
            }
        }
    };
    res.inspect_err(|e| eprintln!("{err_lbl} error: {e:#}"))
}

fn run(mut cli: Cli, rt: Option<tokio::runtime::Runtime>) -> Result<()> {
    if let Some(ref db) = cli.db {
        crate::store::validate_database_arg(db)?;
    }
    if let Some(ref cmd) = cli.command {
        ensure!(
            cli.print.is_none(),
            "-p/--print cannot be combined with a subcommand"
        );
        cli_args::reject_bare_only_flags(&cli)?;
        if let Some((lbl, caps)) = command_caps(cmd) {
            validate_flag_caps(&cli, lbl, caps)?;
        }
    }
    match cli.command.take() {
        Some(Command::Bundle {
            command:
                bundle_tooling::cli::BundleCommand::Verify {
                    package,
                    conformance: true,
                    conformance_worker,
                    ..
                },
        }) => bundle_tooling::cli::verify_conformance(&package, conformance_worker),
        Some(Command::Trust { command }) => admin::cmd_trust(command),
        Some(Command::Profile { command }) => admin::cmd_profile(command),
        Some(Command::Abi {
            command: cli_args::AbiCommand::Info(jf),
        }) => print_abi_info(jf.json),
        Some(Command::Config {
            command: cli_args::ConfigCommand::Schema { kind, output },
        }) => admin::cmd_config_schema(&kind, output),
        Some(Command::Migrate(args)) => migrate::cmd_migrate(args),
        cmd => {
            cli.command = cmd;
            let rt = match rt {
                Some(r) => r,
                None => build_rt(cli.print.is_some() || !uses_single_rt(&cli))?,
            };
            rt.block_on(run_async(cli))
        }
    }
}

async fn run_async(mut cli: Cli) -> Result<()> {
    let rt_flags = || app::RuntimeFlags {
        trust: None,
        bare: cli.bare,
        bundles: cli.bundles.clone(),
        pure: cli.pure,
    };
    let db = || resolve_default_db(cli.db.as_deref()).map(absolute_db);
    let is_tty = || {
        frontend::should_launch(
            std::io::stdin().is_terminal(),
            std::io::stdout().is_terminal(),
        )
    };
    if let Some(raw) = cli.print.clone() {
        cli_args::reject_bare_only_flags(&cli)?;
        validate_flag_caps(&cli, "hya -p", FlagCaps::HEADLESS_RUNTIME)?;
        headless::preflight_project_trust(&cli)?;
        let run = headless::ExecRun {
            prompt: headless::read_prompt_arg(raw)?,
            actions: None,
            output: headless::ExecOutput::Transcript,
            time_budget: None,
            oneshot: false,
            trust_override: cli.trust.is_some(),
            session: None,
            continue_session: false,
        };
        return headless::exec_entry(run, &db()?, cli.run_flags()?).await;
    }
    match cli.command.take() {
        Some(
            Command::Trust { .. }
            | Command::Profile { .. }
            | Command::Abi { .. }
            | Command::Migrate(_),
        ) => {
            unreachable!()
        }
        Some(Command::Permissions { command }) => admin::cmd_permissions(command, &db()?).await,
        Some(Command::Config { command }) => {
            let model = cli_args::merge_model_effort(cli.model, cli.effort)?;
            admin::cmd_config(
                command,
                db(),
                model,
                cli.bare,
                cli.bundles.as_deref(),
                cli.yolo,
            )
            .await
        }
        None => {
            validate_flag_caps(&cli, "hya", FlagCaps::FULL_RUNTIME)?;
            let port = cli.web_port.unwrap_or(DEFAULT_WEB_PORT);
            let allow_hosts = cli_args::allow_host_names(&cli.allow_host)?;
            let resume = cli_args::resolve_resume(cli.continue_session, cli.resume.as_deref());
            let flags = cli.run_flags()?;
            if is_tty() {
                let req = frontend::LaunchRequest {
                    port,
                    db: db()?,
                    backend: None,
                    resume,
                    flags,
                    state_dir: active_state_dir()?,
                    profile: Some(app::config::state_profile()?),
                    connect: None,
                    connect_relay_ca: None,
                    allow_hosts,
                    resume_launch: frontend::ResumeLaunchSpec::from_bare_cli(&cli),
                };
                return frontend::run(req).await;
            }
            println!(
                "hya {} — a multi-agent coding agent\nRun `hya` in a terminal to start the TUI and WebUI (http://127.0.0.1:{port}; needs Bun). Without a terminal, try `hya exec \"<prompt>\"`, `hya -p \"<prompt>\"`, `hya server start`, or `hya --help`.",
                env!("CARGO_PKG_VERSION")
            );
            Ok(())
        }
        Some(Command::Attach(ref args)) => {
            let target = cli_args::resolve_attach_target(args)?;
            let flags = cli.run_flags()?;
            ensure!(
                is_tty(),
                "hya attach requires an interactive terminal (use `hya relay bridge` for a headless loopback bridge)"
            );
            let resume_launch = frontend::ResumeLaunchSpec::from_attach_cli(&cli, args, &target);
            let (backend, connect, connect_relay_ca) = match target {
                AttachTarget::Http(u) => (Some(u), None, None),
                AttachTarget::Relay {
                    source,
                    ca,
                    transport,
                } => {
                    if source.exposed_in_argv() {
                        eprintln!("hya: {}", relay::ARGV_WARNING);
                    }
                    let link =
                        relay::with_transport(relay::read_link(&source, "hya attach")?, transport);
                    (None, Some(link), ca)
                }
            };
            let req = frontend::LaunchRequest {
                port: args.web_port.unwrap_or(DEFAULT_WEB_PORT),
                db: String::new(),
                backend,
                resume: cli_args::resolve_resume(args.continue_session, args.resume.as_deref()),
                flags,
                state_dir: active_state_dir()?,
                profile: Some(app::config::state_profile()?),
                connect,
                connect_relay_ca,
                allow_hosts: Vec::new(),
                resume_launch,
            };
            frontend::run(req).await
        }
        Some(Command::Exec(ExecArgs {
            prompt,
            json,
            include_subagents,
            time_budget,
            oneshot,
            continue_session,
            session,
            ephemeral,
            actions,
        })) => {
            ensure!(
                actions.is_none() || (ephemeral && cli.bare && !cli.pure),
                "--actions requires --bare --ephemeral and project instructions enabled"
            );
            headless::preflight_project_trust(&cli)?;
            ensure!(
                !(ephemeral && cli.db.is_some()),
                "--ephemeral conflicts with --db"
            );
            let output = if include_subagents {
                headless::ExecOutput::TreeJson
            } else if json {
                headless::ExecOutput::Json
            } else {
                headless::ExecOutput::Transcript
            };
            let run = headless::ExecRun {
                prompt: headless::read_prompt_arg(prompt)?,
                actions,
                output,
                time_budget,
                oneshot,
                trust_override: cli.trust.is_some(),
                session,
                continue_session,
            };
            let path = if ephemeral { String::new() } else { db()? };
            headless::exec_entry(run, &path, cli.run_flags()?).await
        }
        Some(Command::Acp(a)) => {
            if let Some(provider) = a.login {
                return admin::cmd_acp_login(provider, a.api_key_stdin, &db()?, &rt_flags()).await;
            }
            headless::preflight_project_trust(&cli)?;
            acp::run(db()?, cli.run_flags()?, a.temp).await
        }
        Some(Command::Server { action }) => match action {
            ServerCommand::Run {
                bind,
                allow_host,
                ephemeral,
                upgrade_from,
                relay,
            } => {
                ensure!(
                    !(ephemeral && cli.db.is_some()),
                    "--ephemeral conflicts with --db"
                );
                let path = if ephemeral { String::new() } else { db()? };
                daemon::cmd_serve(
                    bind,
                    path,
                    cli.run_flags()?,
                    relay,
                    allow_host,
                    upgrade_from,
                )
                .await
            }
            a @ (ServerCommand::Start { .. }
            | ServerCommand::Restart { .. }
            | ServerCommand::Upgrade { .. }) => {
                daemon::cmd_server_action(a, db()?, cli.run_flags()?).await
            }
            ServerCommand::List(jf) => daemon::cmd_server_list(jf.json).await,
            a => daemon::cmd_server_action(a, db()?, Default::default()).await,
        },
        Some(Command::Remote(args)) => remote::run(args, &cli, &db()?).await,
        Some(Command::Relay { command }) => match command {
            RelayCommand::Proxy(a) => relay::cmd_proxy(a).await,
            RelayCommand::Bridge(a) => relay::cmd_bridge(a).await,
            RelayCommand::Doctor(a) => std::process::exit(relay::cmd_doctor(a).await?),
            other => relay::run_control(other, &db()?).await,
        },
        Some(Command::Auth { command }) => admin::cmd_auth(command, &db()?, &rt_flags()).await,
        Some(Command::Provider { command }) => {
            admin::cmd_provider(command, db()?, &rt_flags()).await
        }
        Some(Command::Model { command }) => match command {
            cli_args::ModelCommand::Default { model, json } => {
                admin::cmd_model_default(model, json)
            }
            cli_args::ModelCommand::List {
                provider,
                refresh,
                json,
            } => admin::cmd_model_list(&db()?, provider, refresh, json, &rt_flags()).await,
        },
        Some(Command::Session {
            command:
                cli_args::SessionCommand::List {
                    all,
                    archived,
                    all_profiles: true,
                    json,
                },
        }) => {
            ensure!(
                cli.db.is_none(),
                "--all-profiles reads every profile's database; it cannot be combined with --db"
            );
            admin::cmd_session_list_all_profiles(all, archived, json).await
        }
        Some(Command::Session { command }) => {
            admin::cmd_session(resolve_default_db(cli.db.as_deref())?, command).await
        }
        Some(Command::Agent { command }) => admin::cmd_agent(command, &rt_flags()).await,
        Some(Command::Bundle { command }) => {
            let sel = app::builtin_selection_for(cli.bare, cli.bundles.as_deref())?;
            bundle_tooling::cli::dispatch::run_with_selection(
                command,
                db()?,
                &bundle_tooling::cli::find_backend,
                &sel,
                cli.pure,
            )
            .await
        }
        Some(Command::Doctor(jf)) => {
            std::process::exit(admin::cmd_doctor(db(), &rt_flags(), jf.json).await?)
        }
        Some(Command::UpdatePreflight(args)) => {
            update::preflight(&args, cli.bundles.as_deref()).await
        }
        Some(Command::Update(a)) => {
            update::run(&a, cli.db.as_deref(), cli.bundles.as_deref()).await
        }
        Some(Command::DetachedRestart(a)) => update::detached_restart(&a).await,
        Some(Command::Completions { shell }) => {
            let cmd =
                bundle_cli::build_full_command(cli.bare, cli.bundles.as_deref(), cli.pure).await?;
            print!("{}", admin::render_completions(shell, &cmd));
            Ok(())
        }
    }
}
