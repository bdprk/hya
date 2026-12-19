use std::ffi::OsString;
use std::path::PathBuf;

use crate::bundle_tooling::cli::BundleCommand;
use crate::relay_net::link::Transport;
use crate::relay_net::proxy::{
    DEFAULT_IDLE_TIMEOUT, DEFAULT_MAX_ROOMS, DEFAULT_MAX_STREAMS_PER_ROOM,
    DEFAULT_STREAM_RATE_BYTES_PER_SEC,
};
use crate::relay_net::server::{DEFAULT_DRAIN_TIMEOUT, ForwardedHeader};
use clap::{Args, Parser, Subcommand, ValueEnum};
use hya_domain::domain::SessionId;

pub(crate) mod remote;

pub(crate) use remote::DEFAULT_WEB_PORT;
pub(crate) const DEFAULT_PROXY_BIND: &str = "0.0.0.0:8766";
pub(crate) const DEFAULT_LISTEN: &str = "127.0.0.1:0";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FlagCaps(pub(crate) u8);
impl FlagCaps {
    pub(crate) const MODEL: u8 = 1;
    pub(crate) const YOLO: u8 = 2;
    pub(crate) const BUNDLES: u8 = 4;
    pub(crate) const PURE: u8 = 8;
    pub(crate) const DB: u8 = 16;
    pub(crate) const TRUST: u8 = 32;
    pub(crate) const BARE: u8 = 64;
    pub(crate) const NONE: Self = Self(0);
    pub(crate) const DB_ONLY: Self = Self(Self::DB);
    pub(crate) const UPDATE: Self = Self(Self::DB | Self::BUNDLES);
    pub(crate) const BUNDLES_ONLY: Self = Self(Self::BUNDLES | Self::BARE | Self::PURE);
    pub(crate) const BUNDLES_AND_DB: Self =
        Self(Self::BUNDLES | Self::BARE | Self::PURE | Self::DB);
    pub(crate) const FULL_RUNTIME: Self =
        Self(Self::MODEL | Self::YOLO | Self::BUNDLES | Self::BARE | Self::PURE | Self::DB);
    pub(crate) const HEADLESS_RUNTIME: Self = Self(
        Self::MODEL | Self::YOLO | Self::BUNDLES | Self::BARE | Self::PURE | Self::DB | Self::TRUST,
    );
    pub(crate) const ONESHOT_RUNTIME: Self =
        Self(Self::HEADLESS_RUNTIME.0 & !(Self::BARE | Self::PURE));
    pub(crate) const DRIVER_RUNTIME: Self =
        Self(Self::MODEL | Self::YOLO | Self::BUNDLES | Self::BARE | Self::PURE | Self::TRUST);
    pub(crate) const ACP: Self =
        Self(Self::MODEL | Self::BUNDLES | Self::BARE | Self::PURE | Self::DB);
    pub(crate) const ATTACH: Self = Self(Self::MODEL);
    pub(crate) const CONFIG_SHOW: Self =
        Self(Self::MODEL | Self::YOLO | Self::BUNDLES | Self::BARE | Self::DB);
    pub(crate) fn with_trust(self, on: bool) -> Self {
        Self(self.0 | if on { Self::TRUST } else { 0 })
    }
}

fn parse_fwd(t: &str) -> Result<ForwardedHeader, String> {
    t.parse()
        .map_err(|e: crate::relay_net::server::UnknownForwardedHeader| e.to_string())
}

macro_rules! cli_structs {
    ($($(#[$sm:meta])* $n:ident $(<$param:ident>)? [$($d:tt)*] { $($(#[$fm:meta])* $f:ident : $ty:ty),* $(,)? })*) => {$(
        #[derive($($d)*)]
        $(#[$sm])*
        pub(crate) struct $n $(<$param: Subcommand>)? { $($(#[$fm])* pub(crate) $f: $ty,)* }
    )*};
}

macro_rules! cli_enums {
    ($($(#[$em:meta])* $n:ident [$($d:tt)*] { $($body:tt)* })*) => {$(
        $(#[$em])*
        #[derive($($d)*)]
        pub(crate) enum $n { $($body)* }
    )*};
}

macro_rules! caps_table {
    ($cmd:expr; $($pat:pat => $lbl:literal : $cap:ident),* $(,)?) => {
        match $cmd {
            $($pat => Some(($lbl, FlagCaps::$cap)),)*
            Command::UpdatePreflight(_) | Command::DetachedRestart(_) => None,
        }
    };
}

cli_structs! {
    #[command(name = "hya", version, about = "hya — a multi-agent coding agent",
        long_about = "hya — a multi-agent coding agent.\n\nRun bare `hya` in a terminal to open the TUI and WebUI (http://127.0.0.1:3250) against the local database's backend daemon. Use `hya attach`, `hya exec` (`-p`), `hya server`, `hya relay`, and `hya auth`/`provider`/`model`/`session`/`bundle`.")]
    #[group(id = "Cli")]
    Root<C> [Parser] {
        #[arg(long, global = true, value_name = "PATH")] config: Option<PathBuf>,
        #[arg(long, global = true, env = "HYA_PROFILE", value_name = "NAME")] profile: Option<String>,
        #[arg(long, global = true, value_parser = ["all", "limited"])] trust: Option<String>,
        #[arg(short = 'p', long = "print", value_name = "PROMPT", conflicts_with_all = ["continue_session", "resume", "web_port", "allow_host"])] print: Option<String>,
        #[arg(short = 'c', long = "continue", conflicts_with = "resume")] continue_session: bool,
        #[arg(short = 'r', long, value_name = "ID", num_args = 0..=1, default_missing_value = "")] resume: Option<String>,
        #[arg(long = "web-port", value_name = "PORT")] web_port: Option<u16>,
        #[arg(long = "allow-host", value_name = "HOST")] allow_host: Vec<String>,
        #[arg(short = 'm', long, global = true, value_name = "MODEL")] model: Option<String>,
        #[arg(long, global = true, value_name = "EFFORT")] effort: Option<String>,
        #[arg(long, global = true, help = "Explicitly bypass approvals. Fresh local headless runs already bypass unless a mode, allow or ask rule applies")] yolo: bool,
        #[arg(long, global = true, conflicts_with = "bundles")] bare: bool,
        #[arg(long, global = true, conflicts_with = "bare", value_name = "SPEC")] bundles: Option<String>,
        #[arg(long, global = true)] pure: bool,
        #[arg(long, global = true, value_name = "PATH")] db: Option<String>,
        #[command(subcommand)] command: Option<C>,
    }
    JsonFlag [Args, Clone, Copy, Debug, Default, PartialEq, Eq] { #[arg(long)] json: bool }
    AttachArgs [Args, Clone, Debug, PartialEq, Eq] {
        #[arg(value_name = "URL_OR_LINK")] target: Option<String>,
        #[arg(long, value_name = "BINDING", value_parser = ["auto", "grpc", "ws"])] transport: Option<String>,
        #[arg(long = "ca", value_name = "PEM")] ca: Option<PathBuf>,
        #[arg(long = "web-port", value_name = "PORT")] web_port: Option<u16>,
        #[arg(short = 'c', long = "continue", conflicts_with = "resume")] continue_session: bool,
        #[arg(short = 'r', long, value_name = "ID", num_args = 0..=1, default_missing_value = "")] resume: Option<String>,
    }
    AcpArgs [Args, Clone, Debug, PartialEq, Eq] {
        #[arg(long)] temp: bool,
        #[arg(long, value_name = "PROVIDER", help = "Sign in on the terminal instead of serving ACP")] login: Option<String>,
        #[arg(long = "api-key-stdin", requires = "login", help = "With --login, read the API key from stdin without prompting")] api_key_stdin: bool,
    }
    ExecArgs [Args, Clone, Debug, PartialEq, Eq] {
        prompt: String, #[arg(long)] json: bool, #[arg(long, requires = "json")] include_subagents: bool,
        #[arg(long, value_name = "SECS", value_parser = clap::value_parser!(u64).range(1..))] time_budget: Option<u64>,
        #[arg(long, requires = "time_budget", conflicts_with_all = ["session", "continue_session", "actions"], help = "Run a fresh offline benchmark with the installed oneshot bundle (requires --time-budget)")] oneshot: bool,
        #[arg(short = 'c', long = "continue", conflicts_with_all = ["session", "ephemeral"])] continue_session: bool,
        #[arg(short = 's', long, value_name = "SESSION_ID", conflicts_with = "ephemeral")] session: Option<String>,
        #[arg(long)] ephemeral: bool,
        #[arg(long, requires = "ephemeral", num_args = 0..=1, require_equals = true, default_missing_value = "json", value_enum, help = "Offer foreground bash and file writing (requires --bare --ephemeral). Use --actions=tables for experimental table packing")] actions: Option<ActionOutput>,
    }
    RelayFlags [Args, Clone, Debug, Default, PartialEq, Eq] {
        #[arg(long = "relay", value_name = "URL")] relay: Option<String>,
        #[arg(long = "relay-transport", value_name = "BINDING", value_parser = ["auto", "grpc", "ws"], requires = "relay")] relay_transport: Option<String>,
        #[arg(long = "relay-ca", value_name = "PEM", requires = "relay")] relay_ca: Option<PathBuf>,
        #[arg(long = "relay-ephemeral", requires = "relay")] relay_ephemeral: bool,
        #[arg(long = "relay-heartbeat", value_name = "SECONDS", value_parser = clap::value_parser!(u64).range(1..))] relay_heartbeat: Option<u64>,
        #[arg(long = "relay-quiet-link", hide = true)] relay_quiet_link: bool,
    }
    ProxyArgs [Args, Debug, Clone, PartialEq, Eq] {
        #[arg(long, default_value = DEFAULT_PROXY_BIND, value_name = "ADDR")] bind: String,
        #[arg(long, requires = "tls_key", value_name = "PEM")] tls_cert: Option<PathBuf>,
        #[arg(long, requires = "tls_cert", value_name = "PEM")] tls_key: Option<PathBuf>,
        #[arg(long, value_name = "PATH")] path_prefix: Option<String>,
        #[arg(long, value_name = "HEADER", value_parser = parse_fwd)] trust_forwarded: Option<ForwardedHeader>,
        #[arg(long, default_value_t = DEFAULT_MAX_ROOMS)] max_rooms: usize,
        #[arg(long, default_value_t = DEFAULT_MAX_STREAMS_PER_ROOM)] max_streams_per_room: usize,
        #[arg(long = "idle-timeout", default_value_t = DEFAULT_IDLE_TIMEOUT.as_secs(), value_name = "SECONDS")] idle_timeout: u64,
        #[arg(long, default_value_t = DEFAULT_STREAM_RATE_BYTES_PER_SEC)] stream_rate_bytes_per_sec: u64,
        #[arg(long = "drain-timeout", default_value_t = DEFAULT_DRAIN_TIMEOUT.as_secs(), value_name = "SECONDS")] drain_timeout: u64,
    }
    BridgeArgs [Args, Debug, Clone, PartialEq, Eq] {
        #[arg(value_name = "LINK")] link: Option<String>, #[arg(long = "bind", default_value = DEFAULT_LISTEN, value_name = "ADDR")] listen: String,
        #[arg(long = "ca", value_name = "PEM")] relay_ca: Option<PathBuf>, #[arg(long, value_parser = ["auto", "grpc", "ws"])] transport: Option<String>,
        #[arg(long)] json: bool, #[arg(long)] exit_with_stdin: bool,
    }
    RelayDoctorArgs [Args, Clone, Debug, PartialEq, Eq] {
        target: String, #[arg(long = "ca", value_name = "PEM")] ca: Option<PathBuf>,
        #[arg(long, default_value_t = 5, value_name = "SECONDS")] timeout: u64,
        #[arg(long)] measure_idle: bool, #[arg(long)] json: bool,
    }
    AddArgs [Args, Debug] {
        #[arg(long)] name: Option<String>, #[arg(long, value_name = "URL")] base_url: Option<String>,
        #[arg(long, value_name = "KIND")] protocol: Option<String>,
        #[arg(long, value_name = "KEY", conflicts_with = "api_key_stdin")] api_key: Option<String>,
        #[arg(long = "api-key-stdin", conflicts_with = "api_key")] api_key_stdin: bool, #[arg(short = 'y', long)] yes: bool,
        #[arg(long, value_name = "URL")] proxy: Option<String>,
    }
    ReleaseInstallArgs [Args, Clone, Debug, Default] {
        #[arg(long, value_name = "VERSION")] version: Option<String>,
        #[arg(long)] force: bool,
        #[arg(long, value_name = "DIR")] prefix: Option<PathBuf>,
        #[arg(long, value_name = "NAME_OR_URL")] registry: Option<String>,
        #[arg(long)] from_source: bool,
        #[arg(long, requires = "from_source")] auto_toolchain: bool,
        #[arg(short = 'y', long, requires = "from_source")] yes: bool,
        #[arg(long, help = "Roll back to the previous installed release with zero-downtime handoff")] rollback: bool,
        #[arg(long, help = "Check for an available release and online-handoff eligibility without installing")] check: bool,
        #[arg(long, help = "Emit machine-readable JSON output (with --check)")] json: bool,
        #[arg(long = "json-progress", help = "Emit NDJSON structured progress events on stdout")] json_progress: bool,
        #[arg(long = "no-bundles", help = "Alias for --bundles=none (skip bundle upgrades; block on ABI-incompatible native bundles)")] no_bundles: bool,
        #[arg(long = "drain-timeout", default_value_t = 30, value_name = "SECONDS", help = "Seconds to wait for active sessions to drain when a release requires drain-then-cutover")] drain_timeout: u64,
        #[arg(long = "allow-restart-in-session", help = "Allow spawning a detached cold-restart helper if a fallback restart is required while running inside an active hya session")] allow_restart_in_session: bool,
    }
    UpdatePreflightArgs [Args, Clone, Debug, Default] {
        #[arg(value_name = "SOCKET")] socket: Option<PathBuf>,
        #[arg(long, value_name = "FILE")] plan: Option<PathBuf>,
        #[arg(long, value_name = "FILE")] commit: Option<PathBuf>,
        #[arg(long, value_name = "FILE")] rollback: Option<PathBuf>,
        #[arg(long = "rollback-out", value_name = "FILE")] rollback_out: Option<PathBuf>,
        #[arg(long = "staging-dir", value_name = "DIR")] staging_dir: Option<PathBuf>,
        #[arg(long, value_name = "FILE")] manifest: Option<PathBuf>,
        #[arg(long = "defer-archive-gc")] defer_archive_gc: bool,
        #[arg(long = "no-bundles")] no_bundles: bool,
        #[arg(long, value_name = "NAME_OR_URL")] registry: Option<String>,
        #[arg(long)] from_source: bool,
        #[arg(long, requires = "from_source")] auto_toolchain: bool,
        #[arg(short = 'y', long)] yes: bool,
    }
    DetachedRestartArgs [Args, Clone, Debug] {
        #[arg(long, value_name = "PATH")] exe: PathBuf,
        #[arg(long = "target-db", value_name = "DB")] target_db: String,
        #[arg(long = "config-file", value_name = "PATH")] config_file: Option<PathBuf>,
        #[arg(long = "profile-name", value_name = "NAME")] profile_name: Option<String>,
        #[arg(long = "profile-via-env")] profile_via_env: bool,
        #[arg(long = "delay-ms", default_value_t = 500)] delay_ms: u64,
    }
    MigrateArgs [Args, Clone, Debug, Default, PartialEq, Eq] {
        #[arg(long, value_enum, value_name = "SOURCE", value_delimiter = ',')] from: Vec<MigrateSource>,
        #[arg(long = "dry-run")] dry_run: bool,
        #[arg(long)] force: bool,
        #[arg(long, value_name = "DIR")] dir: Option<PathBuf>,
        #[arg(long, value_enum, default_value_t = MigrateScope::All, value_name = "SCOPE")] scope: MigrateScope,
        #[arg(long)] json: bool,
    }
}

cli_enums! {
    ActionOutput [Clone, Copy, Debug, PartialEq, Eq, ValueEnum] { Json, Tables }
    LinkSource [Clone, Debug, PartialEq, Eq] { Arg(String), Stdin, Env }
    Resume [Clone, Debug, PartialEq, Eq] { Continue, Pick, Session(String) }
    ServerCommand [Subcommand, Clone, Debug, PartialEq, Eq] {
        Run { #[arg(long, default_value = "127.0.0.1:8080", value_name = "ADDR")] bind: String, #[arg(long = "allow-host", value_name = "HOST")] allow_host: Vec<String>, #[arg(long)] ephemeral: bool, #[arg(long = "upgrade-from", hide = true, value_name = "SOCK")] upgrade_from: Option<PathBuf>, #[command(flatten)] relay: RelayFlags },
        Start { #[arg(long)] json: bool, #[arg(long = "allow-host", value_name = "HOST")] allow_host: Vec<String>, #[command(flatten)] relay: RelayFlags },
        Stop { #[arg(long)] force: bool, #[arg(long, default_value_t = 45, value_name = "SECONDS")] timeout: u64 },
        Restart { #[arg(long)] json: bool, #[arg(long)] force: bool, #[arg(long, default_value_t = 45, value_name = "SECONDS")] timeout: u64, #[arg(long = "allow-host", value_name = "HOST")] allow_host: Vec<String>, #[command(flatten)] relay: RelayFlags },
        Reload { #[arg(long)] json: bool, #[arg(long)] binary: bool, #[arg(long, value_name = "DIR")] directory: Option<PathBuf> },
        Upgrade { #[arg(long)] json: bool, #[arg(long, value_name = "PATH")] exe: Option<PathBuf>, #[arg(long, default_value_t = 45, value_name = "SECONDS")] timeout: u64, #[arg(long = "allow-host", value_name = "HOST")] allow_host: Vec<String>, #[command(flatten)] relay: RelayFlags },
        Status(JsonFlag),
        List(JsonFlag),
        Logs { #[arg(short = 'f', long)] follow: bool, #[arg(short = 'n', long, default_value_t = 100, value_name = "N")] lines: usize },
    }
    RelayCommand [Subcommand, Clone, Debug, PartialEq, Eq] {
        Proxy(ProxyArgs), Bridge(BridgeArgs), Doctor(RelayDoctorArgs),
        Connect { proxy_url: String, #[arg(long, value_name = "BINDING", value_parser = ["auto", "grpc", "ws"], default_value = "auto")] transport: String, #[arg(long = "ca", value_name = "PEM")] ca: Option<PathBuf>, #[arg(long)] ephemeral: bool, #[arg(long)] json: bool },
        Disconnect(JsonFlag), Status(JsonFlag), Link(JsonFlag), Rotate(JsonFlag),
    }
    AuthCommand [Subcommand, Debug] {
        #[command(about = "Choose browser sign-in, a provider CLI, or a custom API")]
        Login {
            #[arg(help = "Skip the menu and save a key for this provider, or use --oauth")]
            provider: Option<String>,
            #[arg(long = "oauth", value_name = "TYPE", requires = "provider", conflicts_with = "api_key_stdin")]
            oauth_type: Option<String>,
            #[arg(long, value_name = "ID", requires = "oauth_type", conflicts_with = "new_account")]
            account: Option<u32>,
            #[arg(long = "new", requires = "provider")]
            new_account: bool,
            #[arg(long, value_name = "NAME", requires = "provider")]
            label: Option<String>,
            #[arg(long, requires = "oauth_type")]
            loopback: bool,
            #[arg(long, requires = "oauth_type", conflicts_with = "browser")]
            no_browser: bool,
            #[arg(long, requires = "oauth_type", conflicts_with = "no_browser")]
            browser: bool,
            #[arg(long = "register-model", value_name = "MODEL_ID", requires = "oauth_type")]
            register_model: Option<String>,
            #[arg(long, value_name = "URL", requires = "provider")]
            base_url: Option<String>,
            #[arg(long = "api-key-stdin", requires = "provider", conflicts_with = "oauth_type")]
            api_key_stdin: bool,
        },
        Logout { provider: String, account: Option<u32>, #[arg(long)] forget: bool },
        Use { provider: String, #[arg(value_name = "ACCOUNT")] account: String },
        #[command(visible_alias = "status")] List { provider: Option<String>, #[arg(long)] json: bool },
    }
    ProviderCommand [Debug, Subcommand] { Add(AddArgs), List { #[arg(long)] refresh: bool, #[arg(long)] json: bool }, Remove { id: String, #[arg(short = 'y', long)] yes: bool } }
    ModelCommand [Debug, Subcommand] { List { provider: Option<String>, #[arg(long)] refresh: bool, #[arg(long)] json: bool }, Default { #[arg(id = "default_model", value_name = "MODEL")] model: Option<String>, #[arg(long)] json: bool } }
    SessionCommand [Subcommand, Clone, Debug, PartialEq, Eq] { List { #[arg(long, conflicts_with = "archived")] all: bool, #[arg(long)] archived: bool, #[arg(long)] all_profiles: bool, #[arg(long)] json: bool }, Archive { id: String }, Unarchive { id: String }, Events { id: String } }
    AgentCommand [Subcommand] { List(JsonFlag) }
    ConfigCommand [Subcommand] { Schema { #[arg(default_value = "config", value_parser = ["config", "models", "profile", "tui", "permissions"])] kind: String, #[arg(short, long)] output: Option<PathBuf> }, Validate { #[arg(long)] dir: Option<PathBuf>, #[arg(long)] json: bool }, Show { #[arg(long)] effective: bool, #[arg(long)] json: bool }, Paths(JsonFlag) }
    TrustLevel [Clone, Copy, ValueEnum] { None, Limited, All }
    TrustCommand [Subcommand] { Set { level: TrustLevel, path: Option<PathBuf> }, Show { path: Option<PathBuf> }, List(JsonFlag), All { path: Option<PathBuf> }, Limited { path: Option<PathBuf> }, None { path: Option<PathBuf> }, #[command(external_subcommand)] PathFirst(Vec<OsString>) }
    Bucket [Clone, Copy, ValueEnum] { Allow, Ask, Deny }
    PermissionsCommand [Subcommand] { Show { #[arg(long)] dir: Option<PathBuf>, #[arg(long)] json: bool, #[arg(long, value_name = "ID")] session: Option<SessionId>, #[arg(long, requires = "session", value_name = "URL")] backend: Option<String> }, List(JsonFlag), Add { bucket: Bucket, rule: String, #[arg(long)] project: Option<PathBuf> }, Revoke { id_or_rule: String, #[arg(long)] project: Option<PathBuf> } }
    ProfileCommand [Subcommand] { List, Show { name: String }, Create { name: String } }
    AbiCommand [Debug, Subcommand] { Info(JsonFlag) }
    MigrateSource [ValueEnum, Clone, Copy, Debug, PartialEq, Eq] { Pi, Codex, Claude }
    MigrateScope [ValueEnum, Clone, Copy, Debug, Default, PartialEq, Eq] { #[default] All, User, Project }
    CompletionShell [ValueEnum, Clone, Copy, Debug, PartialEq, Eq] { Bash, Zsh, Fish, Powershell }
    AttachTarget [Clone, Debug, PartialEq, Eq] { Http(String), Relay { source: LinkSource, ca: Option<PathBuf>, transport: Option<Transport> } }
}

pub(crate) type Cli = Root<Command>;

impl Cli {
    pub(crate) fn trust_override(&self) -> hya_app::app::config::ProjectTrustStatus {
        self.trust
            .as_deref()
            .and_then(hya_app::app::config::ProjectTrust::parse)
    }
    pub(crate) fn run_flags(&self) -> anyhow::Result<hya_app::app::RunFlags> {
        Ok(hya_app::app::RunFlags {
            model: merge_model_effort(self.model.clone(), self.effort.clone())?,
            yolo: self.yolo,
            runtime: hya_app::app::RuntimeFlags {
                trust: self.trust_override(),
                bare: self.bare,
                bundles: self.bundles.clone(),
                pure: self.pure,
            },
        })
    }
}

macro_rules! root_commands {
    ($( $(#[$attr:meta])* $variant:ident $(($args:ty))? $({ $field:ident: $nested:ty })?, )* ; $($other:tt)*) => {
        cli_enums! {
            #[allow(clippy::large_enum_variant)]
            Command [Subcommand] {
                $($(#[$attr])* $variant $(($args))? $({ #[command(subcommand)] $field: $nested })?,)*
                $($other)*
            }
        }

        // The initial flag scan walks unbuilt subcommands, including their local
        // overrides of global flags. Populate those names eagerly. Clap can
        // still load any other branch for help and spelling suggestions.
        pub(crate) fn core_command(argv: &[OsString]) -> clap::Command {
            use clap::CommandFactory as _;
            #[derive(Subcommand)]
            #[allow(dead_code)]
            enum Outline {
                $($(#[$attr])* $variant $({ #[command(subcommand)] $field: std::convert::Infallible })?,)*
                $($other)*
            }
            Root::<Outline>::command().mut_subcommands(|cmd| {
                let name = cmd.get_name();
                let expand: fn(clap::Command) -> clap::Command = $(
                    if name.eq_ignore_ascii_case(stringify!($variant)) {
                        $(<$nested>::augment_subcommands)?
                        $(<$args>::augment_args)?
                    } else
                )* { return cmd };
                if argv.iter().skip(1).any(|a| a == name) {
                    expand(cmd)
                } else {
                    cmd.defer(expand)
                }
            })
        }
    };
}

root_commands! {
        Config { command: ConfigCommand }, Trust { command: TrustCommand },
        Permissions { command: PermissionsCommand }, Profile { command: ProfileCommand },
        #[command(about="Pair devices and share remote sessions or projects")]
        Remote(remote::Args),
        Server { action: ServerCommand }, Relay { command: RelayCommand },
        Auth { command: AuthCommand }, Provider { command: ProviderCommand },
        Model { command: ModelCommand }, Session { command: SessionCommand },
        Agent { command: AgentCommand }, Bundle { command: BundleCommand },
        Abi { command: AbiCommand },
        Migrate(MigrateArgs),
        Attach(AttachArgs), Exec(ExecArgs), Acp(AcpArgs), Doctor(JsonFlag),
        #[command(after_help = "Bundle co-upgrade policy: pass --bundles <profile|compat|all|none> (default: profile) or --no-bundles.")]
        Update(ReleaseInstallArgs),
    ;
        #[command(hide = true)] UpdatePreflight(UpdatePreflightArgs),
        #[command(name = "__detached-restart", hide = true)] DetachedRestart(DetachedRestartArgs),
        Completions { #[arg(value_enum)] shell: CompletionShell },
}

impl From<TrustLevel> for hya_app::app::config::ProjectTrust {
    fn from(l: TrustLevel) -> Self {
        match l {
            TrustLevel::None => Self::None,
            TrustLevel::Limited => Self::Limited,
            TrustLevel::All => Self::All,
        }
    }
}
impl From<Bucket> for hya_app::app::config::RuleBucket {
    fn from(b: Bucket) -> Self {
        match b {
            Bucket::Allow => Self::Allow,
            Bucket::Ask => Self::Ask,
            Bucket::Deny => Self::Deny,
        }
    }
}

pub(crate) fn command_caps(cmd: &Command) -> Option<(&'static str, FlagCaps)> {
    use {
        AuthCommand as A, BundleCommand as B, ConfigCommand as C, ModelCommand as M,
        ProviderCommand as P, RelayCommand as R, ServerCommand as S,
    };
    caps_table! { cmd;
        Command::Trust { .. } => "hya trust": NONE, Command::Profile { .. } => "hya profile": NONE,
        Command::Abi { .. } => "hya abi info": NONE, Command::Permissions { .. } => "hya permissions": DB_ONLY,
        Command::Config { command: C::Schema { .. } } => "hya config": NONE, Command::Config { command: C::Show { .. } } => "hya config": CONFIG_SHOW, Command::Config { .. } => "hya config": DB_ONLY,
        Command::Attach(_) => "hya attach": ATTACH, Command::Exec(ExecArgs { oneshot: true, .. }) => "hya exec --oneshot": ONESHOT_RUNTIME,
        Command::Exec(_) => "hya exec": HEADLESS_RUNTIME, Command::Acp(_) => "hya acp": ACP,
        Command::Server { action: S::Run { .. } } => "hya server run": FULL_RUNTIME, Command::Server { action: S::Start { .. } } => "hya server start": FULL_RUNTIME,
        Command::Server { action: S::Restart { .. } } => "hya server restart": FULL_RUNTIME, Command::Server { action: S::Upgrade { .. } } => "hya server upgrade": FULL_RUNTIME,
        Command::Server { action: S::Reload { .. } } => "hya server reload": DB_ONLY, Command::Server { action: S::Stop { .. } } => "hya server stop": DB_ONLY,
        Command::Server { action: S::Status(_) } => "hya server status": DB_ONLY, Command::Server { action: S::Logs { .. } } => "hya server logs": DB_ONLY,
        Command::Server { action: S::List(_) } => "hya server list": NONE,
        Command::Remote(_) => "hya remote": DB_ONLY,
        Command::Relay { command: R::Proxy(_) } => "hya relay proxy": NONE, Command::Relay { command: R::Bridge(_) } => "hya relay bridge": NONE,
        Command::Relay { command: R::Doctor(_) } => "hya relay doctor": NONE, Command::Relay { .. } => "hya relay": DB_ONLY,
        Command::Auth { command: A::Login { .. } } => "hya auth login": BUNDLES_AND_DB, Command::Auth { command: A::Logout { .. } } => "hya auth logout": BUNDLES_AND_DB,
        Command::Auth { command: A::Use { .. } } => "hya auth use": DB_ONLY, Command::Auth { command: A::List { .. } } => "hya auth list": NONE,
        Command::Provider { command: P::Add(_) } => "hya provider add": BUNDLES_AND_DB, Command::Provider { command: P::List { .. } } => "hya provider list": BUNDLES_AND_DB,
        Command::Provider { command: P::Remove { .. } } => "hya provider remove": DB_ONLY,
        Command::Model { command: M::Default { .. } } => "hya model default": NONE, Command::Model { command: M::List { .. } } => "hya model list": BUNDLES_AND_DB,
        Command::Session { .. } => "hya session": DB_ONLY, Command::Agent { .. } => "hya agent list": BUNDLES_ONLY,
        Command::Bundle { command: B::List { .. } } => "hya bundle list": BUNDLES_ONLY, Command::Bundle { command: B::Search { .. } } => "hya bundle search": BUNDLES_ONLY,
        Command::Bundle { command: B::Install { .. } } => "hya bundle install": DB_ONLY, Command::Bundle { command: B::Upgrade { .. } } => "hya bundle upgrade": DB_ONLY,
        Command::Bundle { command: B::Remove { .. } } => "hya bundle remove": DB_ONLY, Command::Bundle { command: B::Enable { .. } } => "hya bundle enable": DB_ONLY,
        Command::Bundle { command: B::Disable { .. } } => "hya bundle disable": DB_ONLY, Command::Bundle { command: B::Refresh } => "hya bundle refresh": DB_ONLY,
        Command::Bundle { command: B::Registry(_) } => "hya bundle registry": NONE, Command::Bundle { command: B::Mirror { .. } } => "hya bundle mirror": NONE,
        Command::Bundle { command: B::Info { .. } } => "hya bundle info": NONE, Command::Bundle { command: B::Schema { .. } } => "hya bundle schema": NONE,
        Command::Bundle { command: B::Pack { .. } } => "hya bundle pack": NONE, Command::Bundle { command: B::Verify { .. } } => "hya bundle verify": NONE,
        Command::Doctor(_) => "hya doctor": BUNDLES_AND_DB, Command::Update(_) => "hya update": UPDATE,
        Command::Migrate(_) => "hya migrate": NONE,
        Command::Completions { .. } => "hya completions": BUNDLES_ONLY,
    }
}

pub(crate) fn validate_flag_caps(cli: &Cli, label: &str, caps: FlagCaps) -> anyhow::Result<()> {
    for (bit, set, flag) in [
        (FlagCaps::MODEL, cli.model.is_some(), "--model"),
        (FlagCaps::MODEL, cli.effort.is_some(), "--effort"),
        (FlagCaps::YOLO, cli.yolo, "--yolo"),
        (FlagCaps::BARE, cli.bare, "--bare"),
        (FlagCaps::BUNDLES, cli.bundles.is_some(), "--bundles"),
        (FlagCaps::PURE, cli.pure, "--pure"),
        (FlagCaps::DB, cli.db.is_some(), "--db"),
    ] {
        anyhow::ensure!(
            (caps.0 & bit) != 0 || !set,
            "{flag} does not apply to `{label}`"
        );
    }
    anyhow::ensure!(
        (caps.0 & FlagCaps::TRUST) != 0 || cli.trust.is_none(),
        "--trust does not apply to `{label}` (use `hya trust` to set the Project decision)"
    );
    Ok(())
}

pub(crate) fn reject_bare_only_flags(cli: &Cli) -> anyhow::Result<()> {
    for (bad, msg) in [
        (
            cli.web_port.is_some(),
            "--web-port only applies to bare `hya` (or `hya attach --web-port`); use `hya server run --bind` for the server",
        ),
        (
            cli.continue_session,
            "--continue at the root only applies to bare `hya`; pass it after `exec` or `attach`",
        ),
        (
            cli.resume.is_some(),
            "--resume at the root only applies to bare `hya`; pass it after `attach`",
        ),
        (
            !cli.allow_host.is_empty(),
            "--allow-host at the root only applies to bare `hya`; pass it after `server run|start|restart`",
        ),
    ] {
        anyhow::ensure!(!bad, "{msg}");
    }
    Ok(())
}

pub(crate) fn allow_host_names(names: &[String]) -> anyhow::Result<Vec<String>> {
    if names.is_empty() {
        return Ok(Vec::new());
    }
    hya_server::server::HostPolicy::with_hosts(names)
        .map(|p| p.extra_hosts())
        .map_err(anyhow::Error::msg)
}

pub(crate) fn serve_host_policy(
    bind: &str,
    allow_hosts: &[String],
) -> anyhow::Result<hya_server::server::HostPolicy> {
    let h = bind.rsplit_once(':').map_or(bind, |(h, _)| h).trim();
    let b = h
        .strip_prefix('[')
        .and_then(|r| r.strip_suffix(']'))
        .unwrap_or(h);
    let wild = b.is_empty()
        || b == "*"
        || b.parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_unspecified());
    let mut names = allow_hosts.to_vec();
    if !wild && hya_server::server::HostPolicy::with_hosts([b]).is_ok() {
        names.push(b.to_owned());
    }
    hya_server::server::HostPolicy::with_hosts(&names).map_err(anyhow::Error::msg)
}

pub(crate) fn resolve_resume(cont: bool, resume: Option<&str>) -> Option<Resume> {
    if cont {
        return Some(Resume::Continue);
    }
    let id = resume?.trim();
    Some(if id.is_empty() {
        Resume::Pick
    } else {
        Resume::Session(id.to_owned())
    })
}

impl LinkSource {
    pub(crate) fn from_arg(arg: Option<&str>) -> Self {
        match arg.map(str::trim) {
            Some("-") => Self::Stdin,
            None | Some("") => Self::Env,
            Some(l) => Self::Arg(l.to_owned()),
        }
    }

    pub(crate) fn exposed_in_argv(&self) -> bool {
        matches!(self, Self::Arg(_))
    }
}

pub(crate) fn parse_transport(t: &str) -> anyhow::Result<Transport> {
    t.parse()
        .map_err(|_| anyhow::anyhow!("--transport {t:?}: expected auto, grpc, or ws"))
}

pub(crate) fn resolve_attach_target(a: &AttachArgs) -> anyhow::Result<AttachTarget> {
    let t = a.target.as_deref().map(str::trim);
    if let Some(u) = t
        && (u.starts_with("http://") || u.starts_with("https://"))
    {
        anyhow::ensure!(
            !u.contains(char::is_whitespace),
            "attach URL must not contain whitespace: {u:?}"
        );
        anyhow::ensure!(
            a.transport.is_none(),
            "--transport only applies to relay links (`hya://…`), not HTTP URLs"
        );
        anyhow::ensure!(
            a.ca.is_none(),
            "--ca only applies to relay links (`hya://…`), not HTTP URLs"
        );
        return Ok(AttachTarget::Http(u.trim_end_matches('/').to_owned()));
    }
    Ok(AttachTarget::Relay {
        source: LinkSource::from_arg(t),
        ca: a.ca.clone(),
        transport: a.transport.as_deref().map(parse_transport).transpose()?,
    })
}

pub(crate) fn merge_model_effort(
    model: Option<String>,
    effort: Option<String>,
) -> anyhow::Result<Option<String>> {
    let Some(e) = effort
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
    else {
        return Ok(model);
    };
    crate::provider::ReasoningEffort::parse(&e)
        .ok_or_else(|| anyhow::anyhow!("invalid effort `{e}`"))?;
    let Some(m) = model else {
        anyhow::bail!("--effort requires --model")
    };
    anyhow::ensure!(
        !m.contains('#'),
        "--effort conflicts with a model effort suffix"
    );
    Ok(Some(format!("{m}#{e}")))
}

/// Bundle co-upgrade policy for `hya update --bundles <profile|compat|all|none>`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum UpdateBundlesMode {
    /// Upgrade ABI-incompatible native bundles plus official profile/first-party bundles.
    #[default]
    Profile,
    /// Only replace ABI/host-incompatible native bundles.
    Compat,
    /// Upgrade all installed bundles alongside the core release.
    All,
    /// Do not upgrade any bundles; block if ABI-incompatible native bundles are installed.
    None,
}

impl UpdateBundlesMode {
    pub(crate) fn resolve(cli_bundles: Option<&str>, no_bundles: bool) -> anyhow::Result<Self> {
        if no_bundles {
            anyhow::ensure!(
                cli_bundles.is_none(),
                "--no-bundles cannot be combined with --bundles"
            );
            return Ok(Self::None);
        }
        let Some(raw) = cli_bundles else {
            return Ok(Self::Profile);
        };
        match raw.trim().to_ascii_lowercase().as_str() {
            "profile" => Ok(Self::Profile),
            "compat" => Ok(Self::Compat),
            "all" => Ok(Self::All),
            "none" => Ok(Self::None),
            other => anyhow::bail!(
                "invalid --bundles mode `{other}` for `hya update`; expected one of: profile, compat, all, none"
            ),
        }
    }

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Profile => "profile",
            Self::Compat => "compat",
            Self::All => "all",
            Self::None => "none",
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use clap::CommandFactory as _;

    fn p(cmd: &str) -> Cli {
        Cli::try_parse_from(cmd.split_whitespace()).unwrap_or_else(|e| panic!("{cmd}: {e}"))
    }

    #[test]
    fn oneshot_only_accepts_fresh_budgeted_exec() {
        for invalid in [
            "hya --oneshot",
            "hya exec x --oneshot",
            "hya exec x --oneshot --time-budget 0",
            "hya exec x --oneshot --time-budget 60 --continue",
            "hya exec x --oneshot --time-budget 60 --session x",
            "hya exec x --oneshot --time-budget 60 --ephemeral --actions",
        ] {
            assert!(
                Cli::try_parse_from(invalid.split_whitespace()).is_err(),
                "{invalid}"
            );
        }
        // Global flags may precede the subcommand. Validate them with
        // the same capability table as the real CLI dispatch.
        for flag in ["--bare", "--pure"] {
            for cmd in [
                format!("hya {flag} exec x --oneshot --time-budget 60"),
                format!("hya exec {flag} x --oneshot --time-budget 60"),
            ] {
                let cli = p(&cmd);
                let (label, caps) = command_caps(cli.command.as_ref().unwrap()).unwrap();
                assert!(validate_flag_caps(&cli, label, caps).is_err(), "{cmd}");
            }
        }
        let Some(Command::Exec(run)) = p("hya exec x --time-budget 60").command else {
            panic!()
        };
        assert!(!run.oneshot);
        let Some(Command::Exec(run)) = p("hya exec x --time-budget 60 --oneshot").command else {
            panic!()
        };
        assert!(run.oneshot);
    }

    #[test]
    fn deferred_branches_preserve_help_and_suggestions() {
        let full = Cli::command();
        for branch in std::iter::once(&full).chain(full.get_subcommands()) {
            for flag in ["--help", "-h", "--profil"] {
                let mut argv = vec![OsString::from("hya")];
                if branch.get_name() != "hya" {
                    argv.push(branch.get_name().into());
                }
                argv.push(flag.into());
                let output =
                    |cmd: clap::Command| cmd.try_get_matches_from(&argv).unwrap_err().to_string();
                assert_eq!(
                    output(core_command(&argv)),
                    output(full.clone()),
                    "{argv:?}"
                );
            }
        }
    }

    #[test]
    fn cli_parses_commands_enforces_caps_and_rejects_legacy() {
        assert_eq!(Cli::command().get_name(), "hya");
        for bad in [
            "hya auth login --api-key-stdin",
            "hya auth login --oauth test-plan",
            "hya auth login --new",
            "hya auth login --label work",
            "hya auth login --base-url https://example.com",
            "hya --mini",
            "hya --port 3250",
            "hya serve",
            "hya proxy",
            "hya bridge",
            "hya doctor --relay",
            "hya exec --ephemeral -c hi",
            "hya exec hi --include-subagents",
        ] {
            assert!(
                Cli::try_parse_from(bad.split_whitespace()).is_err(),
                "{bad}"
            );
        }
        assert!(reject_bare_only_flags(&p("hya --web-port 4000 doctor")).is_err());
        assert!(
            validate_flag_caps(
                &p("hya --model a/b doctor"),
                "hya doctor",
                FlagCaps::BUNDLES_AND_DB
            )
            .is_err()
        );
        assert!(
            validate_flag_caps(
                &p("hya --trust all server start"),
                "hya server start",
                FlagCaps::FULL_RUNTIME
            )
            .is_err()
        );
        assert!(
            validate_flag_caps(
                &p("hya --trust limited exec hi"),
                "hya exec",
                FlagCaps::HEADLESS_RUNTIME
            )
            .is_ok()
        );
        assert_eq!(
            merge_model_effort(Some("p/m".into()), Some("high".into()))
                .unwrap()
                .as_deref(),
            Some("p/m#high")
        );
        assert!(merge_model_effort(None, Some("high".into())).is_err());
        assert_eq!(resolve_resume(true, None), Some(Resume::Continue));
        assert_eq!(resolve_resume(false, Some("")), Some(Resume::Pick));
        assert_eq!(
            resolve_resume(false, Some("s1")),
            Some(Resume::Session("s1".into()))
        );
        let Command::Attach(a) = p("hya attach http://127.0.0.1:8080/").command.unwrap() else {
            panic!()
        };
        assert_eq!(
            resolve_attach_target(&a).unwrap(),
            AttachTarget::Http("http://127.0.0.1:8080".into())
        );
        let Command::Attach(bad) = p("hya attach http://127.0.0.1:8080 --transport ws")
            .command
            .unwrap()
        else {
            panic!()
        };
        assert!(resolve_attach_target(&bad).is_err());
        let Command::Migrate(m) = p(
            "hya migrate --from pi --from codex --dry-run --force --scope user --dir /tmp/p --json",
        )
        .command
        .unwrap() else {
            panic!()
        };
        assert_eq!(m.from, vec![MigrateSource::Pi, MigrateSource::Codex]);
        assert!(m.dry_run && m.force && m.json);
        assert_eq!(m.scope, MigrateScope::User);
        assert_eq!(m.dir, Some(PathBuf::from("/tmp/p")));
        assert!(
            validate_flag_caps(&p("hya --db /tmp/x migrate"), "hya migrate", FlagCaps::NONE)
                .is_err()
        );

        let Command::Auth {
            command:
                AuthCommand::Login {
                    provider,
                    api_key_stdin,
                    new_account,
                    label,
                    base_url,
                    ..
                },
        } = p("hya auth login anthropic --new --label work --base-url https://relay.example/v1 --api-key-stdin")
            .command
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(provider.as_deref(), Some("anthropic"));
        assert!(api_key_stdin);
        assert!(new_account);
        assert_eq!(label.as_deref(), Some("work"));
        assert_eq!(base_url.as_deref(), Some("https://relay.example/v1"));

        let Command::Auth {
            command: AuthCommand::Use { provider, account },
        } = p("hya auth use anthropic work").command.unwrap()
        else {
            panic!()
        };
        assert_eq!(provider, "anthropic");
        assert_eq!(account, "work");

        // Verify Clap command tree has no conflicting long/short flags.
        Cli::command().debug_assert();

        // Update flags + bundles mode resolution.
        let upd_cli = p(
            "hya update --bundles=compat --json-progress --drain-timeout 45 --allow-restart-in-session",
        );
        assert!(validate_flag_caps(&upd_cli, "hya update", FlagCaps::UPDATE).is_ok());
        assert_eq!(
            UpdateBundlesMode::resolve(upd_cli.bundles.as_deref(), false).unwrap(),
            UpdateBundlesMode::Compat
        );
        let Command::Update(upd) = upd_cli.command.unwrap() else {
            panic!()
        };
        assert!(upd.json_progress);
        assert_eq!(upd.drain_timeout, 45);
        assert!(upd.allow_restart_in_session);
        assert!(
            validate_flag_caps(&p("hya update --bare"), "hya update", FlagCaps::UPDATE).is_err()
        );

        let rb_cli = p("hya update --rollback");
        let Command::Update(rb) = rb_cli.command.unwrap() else {
            panic!()
        };
        assert!(rb.rollback);

        // UpdatePreflight legacy positional socket & new --plan/--commit/--rollback modes.
        let Command::UpdatePreflight(pf_legacy) =
            p("hya update-preflight /tmp/update.sock --from-source --yes")
                .command
                .unwrap()
        else {
            panic!()
        };
        assert_eq!(pf_legacy.socket, Some(PathBuf::from("/tmp/update.sock")));
        assert!(pf_legacy.from_source && pf_legacy.yes);

        let Command::UpdatePreflight(pf_plan) = p(
            "hya update-preflight --plan /tmp/plan.json --staging-dir /tmp/stage --bundles=profile",
        )
        .command
        .unwrap() else {
            panic!()
        };
        assert_eq!(pf_plan.plan, Some(PathBuf::from("/tmp/plan.json")));
        assert_eq!(pf_plan.staging_dir, Some(PathBuf::from("/tmp/stage")));

        let Command::DetachedRestart(dr) =
            p("hya __detached-restart --exe /opt/hya/bin/hya --target-db /tmp/s.db --delay-ms 250")
                .command
                .unwrap()
        else {
            panic!()
        };
        assert_eq!(dr.exe, PathBuf::from("/opt/hya/bin/hya"));
        assert_eq!(dr.target_db, "/tmp/s.db");
        assert_eq!(dr.delay_ms, 250);
    }
}
