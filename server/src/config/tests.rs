use super::*;

fn args(line: &str) -> Result<Option<Config>, String> {
    Config::from_args(line.split_whitespace().map(String::from))
}

/// A file removed at the end of the test.
struct TempFile(PathBuf);

impl TempFile {
    fn new(text: &str) -> Self {
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "hashtally-server-config-{}-{}.toml",
            std::process::id(),
            NEXT.fetch_add(1, Relaxed)
        ));
        fs::write(&path, text).expect("a file");
        Self(path)
    }

    fn arg(&self) -> String {
        format!("--config {}", self.0.display())
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

#[test]
fn a_command_line_reads_into_a_config() {
    let config = args(
        "--dir /c --sync-from /w --listen 0.0.0.0:9000 --deadline-ms 250 --verify --allow-keyless",
    )
    .unwrap()
    .unwrap();
    assert!(matches!(
        &config.source,
        Source::Dir { path, sync_from: Some(from) } if path == &PathBuf::from("/c") && from == &PathBuf::from("/w")
    ));
    assert_eq!(config.listen, SocketAddr::from(([0, 0, 0, 0], 9000)));
    assert_eq!(config.deadline, Duration::from_millis(250));
    assert!(config.verify && config.allow_keyless);
    let config = args("--snapshot /s.afc").unwrap().unwrap();
    assert!(matches!(config.source, Source::Snapshot(_)));
    assert!(!config.allow_keyless);
    assert_eq!(config.presets.default_preset().0, "default");
    assert!(args("--help").unwrap().is_none());
    assert!(args("--dir /c --config /nowhere --help").unwrap().is_none());
}

#[test]
fn a_bad_command_line_is_refused() {
    for line in [
        "",
        "--dir /c --snapshot /s",
        "--snapshot /s --sync-from /w",
        "--dir",
        "--dir /c --queue many",
        "--dir /c --search-threads 0",
        "--dir /c --bogus",
        "--dir /c --floor-base 4",
        "--dir /c --default-preset nope",
        "--dir /c --config",
        "--dir /c --config /nowhere/hashtally.toml",
        "--store /s",
        "--wal /w",
        "--dir /c --wal /w",
        "--snapshot /s --wal /w",
        "--store /s --wal /w --dir /c",
        "--store /s --wal /w --snapshot /f",
        "--store /s --wal /w --sync-from /x",
        "--store /s --wal /w --max-rows 0",
        "--dir /c --search-memory 0",
        "--store /s --wal /w --max-write-body 0",
        "--store /s --wal /w --write-queue lots",
    ] {
        assert!(args(line).is_err(), "{line:?}");
    }
}

/// The clocks and limits that keep a slow or greedy caller from holding the
/// node: what they are unless said, the flag, the file, and what is refused.
#[test]
fn the_clocks_and_limits_on_callers_are_set_by_flags_and_by_the_file() {
    let config = args("--dir /c").unwrap().unwrap();
    assert_eq!(config.header_timeout, Duration::from_secs(30));
    assert_eq!(config.body_timeout, Duration::from_secs(30));
    assert_eq!(config.write_timeout, Duration::from_secs(60));
    assert_eq!(config.max_connections, 1024);
    assert_eq!(config.max_inflight_bytes, 256 << 20);
    assert!(config.search_memory > 0);
    let config = args("--dir /c --search-memory 77").unwrap().unwrap();
    assert_eq!(config.search_memory, 77);
    let file = TempFile::new("dir = \"/c\"\nsearch_memory = 78\n");
    let config = args(&file.arg()).unwrap().unwrap();
    assert_eq!(config.search_memory, 78);
    let config = args(
            "--dir /c --header-timeout-ms 5 --body-timeout-ms 6 --write-timeout-ms 7 --max-connections 8 --max-inflight-bytes 9",
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            config.header_timeout,
            config.body_timeout,
            config.write_timeout,
            config.max_connections,
            config.max_inflight_bytes
        ),
        (
            Duration::from_millis(5),
            Duration::from_millis(6),
            Duration::from_millis(7),
            8,
            9
        )
    );
    let file = TempFile::new(
        "dir = \"/c\"\nheader_timeout_ms = 11\nbody_timeout_ms = 12\nwrite_timeout_ms = 13\nmax_connections = 14\nmax_inflight_bytes = 15\n",
    );
    let config = args(&format!("--body-timeout-ms 99 {}", file.arg()))
        .unwrap()
        .unwrap();
    assert_eq!(config.header_timeout, Duration::from_millis(11));
    assert_eq!(
        config.body_timeout,
        Duration::from_millis(99),
        "a flag wins"
    );
    assert_eq!(config.write_timeout, Duration::from_millis(13));
    assert_eq!(
        (config.max_connections, config.max_inflight_bytes),
        (14, 15)
    );
    // Zero would be a clock that is over before it starts, or no room at all.
    for flag in [
        "--header-timeout-ms 0",
        "--body-timeout-ms 0",
        "--write-timeout-ms 0",
        "--body-timeout-ms 86400001",
        "--header-timeout-ms 18446744073709551615",
        "--max-connections 0",
        "--max-inflight-bytes 0",
        "--max-connections many",
        "--body-timeout-ms soon",
    ] {
        assert!(args(&format!("--dir /c {flag}")).is_err(), "{flag}");
    }
    let file = TempFile::new("dir = \"/c\"\nmax_connections = 0\n");
    assert!(args(&file.arg()).is_err());
}

#[test]
fn a_store_is_a_source_with_a_log_and_limits_for_writes() {
    let config = args("--store /s --wal /w").unwrap().unwrap();
    assert!(matches!(
        &config.source,
        Source::Store { path, wal } if path == &PathBuf::from("/s") && wal == &PathBuf::from("/w")
    ));
    assert_eq!(config.max_write_body, 16 << 20);
    assert_eq!(config.max_rows, 1_000_000);
    assert_eq!(config.write_queue, 64 << 20);
    let config = args("--wal /w --store /s --max-write-body 1000 --max-rows 7 --write-queue 5")
        .unwrap()
        .unwrap();
    assert_eq!(
        (config.max_write_body, config.max_rows, config.write_queue),
        (1000, 7, 5)
    );

    // From a file; a store on the command line replaces the file's
    // source, and a lone --wal only the file's log.
    let file = TempFile::new(
        "store = \"/from-file\"\nwal = \"/log-from-file\"\nmax_rows = 9\nwrite_queue = 100\n",
    );
    let config = args(&file.arg()).unwrap().unwrap();
    assert!(matches!(
        &config.source,
        Source::Store { path, wal } if path == &PathBuf::from("/from-file") && wal == &PathBuf::from("/log-from-file")
    ));
    assert_eq!((config.max_rows, config.write_queue), (9, 100));
    let config = args(&format!("--wal /elsewhere {}", file.arg()))
        .unwrap()
        .unwrap();
    assert!(matches!(
        &config.source,
        Source::Store { path, wal } if path == &PathBuf::from("/from-file") && wal == &PathBuf::from("/elsewhere")
    ));
    let config = args(&format!("--dir /c {}", file.arg())).unwrap().unwrap();
    assert!(matches!(config.source, Source::Dir { .. }));
    assert!(
        args(&format!("--store /s {}", file.arg())).is_err(),
        "the file's log is not the new store's: --wal is needed"
    );
}

#[test]
fn a_file_sets_options_and_presets_and_flags_override_it() {
    let file = TempFile::new(
        r#"
            dir = "/from-file"
            listen = "0.0.0.0:9100"
            deadline_ms = 400
            search_threads = 3
            allow_keyless = true
            default_preset = "strict"

            [presets.strict]
            min_total_votes = 24
            min_best_votes = 16

            [presets.loose]
            floor_base = 8
            fanout = 0
            "#,
    );
    let config = args(&file.arg()).unwrap().unwrap();
    assert!(
        matches!(&config.source, Source::Dir { path, sync_from: None } if path == &PathBuf::from("/from-file"))
    );
    assert_eq!(config.listen, SocketAddr::from(([0, 0, 0, 0], 9100)));
    assert_eq!(config.deadline, Duration::from_millis(400));
    assert_eq!(config.search_threads, 3);
    assert!(config.allow_keyless);
    assert_eq!(config.presets.default_preset().0, "strict");
    assert_eq!(config.presets.default_preset().1.min_best_votes, 16);
    assert_eq!(config.presets.get("loose").unwrap().1.fanout, None);
    // Flags win; the order of flag and file does not matter.
    let config = args(&format!(
        "--listen 127.0.0.1:1 --default-preset loose --search-threads 5 {}",
        file.arg()
    ))
    .unwrap()
    .unwrap();
    assert_eq!(config.listen, SocketAddr::from(([127, 0, 0, 1], 1)));
    assert_eq!(config.search_threads, 5);
    assert_eq!(config.deadline, Duration::from_millis(400));
    assert_eq!(config.presets.default_preset().0, "loose");
    // A source on the command line replaces the file's; a lone
    // --sync-from only adds to it.
    let config = args(&format!("--snapshot /s.afc {}", file.arg()))
        .unwrap()
        .unwrap();
    assert!(matches!(config.source, Source::Snapshot(_)));
    let config = args(&format!("--sync-from /w {}", file.arg()))
        .unwrap()
        .unwrap();
    assert!(matches!(
        &config.source,
        Source::Dir {
            sync_from: Some(_),
            ..
        }
    ));
}

#[test]
fn a_file_with_any_error_is_refused() {
    for (text, wants) in [
        ("dir = \"/c\"\nbogus = 1\n", "bogus"),
        ("dir = \"/c\"\nqueue = \"many\"\n", "queue"),
        ("dir = \"/c\"\nlisten = \"here\"\n", "listen"),
        ("dir = \"/c\"\n[presets.a]\nfanuot = 1\n", "fanuot"),
        (
            "dir = \"/c\"\n[presets.a]\nmin_total_votes = 1\nfloor_base = 2\n",
            "presets.a",
        ),
        ("dir = \"/c\"\ndefault_preset = \"nope\"\n", "nope"),
        ("dir = \"/c\"\nsearch_threads = 0\n", "thread"),
        ("dir = ", "dir"),
        ("", "--dir"),
    ] {
        let file = TempFile::new(text);
        let err = args(&file.arg()).expect_err(text);
        assert!(err.contains(wants), "{err} for {text:?}");
    }
    // Every problem with the presets at once.
    let file = TempFile::new(
        "dir = \"/c\"\n[presets.a]\nfloor_density = -1.0\n[presets.b]\nmin_total_votes = 1\nfloor_base = 2\n",
    );
    let err = args(&file.arg()).unwrap_err();
    assert!(
        err.contains("presets.a") && err.contains("presets.b"),
        "{err}"
    );
}

#[test]
fn the_credentials_of_the_client_port_come_from_flags_or_the_file() {
    // Given none, a config has none: it is the start that refuses it.
    let config = args("--dir /c").unwrap().unwrap();
    assert!(config.tls_cert.is_none() && config.tls_key.is_none() && config.tokens.is_none());
    assert_eq!(config.credentials_poll, Duration::from_secs(5));

    let config =
        args("--dir /c --tls-cert /n.pem --tls-key /k.pem --tokens /t --credentials-poll-ms 250")
            .unwrap()
            .unwrap();
    assert_eq!(config.tls_cert, Some(PathBuf::from("/n.pem")));
    assert_eq!(config.tls_key, Some(PathBuf::from("/k.pem")));
    assert!(matches!(&config.tokens, Some(TokenSource::File(p)) if p == &PathBuf::from("/t")));
    assert_eq!(config.credentials_poll, Duration::from_millis(250));

    // A certificate without its key, or a key without its certificate, is a
    // mistake of the command line, and so is a poll that is not a number.
    for line in [
        "--dir /c --tls-cert /n.pem",
        "--dir /c --tls-key /k.pem",
        "--dir /c --tls-cert",
        "--dir /c --tokens",
        "--dir /c --credentials-poll-ms often",
    ] {
        assert!(args(line).is_err(), "{line:?}");
    }
    let error = args("--dir /c --tls-cert /n.pem").unwrap_err();
    assert!(error.contains("go together"), "{error}");

    // The file's keys, and the flags replace what the file says one by one.
    let file = TempFile::new(
        "dir = \"/c\"\ntls_cert = \"/f.pem\"\ntls_key = \"/fk.pem\"\ntokens = \"/ft\"\ncredentials_poll_ms = 0\n",
    );
    let config = args(&file.arg()).unwrap().unwrap();
    assert_eq!(config.tls_cert, Some(PathBuf::from("/f.pem")));
    assert_eq!(config.tls_key, Some(PathBuf::from("/fk.pem")));
    assert!(matches!(&config.tokens, Some(TokenSource::File(p)) if p == &PathBuf::from("/ft")));
    assert_eq!(
        config.credentials_poll,
        Duration::ZERO,
        "0: on a signal only"
    );
    let config = args(&format!(
        "--tls-cert /n.pem --tokens /t {} --credentials-poll-ms 100",
        file.arg()
    ))
    .unwrap()
    .unwrap();
    assert_eq!(config.tls_cert, Some(PathBuf::from("/n.pem")));
    assert_eq!(config.tls_key, Some(PathBuf::from("/fk.pem")));
    assert!(matches!(&config.tokens, Some(TokenSource::File(p)) if p == &PathBuf::from("/t")));
    assert_eq!(config.credentials_poll, Duration::from_millis(100));
    // A key of the file that is no option: no way to say the port is plain.
    for key in [
        "tls = false",
        "insecure = true",
        "plaintext = true",
        "tokens = 7",
    ] {
        let file = TempFile::new(&format!("dir = \"/c\"\n{key}\n"));
        assert!(args(&file.arg()).is_err(), "{key}");
    }
}

const GROUP: &str = "--store /s --wal /w --node-id 2 --peer-listen 0.0.0.0:7000 \
        --peer 1=a:7000 --peer 2=b:7000 --peer 3=c:7000 \
        --peer-ca /ca.pem --peer-cert /c.pem --peer-key /k.pem";

#[test]
fn a_node_that_names_no_group_is_a_single_node() {
    assert!(
        args("--store /s --wal /w")
            .unwrap()
            .unwrap()
            .group
            .is_none()
    );
    assert!(args("--dir /c").unwrap().unwrap().group.is_none());
}

#[test]
fn a_group_is_the_node_its_members_and_the_certificates_with_defaults_for_the_rest() {
    let group = args(GROUP).unwrap().unwrap().group.expect("a group");
    assert_eq!(group.node_id, 2);
    assert_eq!(group.peer_listen, SocketAddr::from(([0, 0, 0, 0], 7000)));
    assert_eq!(
        group
            .members
            .iter()
            .map(|(id, a)| (*id, a.as_str()))
            .collect::<Vec<_>>(),
        [(1, "a:7000"), (2, "b:7000"), (3, "c:7000")]
    );
    assert_eq!(group.ca, PathBuf::from("/ca.pem"));
    assert_eq!(group.cert, PathBuf::from("/c.pem"));
    assert_eq!(group.key, PathBuf::from("/k.pem"));
    assert_eq!(group.tls_name, "hashtally-peer");
    assert!(!group.bootstrap);
    assert_eq!(group.heartbeat, Duration::from_millis(250));
    assert_eq!(group.election_min, Duration::from_millis(750));
    assert_eq!(group.election_max, Duration::from_millis(1500));
    assert_eq!((group.window, group.window_bytes), (16, 16 << 20));
    assert_eq!((group.copy_rate, group.log_keep), (256 << 20, 1000));
    assert_eq!(group.log_keep_for, Duration::from_hours(1));

    let tuned = args(&format!(
        "{GROUP} --bootstrap --peer-name raft.internal --heartbeat-ms 40 --election-min-ms 200 \
             --election-max-ms 400 --peer-connect-ms 500 --peer-timeout-ms 1500 --peer-window 4 \
             --peer-window-bytes 65536 --copy-rate 0 --raft-log-keep 50 --raft-log-keep-ms 90000"
    ))
    .unwrap()
    .unwrap()
    .group
    .expect("a group");
    assert!(tuned.bootstrap);
    assert_eq!(tuned.tls_name, "raft.internal");
    assert_eq!(tuned.heartbeat, Duration::from_millis(40));
    assert_eq!(tuned.election_min, Duration::from_millis(200));
    assert_eq!(tuned.election_max, Duration::from_millis(400));
    assert_eq!(tuned.connect_timeout, Duration::from_millis(500));
    assert_eq!(tuned.timeout, Duration::from_millis(1500));
    assert_eq!((tuned.window, tuned.window_bytes), (4, 65536));
    assert_eq!((tuned.copy_rate, tuned.log_keep), (0, 50));
    assert_eq!(tuned.log_keep_for, Duration::from_secs(90));
}

#[test]
fn a_node_that_joins_a_group_that_is_running_needs_no_list_of_members() {
    let none = GROUP.replace(" --peer 1=a:7000 --peer 2=b:7000 --peer 3=c:7000", "");
    let group = args(&none).unwrap().unwrap().group.expect("a group");
    assert_eq!(group.node_id, 2);
    assert!(group.members.is_empty());
    assert!(!group.bootstrap);
    // A list it does give must have it in it, as ever.
    assert!(args(&format!("{none} --peer 1=a:7000")).is_err());
    assert!(args(&format!("{none} --peer 2=b:7000")).unwrap().is_some());
}

#[test]
fn a_group_that_is_not_whole_or_says_two_things_is_refused() {
    for line in [
        // Part of a group.
        "--store /s --wal /w --node-id 1",
        "--store /s --wal /w --peer-listen 0.0.0.0:7000",
        "--store /s --wal /w --peer 1=a:1",
        "--store /s --wal /w --bootstrap",
        "--store /s --wal /w --peer-window 4",
        // This node is not a member, a member twice, or none has an address.
        "--store /s --wal /w --node-id 9 --peer-listen 0.0.0.0:7000 --peer 1=a:1 --peer-ca /a --peer-cert /c --peer-key /k",
        "--store /s --wal /w --node-id 1 --peer-listen 0.0.0.0:7000 --peer 1=a:1 --peer 1=b:1 --peer-ca /a --peer-cert /c --peer-key /k",
        "--store /s --wal /w --node-id 1 --peer-listen 0.0.0.0:7000 --peer 1= --peer-ca /a --peer-cert /c --peer-key /k",
        "--store /s --wal /w --node-id 1 --peer-listen 0.0.0.0:7000 --peer a:1 --peer-ca /a --peer-cert /c --peer-key /k",
        "--store /s --wal /w --node-id 1 --peer-listen 0.0.0.0:7000 --peer x=a:1 --peer-ca /a --peer-cert /c --peer-key /k",
        "--store /s --wal /w --node-id 1 --peer-listen nowhere --peer 1=a:1 --peer-ca /a --peer-cert /c --peer-key /k",
    ] {
        assert!(args(line).is_err(), "{line:?}");
    }
    // Timers that cannot work: a heartbeat as slow as an election, an
    // election with no range, empty windows, no timeouts.
    for tuning in [
        "--heartbeat-ms 0",
        "--heartbeat-ms 750",
        "--heartbeat-ms 2000",
        "--election-min-ms 3000",
        "--election-max-ms 700",
        "--peer-window 0",
        "--peer-window-bytes 0",
        "--peer-connect-ms 0",
        "--peer-timeout-ms 0",
        "--peer-name",
    ] {
        assert!(args(&format!("{GROUP} {tuning}")).is_err(), "{tuning:?}");
    }
    // A group that bootstraps has members to start with.
    let none = GROUP.replace(" --peer 1=a:7000 --peer 2=b:7000 --peer 3=c:7000", "");
    assert!(
        args(&format!("{none} --bootstrap")).is_err(),
        "bootstrap without members"
    );
    // A group is of stores: there is no log to replicate without one.
    let dir = GROUP.replace("--store /s --wal /w", "--dir /c");
    assert!(args(&dir).is_err(), "a group with a directory to read");
    let snapshot = GROUP.replace("--store /s --wal /w", "--snapshot /f");
    assert!(args(&snapshot).is_err(), "a group with a snapshot to read");
}

#[test]
fn a_file_gives_a_group_and_the_flags_replace_what_they_say() {
    let file = TempFile::new(
        r#"
            store = "/s"
            wal = "/w"
            node_id = 1
            peer_listen = "0.0.0.0:7001"
            peers = ["1=a:7001", "2=b:7001", "3=c:7001"]
            peer_ca = "/ca.pem"
            peer_cert = "/c.pem"
            peer_key = "/k.pem"
            peer_name = "raft.internal"
            bootstrap = true
            heartbeat_ms = 50
            election_min_ms = 300
            election_max_ms = 600
            peer_window = 8
            copy_rate = 1000
            raft_log_keep = 20
            raft_log_keep_ms = 0
            "#,
    );
    let group = args(&file.arg()).unwrap().unwrap().group.expect("a group");
    assert_eq!(group.node_id, 1);
    assert_eq!(group.peer_listen, SocketAddr::from(([0, 0, 0, 0], 7001)));
    assert_eq!(group.members.len(), 3);
    assert!(group.bootstrap);
    assert_eq!(group.tls_name, "raft.internal");
    assert_eq!(group.heartbeat, Duration::from_millis(50));
    assert_eq!(
        (group.window, group.copy_rate, group.log_keep),
        (8, 1000, 20)
    );
    assert_eq!(group.log_keep_for, Duration::ZERO);

    // A flag replaces what the file says, the list of peers whole.
    let group = args(&format!(
        "{} --node-id 2 --peer 1=x:1 --peer 2=y:2 --peer-window 2",
        file.arg()
    ))
    .unwrap()
    .unwrap()
    .group
    .expect("a group");
    assert_eq!(group.node_id, 2);
    assert_eq!(group.members.len(), 2);
    assert_eq!(group.members[&2], "y:2");
    assert_eq!(group.window, 2);
    assert!(group.bootstrap, "what the file switched on stays on");
    assert_eq!(group.copy_rate, 1000);
    assert!(
        args(&format!(
            "{} --node-id 3 --peer 1=x:1 --peer 2=y:2",
            file.arg()
        ))
        .is_err(),
        "node 3 is no member"
    );

    // A file with a bad peer is refused.
    let bad = TempFile::new("store = \"/s\"\nwal = \"/w\"\npeers = [\"nonsense\"]\nnode_id = 1\n");
    assert!(args(&bad.arg()).is_err());
}

#[test]
fn errors_go_to_sentry_only_where_a_dsn_file_says() {
    assert_eq!(args("--dir /c").unwrap().unwrap().sentry, None);
    let config = args("--dir /c --sentry-dsn-file /run/dsn")
        .unwrap()
        .unwrap();
    assert_eq!(
        config.sentry,
        Some(SentryConfig {
            dsn_file: "/run/dsn".into(),
            environment: "production".into(),
        })
    );
    let config = args("--dir /c --sentry-dsn-file /run/dsn --sentry-environment staging")
        .unwrap()
        .unwrap();
    assert_eq!(config.sentry.unwrap().environment, "staging");
    // The file names them under the flags' names, and a flag is over the file.
    let file = TempFile::new(
        "dir = \"/c\"\nsentry_dsn_file = \"/from/file\"\nsentry_environment = \"qa\"\n",
    );
    let config = args(&file.arg()).unwrap().unwrap().sentry.unwrap();
    assert_eq!(
        (config.dsn_file, config.environment),
        ("/from/file".into(), "qa".to_owned())
    );
    let config = args(&format!("{} --sentry-environment staging", file.arg()))
        .unwrap()
        .unwrap()
        .sentry
        .unwrap();
    assert_eq!(config.environment, "staging");
    for (line, wanted) in [
        ("--sentry-environment staging", "goes with"),
        (
            "--sentry-dsn-file /d --sentry-environment ",
            "needs a value",
        ),
        ("--sentry-dsn-file /d --sentry-environment a/b", "letters"),
        ("--sentry-dsn-file", "needs a value"),
    ] {
        let error = args(&format!("--dir /c {line}")).unwrap_err();
        assert!(error.contains(wanted), "{line}: {error}");
    }
    // The DSN is in the file, never on the line: there is no flag that takes it.
    assert!(args("--dir /c --sentry-dsn https://k@h/1").is_err());
}

#[test]
fn a_preset_names_its_target_in_the_file() {
    let file = TempFile::new(
        "dir = \"/c\"\n[presets.strict]\ntarget_ms = 50\n[presets.loose]\ntarget_ms = 250\n",
    );
    let config = args(&file.arg()).unwrap().unwrap();
    let target = |name: &str| config.presets.get(name).unwrap().1.target;
    assert_eq!(target("strict"), Some(Duration::from_millis(50)));
    assert_eq!(target("loose"), Some(Duration::from_millis(250)));
    assert_eq!(target("default"), None);
    let bad = TempFile::new("dir = \"/c\"\n[presets.x]\ntarget_ms = 0\n");
    assert!(args(&bad.arg()).unwrap_err().contains("target_ms"));
}

#[test]
fn the_line_a_disk_is_refused_writes_at_is_95_percent_unless_told_otherwise() {
    assert_eq!(args("--dir /c").unwrap().unwrap().disk_full_pct, 95);
    let tuned = args("--store /s --wal /w --disk-full-pct 90")
        .unwrap()
        .unwrap();
    assert_eq!(tuned.disk_full_pct, 90);
    // 0 is no line, 100 a disk that is full to the last block.
    assert_eq!(
        args("--dir /c --disk-full-pct 0")
            .unwrap()
            .unwrap()
            .disk_full_pct,
        0
    );
    assert!(args("--dir /c --disk-full-pct 101").is_err());
    assert!(args("--dir /c --disk-full-pct -1").is_err());
    assert!(args("--dir /c --disk-full-pct many").is_err());
    let file = TempFile::new("store = \"/s\"\nwal = \"/w\"\ndisk_full_pct = 85\n");
    assert_eq!(args(&file.arg()).unwrap().unwrap().disk_full_pct, 85);
    // A flag replaces the file's.
    let over = args(&format!("{} --disk-full-pct 70", file.arg()))
        .unwrap()
        .unwrap();
    assert_eq!(over.disk_full_pct, 70);
    let too_much = TempFile::new("dir = \"/c\"\ndisk_full_pct = 120\n");
    assert!(args(&too_much.arg()).is_err());
}
