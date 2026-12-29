use std::process::Command;

fn run(args: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_tracedb"))
        .arg("--sample")
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn invalid_queries_fail_before_connecting() {
    for (args, expected) in [
        (vec!["trace", "xyz"], "hex trace ID"),
        (vec!["search", "--token", "two words"], "one ASCII"),
        (vec!["search", "   "], "blank"),
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_tracedb"))
            .args(args)
            .output()
            .unwrap();
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains(expected));
    }
}

#[test]
#[ignore = "needs scripts/ch server and tracedb --sample ingest exgentic"]
fn first_shard_contract() {
    let totals = run(&["stats", "--by", "benchmark"]);
    assert!(totals.contains("appworld\t15093\t8343\t"));
    assert_eq!(
        run(&["stats", "--by", "session", "--limit", "200"])
            .lines()
            .count(),
        151
    );
    let matches = run(&["search", "--token", "error"]);
    assert_eq!(
        matches,
        run(&["--layout", "time", "search", "--token", "error"])
    );
    let id = matches.lines().nth(1).unwrap().split('\t').next().unwrap();
    let meta = run(&["trace", id]);
    assert_eq!(meta, run(&["--layout", "time", "trace", id]));
    let full = run(&["trace", id, "--full"]);
    assert_eq!(meta.lines().count(), full.lines().count() + 1);
    assert!(full.starts_with('{') && full.contains("\"input_messages\":"));
    let phrase = run(&["search", "error", "--limit", "1"]);
    assert_eq!(phrase.lines().count(), 2);
}
