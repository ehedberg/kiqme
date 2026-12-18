//! Count commands in redis-cli MONITOR output without printing payloads.
use std::{
    collections::BTreeMap,
    io::{self, BufRead},
};

fn command(line: &str) -> Option<&str> {
    let (timestamp, rest) = line.split_once(" [")?;
    timestamp.parse::<f64>().ok()?;
    let (_, args) = rest.split_once("] \"")?;
    Some(args.split_once('"')?.0)
}

fn main() -> io::Result<()> {
    let mut counts = BTreeMap::new();
    for line in io::stdin().lock().lines() {
        if let Some(name) = command(&line?) {
            *counts.entry(name.to_ascii_uppercase()).or_insert(0u64) += 1;
        }
    }
    let mut rows: Vec<_> = counts.into_iter().collect();
    rows.sort_by_key(|&(_, count)| std::cmp::Reverse(count));
    for (name, count) in rows {
        println!("{count:>8} {name}");
    }
    Ok(())
}

#[test]
fn extracts_only_the_command() {
    assert_eq!(command("OK"), None);
    assert_eq!(
        command(r#"1.23 [0 [::1]:34910] "HELLO" "3""#),
        Some("HELLO")
    );
    assert_eq!(command(r#"1.24 [0 lua] "get" "key""#), Some("get"));
}
