mod common;
use common::*;
use kiqme::store::RecoveryCoordinator;
use kiqme::store::Store;
use tokio::time::{Duration, sleep};
use tokio::{io::AsyncReadExt, time::timeout};
#[tokio::test]
async fn enqueue_during_recovery_and_resume_on_same_connections() {
    let dir = tempfile::tempdir().unwrap();
    let loading = RecoveryCoordinator::loading(&dir.path().join("journal")).unwrap();
    let (mut c, task) = connect(&loading);
    let (mut worker, worker_task) = connect(&loading);
    send(&mut c,"SELECT 2\nSADD queues q q\nlpush queue:q a b\nLPUSH queue:q c\nZADD schedule 1 j\nGET x\nLPUSH other x\nZADD schedule NX 1 j\nBRPOP queue:q 0.01").await;
    expect(&mut c, b"+OK\r\n:2\r\n:2\r\n:1\r\n:1\r\n").await;
    for _ in 0..3 {
        expect(&mut c, b"-LOADING kiqme is recovering\r\n").await;
    }
    expect(&mut c, b"*-1\r\n").await;
    send(&mut worker, "HELLO 3\nPING").await;
    timeout(Duration::from_secs(5), async {
        let mut hello = Vec::new();
        while !hello.ends_with(b"+PONG\r\n") {
            hello.push(worker.read_u8().await.unwrap());
        }
    })
    .await
    .unwrap();
    send(&mut worker, "BRPOP queue:q 0.01\nSELECT 2\nBRPOP queue:q 0").await;
    expect(&mut worker, b"_\r\n").await;
    expect(&mut worker, b"+OK\r\n").await;
    assert!(
        timeout(Duration::from_millis(20), worker.read_u8())
            .await
            .is_err()
    );
    loading
        .open_primary(dir.path().join("primary"), Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    expect(&mut worker, b"*2\r\n$7\r\nqueue:q\r\n$1\r\na\r\n").await;
    send(
        &mut c,
        "SCARD queues\nLRANGE queue:q 0 -1\nZCARD schedule\nSELECT 0\nLLEN queue:q",
    )
    .await;
    expect(
        &mut c,
        b":1\r\n*2\r\n$1\r\nc\r\n$1\r\nb\r\n:1\r\n+OK\r\n:0\r\n",
    )
    .await;
    close(c, task).await;
    close(worker, worker_task).await;
}

#[cfg(unix)]
#[tokio::test]
async fn sigkill_preserves_acknowledged_ingress_before_primary_open() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("data.ingress");
    kill_child(&journal, "ingress");
    let loading = RecoveryCoordinator::loading(&journal).unwrap();
    loading
        .open_primary(dir.path().join("data"), Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    let (mut c, task) = connect(&loading);
    send(&mut c, "SCARD queues\nLRANGE queue:q 0 -1\nZCARD schedule").await;
    expect(&mut c, b":1\r\n*2\r\n$1\r\nb\r\n$1\r\na\r\n:1\r\n").await;
    close(c, task).await;
}

#[cfg(unix)]
#[tokio::test]
async fn sigkill_after_batch_cleanup_restores_exact_order_and_retries_failed_suffix() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("data.ingress");
    kill_child(&journal, "ingress-replay");
    let data = journal.with_extension("primary");
    let repair = Store::open(&data).unwrap();
    let (mut c, task) = connect(&repair);
    send(&mut c, "LLEN queue:q\nDEL queue:blocked").await;
    expect(&mut c, b":256\r\n:1\r\n").await;
    close(c, task).await;
    drop(repair);
    let loading = RecoveryCoordinator::loading(&journal).unwrap();
    let primary = loading
        .open_primary(&data, Store::DEFAULT_CACHE_BYTES)
        .unwrap();
    let probe = primary.diagnostics();
    assert_eq!(probe.list_len(0, b"queue:q").unwrap(), 256);
    let (mut c, task) = connect(&loading);
    send(&mut c, "LPUSH queue:q 260").await;
    expect(&mut c, b":1\r\n").await;
    assert_eq!(probe.list_len(0, b"queue:q").unwrap(), 256);
    primary.recover().unwrap();
    assert_eq!(probe.list_len(0, b"queue:q").unwrap(), 261);
    send(&mut c, "LRANGE queue:q 0 -1\nRPOP queue:blocked").await;
    let mut expected = String::from("*261\r\n");
    for i in (0..261).rev() {
        expected.push_str(&format!("${}\r\n{i}\r\n", i.to_string().len()));
    }
    expected.push_str("$4\r\nlast\r\n");
    expect(&mut c, expected.as_bytes()).await;
    close(c, task).await;
}

#[tokio::test]
async fn rejected_transactions_stay_inert_across_cutover_and_brpop() {
    for end in ["EXEC", "DISCARD"] {
        let dir = tempfile::tempdir().unwrap();
        let route = RecoveryCoordinator::loading(&dir.path().join("journal")).unwrap();
        let (mut c, task) = connect(&route);
        let loading = b"-LOADING kiqme is recovering\r\n";
        send(
            &mut c,
            &format!("MULTI\nLPUSH queue:q x\nZADD schedule 1 x\n{end}\nMULTI\nSADD queues q"),
        )
        .await;
        expect(&mut c, &loading.repeat(6)).await;
        let primary = route
            .open_primary(dir.path().join("primary"), Store::DEFAULT_CACHE_BYTES)
            .unwrap();
        primary.recover().unwrap();
        send(&mut c,&format!("SET outside x\nLPUSH queue:q y\nBRPOP queue:q 0\n{end}\nEXISTS outside queue:q schedule queues\nMULTI\nLPUSH queue:q valid\nEXEC")).await;
        expect(&mut c, &loading.repeat(4)).await;
        expect(&mut c, b":0\r\n+OK\r\n+QUEUED\r\n*1\r\n:1\r\n").await;
        close(c, task).await;
    }
}

#[tokio::test]
async fn full_recovery_keeps_signals_ordered_and_replays_job_outcomes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    let backup = dir.path().join("backup");
    let route = RecoveryCoordinator::paired(&path, true).unwrap();
    let store = route
        .open_primary(&path, Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    let (mut c, t) = connect(&route);
    send(&mut c,"SADD queues q\nLPUSH queue:q existing\nMULTI\nLPUSH host:42:abcdef012345-signals TSTP\nEXPIRE host:42:abcdef012345-signals 60\nEXEC").await;
    expect(
        &mut c,
        b":1\r\n:1\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n:1\r\n:1\r\n",
    )
    .await;
    close(c, t).await;
    let _status = store.snapshot(&backup).unwrap();
    drop(store);
    drop(route);
    for data in [&path, &backup] {
        let route = RecoveryCoordinator::paired(data, true).unwrap();
        let (mut c, t) = connect(&route);
        send(&mut c,"LLEN queue:q\nLPUSH host:42:abcdef012345-signals TERM\nRPOP host:42:abcdef012345-signals\nINCRBY stat:processed 3\nRPUSH queue:q again\nZADD retry 2 retryjob\nLLEN queue:q").await;
        expect(
            &mut c,
            b":1\r\n:2\r\n$4\r\nTSTP\r\n:3\r\n:1\r\n:1\r\n:1\r\n",
        )
        .await;
        send(&mut c,"MULTI\nZADD dead 3 job\nZREMRANGEBYSCORE dead -inf 1\nZREMRANGEBYRANK dead 0 -100\nEXEC\nMULTI\nLPUSH queue:q invalid\nSET x y\nEXEC").await;
        expect(&mut c,b"+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n:1\r\n:0\r\n:0\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n-LOADING kiqme is recovering\r\n").await;
        close(c, t).await;
        drop(route);
        let route = RecoveryCoordinator::paired(data, true).unwrap();
        let (mut c, t) = connect(&route);
        send(&mut c,"RPOP host:42:abcdef012345-signals\nRPOP host:42:abcdef012345-signals\nGET stat:processed").await;
        expect(&mut c, b"$4\r\nTERM\r\n$-1\r\n$1\r\n3\r\n").await;
        route
            .open_primary(data, Store::DEFAULT_CACHE_BYTES)
            .unwrap()
            .recover()
            .unwrap();
        send(
            &mut c,
            "LLEN queue:q\nZCARD retry\nZCARD dead\nGET stat:processed",
        )
        .await;
        expect(&mut c, b":2\r\n:1\r\n:1\r\n$1\r\n3\r\n").await;
        close(c, t).await;
    }
}

#[test]
fn paired_database_rejects_missing_and_mismatched_companions() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a");
    let b = dir.path().join("b");
    for path in [&a, &b] {
        let route = RecoveryCoordinator::paired(path, false).unwrap();
        route
            .open_primary(path, Store::DEFAULT_CACHE_BYTES)
            .unwrap()
            .recover()
            .unwrap();
    }
    let other = b.with_extension("ingress");
    std::fs::rename(a.with_extension("ingress"), dir.path().join("saved")).unwrap();
    assert!(RecoveryCoordinator::paired(&a, true).is_err());
    assert!(!a.with_extension("ingress").exists());
    std::fs::rename(other, a.with_extension("ingress")).unwrap();
    assert!(RecoveryCoordinator::paired(&a, true).is_err());
}

#[tokio::test]
async fn full_recovery_does_not_promote_saved_schedule_entries() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let route = RecoveryCoordinator::paired(&path, false).unwrap();
    let store = route
        .open_primary(&path, Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    let (mut c, t) = connect(&route);
    send(&mut c, "ZADD schedule 1 due\nZADD schedule 2 due").await;
    expect(&mut c, b":1\r\n:0\r\n").await;
    close(c, t).await;
    store.purge().unwrap();
    drop(store);
    drop(route);
    let route = RecoveryCoordinator::paired(&path, true).unwrap();
    let (mut c, t) = connect(&route);
    load_script(&mut c).await;
    send(&mut c,"ZCARD schedule\nEVALSHA 000a4c2f82df69db1780053377a2c9b0741570e0 1 schedule 3\nBRPOP queue:empty 0.01").await;
    expect(&mut c, b":1\r\n$-1\r\n*-1\r\n").await;
    route
        .open_primary(&path, Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    send(&mut c, "ZCARD schedule").await;
    expect(&mut c, b":1\r\n").await;
    close(c, t).await;
}

#[cfg(unix)]
#[tokio::test]
async fn full_recovery_sigkill_then_disabled_admission_drains_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    kill_child(&path, "full");
    for full in [false, true] {
        let route = RecoveryCoordinator::paired(&path, full).unwrap();
        route
            .open_primary(&path, Store::DEFAULT_CACHE_BYTES)
            .unwrap()
            .recover()
            .unwrap();
        let (mut c, t) = connect(&route);
        send(
            &mut c,
            "GET stat:failed\nZCARD retry\nLLEN queue:q\nZCARD dead",
        )
        .await;
        expect(&mut c, b"$1\r\n1\r\n:1\r\n:1\r\n:1\r\n").await;
        close(c, t).await;
    }
}

#[tokio::test]
async fn full_recovery_rejects_unsupported_transactions_across_publication() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    let route = RecoveryCoordinator::paired(&path, true).unwrap();
    let (mut c, t) = connect(&route);
    send(
        &mut c,
        "MULTI\nLPUSH queue:q discarded\nDISCARD\nMULTI\nLPUSH queue:q rejected\nSET x y",
    )
    .await;
    expect(
        &mut c,
        b"+OK\r\n+QUEUED\r\n+OK\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n",
    )
    .await;
    route
        .open_primary(&path, Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    send(&mut c, "EXEC\nLLEN queue:q\nGET x").await;
    expect(&mut c, b"-LOADING kiqme is recovering\r\n:0\r\n$-1\r\n").await;
    close(c, t).await;
}

#[tokio::test]
async fn paired_snapshot_captures_committed_views_under_concurrent_writes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    let backup = dir.path().join("snapshot");
    let route = RecoveryCoordinator::paired(&path, true).unwrap();
    let store = route
        .open_primary(&path, Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    let (mut c, t) = connect(&route);
    send(&mut c, "SET seq 0\nSET stat:processed 0").await;
    expect(&mut c, b"+OK\r\n+OK\r\n").await;
    let target = backup.clone();
    let snapshot = tokio::task::spawn_blocking(move || store.snapshot(target));
    for n in 1..=20 {
        send(&mut c, "INCR seq\nINCR stat:processed").await;
        expect(&mut c, format!(":{n}\r\n:{n}\r\n").as_bytes()).await;
    }
    close(c, t).await;
    let _status = snapshot.await.unwrap().unwrap();
    let restore = RecoveryCoordinator::paired(&backup, false).unwrap();
    restore
        .open_primary(&backup, Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    let (mut c, t) = connect(&restore);
    send(&mut c, "INCR seq\nINCR stat:processed").await;
    let mut lines = tokio::io::AsyncBufReadExt::lines(tokio::io::BufReader::new(&mut c));
    let mut counts = Vec::new();
    for _ in 0..2 {
        let line = timeout(Duration::from_secs(5), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        counts.push(line.strip_prefix(':').unwrap().parse::<usize>().unwrap());
    }
    // A snapshot can also land between the two requests if TCP splits the pipeline.
    assert!((counts[1]..=counts[1] + 1).contains(&counts[0]));
    close(c, t).await;
}

#[tokio::test]
async fn worker_state_expires_and_registration_can_use_an_opaque_identity() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let route = RecoveryCoordinator::paired(&path, true).unwrap();
    let (mut c, t) = connect(&route);
    send(&mut c,"MULTI\nSADD processes alpha\nHSET alpha busy 1\nEXEC\nHGET alpha busy\nLPUSH alpha-signals TERM\nPEXPIRE alpha-signals 1\nPEXPIRE alpha 1").await;
    expect(
        &mut c,
        b"+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n:1\r\n:1\r\n$1\r\n1\r\n:1\r\n:1\r\n:1\r\n",
    )
    .await;
    sleep(Duration::from_millis(20)).await;
    send(&mut c, "RPOP alpha-signals\nHGET alpha busy").await;
    expect(&mut c, b"$-1\r\n$-1\r\n").await;
    close(c, t).await;
}

#[cfg(unix)]
#[test]
fn dirty_primary_rejects_a_swapped_companion_before_admission() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a");
    let b = dir.path().join("b");
    kill_child(&a, "dirty");
    kill_child(&b, "dirty");
    std::fs::rename(b.with_extension("ingress"), a.with_extension("ingress")).unwrap();
    assert!(RecoveryCoordinator::paired(&a, true).is_err());
}

#[tokio::test]
async fn process_queries_and_registrations_cannot_shadow_data() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let route = RecoveryCoordinator::paired(&path, true).unwrap();
    route
        .open_primary(&path, Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    let (mut c, t) = connect(&route);
    send(&mut c,"HSET x a 1\nMULTI\nSISMEMBER processes x\nHSET x b 2\nEXEC\nHGET x a\nSADD processes x\nDEL x\nEXISTS x").await;
    expect(&mut c,b":1\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n-EXECABORT Cannot mix worker and job keys\r\n$1\r\n1\r\n-ERR Cannot mix worker and job keys\r\n:1\r\n:0\r\n").await;
    close(c, t).await;
}

#[tokio::test]
async fn queue_hostname_and_blocking_pop_use_the_worker_owner() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let route = RecoveryCoordinator::paired(&path, true).unwrap();
    let (mut c, t) = connect(&route);
    send(&mut c,"MULTI\nSADD processes queue:123:abcdef012345\nHSET queue:123:abcdef012345 busy 1\nEXEC\nLPUSH queue:reports:work item").await;
    expect(
        &mut c,
        b"+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n:1\r\n:1\r\n:1\r\n",
    )
    .await;
    route
        .open_primary(&path, Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    send(&mut c,"HGET queue:123:abcdef012345 busy\nLLEN queue:reports:work\nBRPOP reports:work queue:q 1\nBRPOP reports:work 2").await;
    expect(
        &mut c,
        b"$1\r\n1\r\n:1\r\n-ERR Cannot mix worker and job keys\r\n",
    )
    .await;
    let (mut other, h) = connect(&route);
    send(&mut other, "LPUSH reports:work x").await;
    expect(&mut other, b":1\r\n").await;
    expect(&mut c, b"*2\r\n$12\r\nreports:work\r\n$1\r\nx\r\n").await;
    close(other, h).await;
    close(c, t).await;
}

#[tokio::test]
async fn selected_database_and_scheduler_keys_use_the_effective_owner() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    let route = RecoveryCoordinator::paired(&path, true).unwrap();
    let (mut c, t) = connect(&route);
    load_script(&mut c).await;
    route
        .open_primary(&path, Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    send(&mut c,"SELECT 1\nSADD processes alpha\nSET alpha worker\nSELECT 0\nMULTI\nSELECT 1\nSET alpha hidden\nEXEC\nSELECT 1\nGET alpha\nSREM processes alpha\nDEL alpha\nGET alpha").await;
    expect(&mut c,b"+OK\r\n:1\r\n+OK\r\n+OK\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n-EXECABORT Cannot mix worker and job keys\r\n+OK\r\n$6\r\nworker\r\n:1\r\n:1\r\n$-1\r\n").await;
    send(&mut c,"ZADD stat:test 1 x\nEVALSHA 000a4c2f82df69db1780053377a2c9b0741570e0 1 stat:test 2\nZCARD stat:test\nMULTI\nSELECT 0\nSET a 1\nSELECT 1\nSET a 2\nEXEC").await;
    expect(&mut c,b":1\r\n$1\r\nx\r\n:0\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*4\r\n+OK\r\n+OK\r\n+OK\r\n+OK\r\n").await;
    close(c, t).await;
}

#[test]
fn standalone_open_rejects_both_halves_and_the_paired_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let snapshot = dir.path().join("backup");
    {
        let route = RecoveryCoordinator::paired(&data, true).unwrap();
        let primary = route
            .open_primary(&data, Store::DEFAULT_CACHE_BYTES)
            .unwrap()
            .recover()
            .unwrap();
        let _status = primary.snapshot(&snapshot).unwrap();
    }
    for file in [&data, &data.with_extension("ingress"), &snapshot] {
        assert!(Store::open(file).is_err());
    }
    for file in [&data, &snapshot] {
        let route = RecoveryCoordinator::paired(file, true).unwrap();
        route
            .open_primary(file, Store::DEFAULT_CACHE_BYTES)
            .unwrap()
            .recover()
            .unwrap();
    }
}
