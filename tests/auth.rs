use kiqme::{
    resp::Limits,
    server::{Authentication, serve_with_auth},
    store::Store,
};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn request(client: &mut tokio::io::DuplexStream, args: &[&[u8]]) -> Vec<u8> {
    let mut frame = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        frame.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        frame.extend_from_slice(arg);
        frame.extend_from_slice(b"\r\n");
    }
    client.write_all(&frame).await.unwrap();
    let mut output = vec![0; 8192];
    let n = tokio::time::timeout(std::time::Duration::from_secs(3), client.read(&mut output))
        .await
        .unwrap()
        .unwrap();
    output.truncate(n);
    output
}

#[tokio::test]
async fn authentication_in_both_storage_modes() {
    for persistent in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let store = if persistent {
            Store::open(dir.path().join("auth.redb")).unwrap()
        } else {
            Store::default()
        };
        let auth = Arc::new(Authentication::new(
            b"default".to_vec(),
            b"s\0ecret".to_vec(),
        ));
        for (password, expected) in [
            (&b"s\0ecret"[..], &b"+OK\r\n+PONG\r\n"[..]),
            (&b"wrong"[..], &b"-WRONGPASS invalid username-password pair or user is disabled.\r\n-NOAUTH Authentication required.\r\n"[..]),
        ] {
            let (mut client, server) = tokio::io::duplex(65536);
            let task = tokio::spawn(serve_with_auth(server, Limits::default(), 3, store.clone(), auth.clone()));
            let mut pipeline = format!("*2\r\n$4\r\nAUTH\r\n${}\r\n", password.len()).into_bytes();
            pipeline.extend_from_slice(password);
            pipeline.extend_from_slice(b"\r\n*1\r\n$4\r\nPING\r\n");
            client.write_all(&pipeline).await.unwrap();
            let mut replies = vec![0; expected.len()];
            tokio::time::timeout(std::time::Duration::from_secs(3), client.read_exact(&mut replies)).await.unwrap().unwrap();
            assert_eq!(replies, expected);
            drop(client);
            task.await.unwrap().unwrap();
        }
        let (mut client, server) = tokio::io::duplex(65536);
        let task = tokio::spawn(serve_with_auth(
            server,
            Limits::default(),
            1,
            store.clone(),
            auth.clone(),
        ));
        for cmd in [
            &b"PING"[..],
            b"MULTI",
            b"EXEC",
            b"INFO",
            b"FLUSHDB",
            b"unknown",
        ] {
            assert_eq!(
                request(&mut client, &[cmd]).await,
                b"-NOAUTH Authentication required.\r\n"
            );
        }
        assert_eq!(
            request(&mut client, &[b"BRPOP", b"queue", b"0"]).await,
            b"-NOAUTH Authentication required.\r\n"
        );
        assert!(
            request(&mut client, &[b"HELLO", b"3"])
                .await
                .starts_with(b"-NOAUTH")
        );
        assert!(
            request(&mut client, &[b"AUTH", b"wrong"])
                .await
                .starts_with(b"-WRONGPASS")
        );
        assert!(
            request(
                &mut client,
                &[b"HELLO", b"3", b"AUTH", b"other", b"s\0ecret"]
            )
            .await
            .starts_with(b"-WRONGPASS")
        );
        assert_eq!(
            request(&mut client, &[b"AUTH", b"s\0ecret"]).await,
            b"+OK\r\n"
        );
        assert_eq!(request(&mut client, &[b"PING"]).await, b"+PONG\r\n");
        // Failed reauthentication retains the existing login.
        assert!(
            request(&mut client, &[b"AUTH", b"wrong"])
                .await
                .starts_with(b"-WRONGPASS")
        );
        assert_eq!(request(&mut client, &[b"PING"]).await, b"+PONG\r\n");
        drop(client);
        task.await.unwrap().unwrap();
        let (mut client, server) = tokio::io::duplex(65536);
        let task = tokio::spawn(serve_with_auth(server, Limits::default(), 2, store, auth));
        assert_eq!(
            request(&mut client, &[b"PING"]).await,
            b"-NOAUTH Authentication required.\r\n"
        );
        assert!(
            request(
                &mut client,
                &[
                    b"hello",
                    b"3",
                    b"auth",
                    b"default",
                    b"s\0ecret",
                    b"SETNAME",
                    b"worker"
                ]
            )
            .await
            .starts_with(b"%7\r\n")
        );
        assert_eq!(request(&mut client, &[b"GET", b"missing"]).await, b"_\r\n");
        drop(client);
        task.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn named_user_and_open_server() {
    for (auth, password_reply, named_reply) in [
        (Authentication::default(), &b"-ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?\r\n"[..], &b"-WRONGPASS invalid username-password pair or user is disabled.\r\n"[..]),
        (Authentication::new(b"worker".to_vec(), b"secret".to_vec()), &b"-WRONGPASS invalid username-password pair or user is disabled.\r\n"[..], &b"+OK\r\n"[..]),
    ] {
        let (mut client, server) = tokio::io::duplex(65536);
        let task = tokio::spawn(serve_with_auth(
            server,
            Limits::default(),
            1,
            Store::default(),
            Arc::new(auth),
        ));
        assert!(
            request(&mut client, &[b"AUTH"])
                .await
                .starts_with(b"-ERR wrong number")
        );
        let reply = request(&mut client, &[b"AUTH", b"secret"]).await;
        assert_eq!(reply, password_reply);
        let reply = request(&mut client, &[b"AUTH", b"worker", b"secret"]).await;
        assert_eq!(reply, named_reply);
        assert_eq!(request(&mut client, &[b"PING"]).await, b"+PONG\r\n");
        drop(client);
        task.await.unwrap().unwrap();
    }
}

#[cfg(unix)]
#[test]
fn invalid_environment_password_fails_before_starting_server() {
    use std::os::unix::ffi::OsStringExt;
    let secret = std::ffi::OsString::from_vec(b"private-password-\xff".to_vec());
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_kiqme"))
        .env("KIQME_REQUIREPASS", secret)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert_eq!(
        output.stderr,
        b"kiqme: authentication password must be valid UTF-8\n"
    );
    assert!(output.stdout.is_empty());
}

#[tokio::test]
async fn full_recovery_requires_authentication_for_workers_and_replay() {
    let mut password = [0; 32];
    getrandom::fill(&mut password).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    let route = kiqme::store::RecoveryCoordinator::paired(&path, true).unwrap();
    let (mut client, stream) = tokio::io::duplex(65536);
    let task = tokio::spawn(kiqme::server::serve_until_shutdown(
        stream,
        Limits::default(),
        1,
        route.clone(),
        Arc::new(Authentication::new("default", password)),
        Default::default(),
    ));
    for args in [
        vec![b"INFO".as_slice()],
        vec![b"MULTI"],
        vec![b"LPUSH", b"queue:q", b"no"],
        vec![b"SADD", b"processes", b"no"],
    ] {
        assert!(request(&mut client, &args).await.starts_with(b"-NOAUTH"));
    }
    assert!(
        request(
            &mut client,
            &[b"HELLO", b"3", b"AUTH", b"default", &password]
        )
        .await
        .starts_with(b"%")
    );
    let info = request(&mut client, &[b"INFO", b"persistence"]).await;
    assert!(String::from_utf8_lossy(&info).contains("loading:1\r\n"));
    assert_eq!(
        request(&mut client, &[b"BRPOP", b"queue:q", b"0.01"]).await,
        b"_\r\n"
    );
    route
        .open_primary(&path, Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    let info = request(&mut client, &[b"INFO", b"persistence"]).await;
    assert!(String::from_utf8_lossy(&info).contains("loading:0\r\n"));
    assert_eq!(
        request(&mut client, &[b"SCARD", b"processes"]).await,
        b":0\r\n"
    );
    drop(client);
    task.await.unwrap().unwrap();
}
