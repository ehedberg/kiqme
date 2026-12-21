//! Actual CLI connection admission, including releasing a slot on disconnect.
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{Shutdown, TcpStream},
    process::{Child, Command, Stdio},
    time::Duration,
};

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
#[ignore = "requires loopback TCP sockets"]
fn connection_limit_waits_and_releases_on_disconnect() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_kiqme"))
            .env("KIQME_LOG_FILTER", "info")
            .args([
                "--log-format",
                "json",
                "--bind",
                "127.0.0.1:0",
                "--max-connections",
                "1",
                "--cache-bytes",
                "1048576",
                "--max-frame",
                "4096",
                "--data",
            ])
            .arg(dir.path().join("limits.redb"))
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let addr = BufReader::new(server.0.stderr.take().unwrap())
        .lines()
        .find_map(|line| {
            let event: serde_json::Value = serde_json::from_str(&line.unwrap()).unwrap();
            (event["fields"]["event"] == "listening")
                .then(|| event["fields"]["address"].as_str().unwrap().to_owned())
        })
        .expect("server never became ready");
    let mut first = TcpStream::connect(&addr).unwrap();
    first
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let ping = b"*1\r\n$4\r\nPING\r\n";
    first.write_all(ping).unwrap();
    let mut pong = [0; 7];
    first.read_exact(&mut pong).unwrap();
    assert_eq!(&pong, b"+PONG\r\n");
    let mut second = TcpStream::connect(&addr).unwrap();
    second
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    second.write_all(ping).unwrap();
    let error = second.read_exact(&mut pong).unwrap_err();
    assert!(matches!(
        error.kind(),
        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
    ));
    first.shutdown(Shutdown::Both).unwrap();
    second
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    second.read_exact(&mut pong).unwrap();
    assert_eq!(&pong, b"+PONG\r\n");
}

#[cfg(unix)]
mod shutdown {
    use super::*;

    fn start(dir: &std::path::Path, seconds: &str) -> (Server, String) {
        let mut server = Server(
            Command::new(env!("CARGO_BIN_EXE_kiqme"))
                .env("KIQME_LOG_FILTER", "info")
                .env_remove("KIQME_REQUIREPASS")
                .args([
                    "--bind",
                    "127.0.0.1:0",
                    "--metrics-bind",
                    "127.0.0.1:0",
                    "--max-connections",
                    "2",
                    "--log-format",
                    "json",
                    "--shutdown-timeout",
                    seconds,
                    "--data",
                ])
                .arg(dir.join("live.redb"))
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let address = BufReader::new(server.0.stderr.as_mut().unwrap())
            .lines()
            .find_map(|line| {
                let event: serde_json::Value = serde_json::from_str(&line.unwrap()).unwrap();
                (event["fields"]["event"] == "listening")
                    .then(|| event["fields"]["address"].as_str().unwrap().to_owned())
            })
            .unwrap();
        (server, address)
    }

    fn stop(server: &mut Server, signal: &str) -> std::process::ExitStatus {
        assert!(
            Command::new("kill")
                .args([signal, &server.0.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
        let start = std::time::Instant::now();
        loop {
            if let Some(status) = server.0.try_wait().unwrap() {
                return status;
            }
            assert!(start.elapsed() < Duration::from_secs(8));
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn connect(address: &str) -> TcpStream {
        let stream = TcpStream::connect(address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream
    }

    #[test]
    #[ignore = "requires loopback TCP sockets"]
    fn signals_release_blocked_pop_and_idle_transaction_at_capacity() {
        for signal in ["-TERM", "-INT"] {
            let dir = tempfile::tempdir().unwrap();
            let (mut server, address) = start(dir.path(), "5");
            let mut blocked = connect(&address);
            blocked
                .write_all(b"*1\r\n$4\r\nPING\r\n*3\r\n$5\r\nBRPOP\r\n$1\r\nq\r\n$1\r\n0\r\n")
                .unwrap();
            let mut pong = [0; 7];
            blocked.read_exact(&mut pong).unwrap();
            assert_eq!(&pong, b"+PONG\r\n");
            let mut idle = connect(&address);
            idle.write_all(b"*1\r\n$5\r\nMULTI\r\n*2\r\n$4\r\nINCR\r\n$1\r\nx\r\n")
                .unwrap();
            let mut reply = [0; 14];
            idle.read_exact(&mut reply).unwrap();
            assert_eq!(&reply, b"+OK\r\n+QUEUED\r\n");
            assert!(stop(&mut server, signal).success());
            assert_eq!(blocked.read(&mut pong).unwrap(), 0);
            assert_eq!(idle.read(&mut pong).unwrap(), 0);
            let mut logs = String::new();
            server
                .0
                .stderr
                .take()
                .unwrap()
                .read_to_string(&mut logs)
                .unwrap();
            assert!(logs.contains("shutdown_complete"));
            kiqme::store::Store::open(dir.path().join("live.redb")).unwrap();
        }
    }

    #[test]
    #[ignore = "requires loopback TCP sockets"]
    fn shutdown_deadline_bounds_a_stalled_reply() {
        let dir = tempfile::tempdir().unwrap();
        let (mut server, address) = start(dir.path(), "1");
        let mut client = connect(&address);
        // Leave a reply larger than the TCP buffers unread.
        client
            .write_all(b"*2\r\n$4\r\nECHO\r\n$8388608\r\n")
            .unwrap();
        client.write_all(&vec![b'x'; 8388608]).unwrap();
        client.write_all(b"\r\n").unwrap();
        let mut prefix = [0; 10];
        client.read_exact(&mut prefix).unwrap();
        assert_eq!(&prefix, b"$8388608\r\n");
        let start = std::time::Instant::now();
        assert_eq!(stop(&mut server, "-TERM").code(), Some(1));
        assert!(start.elapsed() >= Duration::from_secs(1));
    }
}
