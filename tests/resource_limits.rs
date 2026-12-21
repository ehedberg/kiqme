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
            .env("RUST_LOG", "info")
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
