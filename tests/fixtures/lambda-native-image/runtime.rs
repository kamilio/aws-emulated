//! Minimal real Lambda Runtime API client packaged into an OCI image by the tests.
use std::{
    fs,
    io::{Read, Write},
    net::TcpStream,
    time::Duration,
};
fn request(address: &str, method: &str, path: &str, body: &str) -> (String, String) {
    let mut socket = TcpStream::connect(address).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(120)))
        .unwrap();
    write!(socket,"{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",body.len()).unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    (headers.into(), body.into())
}
fn main() {
    let address = std::env::var("AWS_LAMBDA_RUNTIME_API").unwrap();
    let mut count = 0;
    loop {
        let (headers, payload) =
            request(&address, "GET", "/2018-06-01/runtime/invocation/next", "");
        assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
        let id = headers
            .lines()
            .find_map(|s| {
                s.split_once(':')
                    .filter(|(k, _)| k.eq_ignore_ascii_case("lambda-runtime-aws-request-id"))
                    .map(|(_, v)| v.trim())
            })
            .unwrap();
        count += 1;
        if payload == "\"discovery\"" {
            let endpoint = std::env::var("AWS_ENDPOINT_URL_ECR").unwrap();
            assert!(endpoint.starts_with("http://10.0.2.2:"), "{endpoint}");
            let (headers, body) = request(
                endpoint.strip_prefix("http://").unwrap(),
                "GET",
                "/health",
                "",
            );
            assert!(
                headers.starts_with("HTTP/1.1 200") && body.contains("ecr"),
                "{headers} {body}"
            );
            println!("discovered-ecr-reachable");
        }

        println!("native-image-log-{count}");
        if payload == "\"timeout\"" {
            std::thread::sleep(Duration::from_secs(120));
        }
        if payload == "\"exit\"" {
            std::process::exit(23);
        }
        if payload == "\"oom\"" {
            let mut allocations = Vec::new();
            loop {
                let mut bytes = vec![0u8; 8 * 1024 * 1024];
                for n in (0..bytes.len()).step_by(4096) {
                    unsafe {
                        std::ptr::write_volatile(bytes.as_mut_ptr().add(n), 1);
                    }
                }
                allocations.push(bytes);
                std::hint::black_box(&allocations);
            }
        }
        if payload == "\"peak\"" {
            let mut bytes = vec![0u8; 80 * 1024 * 1024];
            for n in (0..bytes.len()).step_by(4096) {
                unsafe {
                    std::ptr::write_volatile(bytes.as_mut_ptr().add(n), 1);
                }
            }
            drop(bytes);
        }
        let readonly = fs::write("/outside", b"bad").is_err();
        let previous = fs::read_to_string("/tmp/count").unwrap_or_else(|_| "0".into());
        fs::write("/tmp/count", count.to_string()).unwrap();
        let cwd = std::env::current_dir().unwrap();
        let version = std::env::var("IMAGE_VERSION").unwrap();
        let greeting = std::env::var("GREETING").unwrap();
        let arg = std::env::args().nth(1).unwrap();
        let account = std::env::var("AWS_ACCESS_KEY_ID").unwrap();
        let response = format!(
            r#"{{"count":{count},"previous":{previous},"readonly":{readonly},"cwd":"{}","imageVersion":"{version}","greeting":"{greeting}","argument":"{arg}","credentials":{},"event":{payload}}}"#,
            cwd.display(),
            !account.is_empty()
        );
        let (headers, _) = request(
            &address,
            "POST",
            &format!("/2018-06-01/runtime/invocation/{id}/response"),
            &response,
        );
        assert!(headers.starts_with("HTTP/1.1 202"), "{headers}");
    }
}
