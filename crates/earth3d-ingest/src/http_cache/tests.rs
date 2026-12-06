use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Barrier};
use std::thread;

use super::HttpCache;

const CALLERS: usize = 16;
const BODY: &[u8] = b"one body for every caller";

fn read_request(stream: &mut TcpStream) {
    let mut seen = Vec::new();
    let mut byte = [0_u8; 1];
    while !seen.ends_with(b"\r\n\r\n") {
        match stream.read(&mut byte) {
            Ok(1) => seen.push(byte[0]),
            _ => break,
        }
    }
}

/// Answers `CALLERS` requests only once every one of them has arrived, so all callers miss
/// the cache together and store the body at the same moment.
fn serve_all_at_once(listener: TcpListener) {
    let mut waiting = Vec::new();
    for stream in listener.incoming().take(CALLERS) {
        let mut stream = stream.expect("connection");
        read_request(&mut stream);
        waiting.push(stream);
    }
    let answers: Vec<_> = waiting
        .into_iter()
        .map(|mut stream| {
            thread::spawn(move || {
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    BODY.len()
                );
                stream.write_all(head.as_bytes()).expect("head");
                stream.write_all(BODY).expect("body");
            })
        })
        .collect();
    for answer in answers {
        answer.join().expect("answer");
    }
}

#[test]
fn callers_missing_on_one_url_together_all_get_the_body() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let url = format!("http://{}/tile.bin", listener.local_addr().expect("addr"));
    let server = thread::spawn(move || serve_all_at_once(listener));

    let dir = std::env::temp_dir().join(format!("earth3d_http_cache_{}", std::process::id()));
    std::fs::remove_dir_all(&dir).ok();
    let cache = HttpCache::new(&dir).expect("cache");
    let start = Arc::new(Barrier::new(CALLERS));
    let callers: Vec<_> = (0..CALLERS)
        .map(|_| {
            let (cache, url, start) = (cache.clone(), url.clone(), Arc::clone(&start));
            thread::spawn(move || {
                start.wait();
                cache.get_bytes(&url)
            })
        })
        .collect();
    for caller in callers {
        let bytes = caller
            .join()
            .expect("caller")
            .expect("every caller is served");
        assert_eq!(bytes, BODY);
    }
    server.join().expect("server");

    let left: Vec<_> = std::fs::read_dir(dir.join("http"))
        .expect("cache dir")
        .filter_map(Result::ok)
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(left.len(), 1, "{left:?}");
    assert!(left[0].ends_with(".bin"), "{left:?}");
    assert_eq!(cache.get_bytes(&url).expect("cached"), BODY);
    std::fs::remove_dir_all(&dir).ok();
}
