use std::env;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Clone)]
struct BenchArgs {
    addr: String,
    host_header: String,
    path: String,
    body: Arc<Vec<u8>>,
    concurrency: usize,
    requests: usize,
    warmup: usize,
    label: String,
}

fn arg_val(args: &[String], flag: &str) -> Option<String> {
    args.windows(2).find(|w| w[0] == flag).map(|w| w[1].clone())
}

fn parse_args() -> BenchArgs {
    let args: Vec<String> = env::args().skip(1).collect();
    let addr = arg_val(&args, "--addr").expect("--addr required (e.g. 127.0.0.1:18080)");
    let host_header = arg_val(&args, "--host").unwrap_or_else(|| addr.clone());
    let path = arg_val(&args, "--path").expect("--path required (e.g. /v1/features/online)");
    let body_file = arg_val(&args, "--body-file");
    let body_str = arg_val(&args, "--body");
    let body = match (body_file, body_str) {
        (Some(p), _) => std::fs::read(p).expect("read --body-file"),
        (None, Some(s)) => s.into_bytes(),
        _ => panic!("--body or --body-file required"),
    };
    let concurrency: usize = arg_val(&args, "--concurrency")
        .unwrap_or_else(|| "1".into())
        .parse()
        .expect("invalid --concurrency");
    let requests: usize = arg_val(&args, "--requests")
        .unwrap_or_else(|| "1000".into())
        .parse()
        .expect("invalid --requests");
    let warmup: usize = arg_val(&args, "--warmup")
        .unwrap_or_else(|| "50".into())
        .parse()
        .expect("invalid --warmup");
    let label = arg_val(&args, "--label").unwrap_or_else(|| path.clone());

    BenchArgs {
        addr,
        host_header,
        path,
        body: Arc::new(body),
        concurrency: concurrency.max(1),
        requests: requests.max(1),
        warmup,
        label,
    }
}

fn build_http_request(host: &str, path: &str, body: &[u8]) -> Vec<u8> {
    let mut req = Vec::with_capacity(160 + body.len());
    req.extend_from_slice(
        format!(
            "POST {path} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
            body.len()
        )
        .as_bytes(),
    );
    req.extend_from_slice(body);
    req
}

/// Minimal HTTP/1.1 response reader supporting Content-Length and chunked transfer encoding.
async fn read_http_response(
    stream: &mut TcpStream,
    buf: &mut Vec<u8>,
    tmp: &mut [u8],
) -> Result<(u16, bool), String> {
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        let n = stream.read(tmp).await.map_err(|e| e.to_string())?;
        if n == 0 {
            return Err("EOF before response headers".into());
        }
        buf.extend_from_slice(&tmp[..n]);
    };

    let headers = std::str::from_utf8(&buf[..header_end]).map_err(|e| e.to_string())?;
    let mut lines = headers.split("\r\n");
    let status_line = lines.next().unwrap_or("");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| format!("bad status line: {status_line}"))?;

    let mut content_length: Option<usize> = None;
    let mut chunked = false;
    let mut conn_close = false;
    for line in lines {
        let lower = line.to_ascii_lowercase();
        if let Some(val) = lower.strip_prefix("content-length:") {
            content_length = val.trim().parse().ok();
        } else if lower.starts_with("transfer-encoding:") && lower.contains("chunked") {
            chunked = true;
        } else if lower.starts_with("connection:") && lower.contains("close") {
            conn_close = true;
        }
    }

    let consumed = if let Some(len) = content_length {
        while buf.len() < header_end + len {
            let n = stream.read(tmp).await.map_err(|e| e.to_string())?;
            if n == 0 {
                return Err("EOF before Content-Length body".into());
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        header_end + len
    } else if chunked {
        let mut cursor = header_end;
        loop {
            let line_end = loop {
                if let Some(pos) = buf[cursor..].windows(2).position(|w| w == b"\r\n") {
                    break cursor + pos;
                }
                let n = stream.read(tmp).await.map_err(|e| e.to_string())?;
                if n == 0 {
                    return Err("EOF in chunk size".into());
                }
                buf.extend_from_slice(&tmp[..n]);
            };
            let size_str = std::str::from_utf8(&buf[cursor..line_end])
                .map_err(|e| e.to_string())?
                .split(';')
                .next()
                .unwrap_or("")
                .trim();
            let chunk_size = usize::from_str_radix(size_str, 16)
                .map_err(|_| format!("invalid chunk size: {size_str}"))?;
            cursor = line_end + 2;
            if chunk_size == 0 {
                while buf.len() < cursor + 2 {
                    let n = stream.read(tmp).await.map_err(|e| e.to_string())?;
                    if n == 0 {
                        return Err("EOF in trailing CRLF".into());
                    }
                    buf.extend_from_slice(&tmp[..n]);
                }
                cursor += 2;
                break;
            }
            while buf.len() < cursor + chunk_size + 2 {
                let n = stream.read(tmp).await.map_err(|e| e.to_string())?;
                if n == 0 {
                    return Err("EOF in chunk body".into());
                }
                buf.extend_from_slice(&tmp[..n]);
            }
            cursor += chunk_size + 2;
        }
        cursor
    } else {
        header_end
    };

    buf.drain(..consumed);
    Ok((status, conn_close))
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

#[tokio::main]
async fn main() {
    let args = parse_args();
    let req_bytes = Arc::new(build_http_request(
        &args.host_header,
        &args.path,
        &args.body,
    ));

    // Warmup sequentially on a single connection.
    if args.warmup > 0 {
        let mut stream = TcpStream::connect(&args.addr)
            .await
            .expect("connect warmup");
        let _ = stream.set_nodelay(true);
        let mut buf = Vec::with_capacity(8192);
        let mut tmp = [0u8; 8192];
        for _ in 0..args.warmup {
            stream.write_all(&req_bytes).await.expect("write warmup");
            let (status, close) = read_http_response(&mut stream, &mut buf, &mut tmp)
                .await
                .expect("read warmup");
            assert!(status == 200, "warmup status={status}");
            if close {
                stream = TcpStream::connect(&args.addr).await.expect("reconnect");
                let _ = stream.set_nodelay(true);
                buf.clear();
            }
        }
    }

    let counter = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::with_capacity(args.concurrency);
    let start = Instant::now();

    for _ in 0..args.concurrency {
        let addr = args.addr.clone();
        let req = req_bytes.clone();
        let counter = counter.clone();
        let total = args.requests;
        handles.push(tokio::spawn(async move {
            let mut stream = TcpStream::connect(&addr).await.expect("connect");
            let _ = stream.set_nodelay(true);
            let mut buf = Vec::with_capacity(8192);
            let mut tmp = [0u8; 8192];
            let mut lats = Vec::new();
            let mut errors = 0usize;

            loop {
                let idx = counter.fetch_add(1, Ordering::Relaxed);
                if idx >= total {
                    break;
                }
                let t0 = Instant::now();
                if stream.write_all(&req).await.is_err() {
                    errors += 1;
                    stream = TcpStream::connect(&addr).await.expect("reconnect write");
                    let _ = stream.set_nodelay(true);
                    buf.clear();
                    continue;
                }
                match read_http_response(&mut stream, &mut buf, &mut tmp).await {
                    Ok((200, close)) => {
                        lats.push(t0.elapsed());
                        if close {
                            stream = TcpStream::connect(&addr).await.expect("reconnect close");
                            let _ = stream.set_nodelay(true);
                            buf.clear();
                        }
                    }
                    Ok((st, _)) => {
                        eprintln!("non-200 status={st}");
                        errors += 1;
                    }
                    Err(e) => {
                        eprintln!("http err: {e}");
                        errors += 1;
                        stream = TcpStream::connect(&addr).await.expect("reconnect err");
                        let _ = stream.set_nodelay(true);
                        buf.clear();
                    }
                }
            }
            (lats, errors)
        }));
    }

    let mut all_lats: Vec<Duration> = Vec::with_capacity(args.requests);
    let mut total_errors = 0usize;
    for h in handles {
        let (lats, errs) = h.await.expect("worker join");
        all_lats.extend(lats);
        total_errors += errs;
    }
    let elapsed = start.elapsed();

    let mut ms: Vec<f64> = all_lats.iter().map(|d| d.as_secs_f64() * 1000.0).collect();
    ms.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let qps = all_lats.len() as f64 / elapsed.as_secs_f64();

    println!(
        "{{\"label\":\"{}\",\"concurrency\":{},\"ok\":{},\"errors\":{},\"elapsed_ms\":{:.2},\"qps\":{:.1},\"p50_ms\":{:.3},\"p95_ms\":{:.3},\"p99_ms\":{:.3}}}",
        args.label,
        args.concurrency,
        all_lats.len(),
        total_errors,
        elapsed.as_secs_f64() * 1000.0,
        qps,
        percentile(&ms, 0.50),
        percentile(&ms, 0.95),
        percentile(&ms, 0.99),
    );
    if total_errors > 0 {
        std::process::exit(1);
    }
}
