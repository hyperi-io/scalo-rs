// Project:   scalo
// File:      src/response_body.rs
// Purpose:   Read an HTTP response body under a byte cap
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A peer's response body read under a cap, so a broken or hostile server
//! can't make a client buffer more than the caller expects.

/// Why a capped body read stopped.
#[derive(Debug, thiserror::Error)]
pub enum CappedReadError {
    /// The body declared or ran past the cap.
    #[error("response body over {limit} bytes")]
    TooLarge {
        /// The cap, in bytes.
        limit: usize,
    },
    /// The body could not be read.
    #[error("cannot read response body: {0}")]
    Read(reqwest::Error),
}

/// `response`'s body, refused once it declares or reads more than `limit`
/// bytes.
///
/// # Errors
///
/// [`CappedReadError::TooLarge`] past `limit`, and [`CappedReadError::Read`] when the
/// connection fails mid-body.
pub async fn read_capped(
    mut response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, CappedReadError> {
    let too_large = CappedReadError::TooLarge { limit };
    let declared = response.content_length().unwrap_or(0);
    if declared > limit as u64 {
        return Err(too_large);
    }
    let mut body = Vec::with_capacity(usize::try_from(declared).unwrap_or(0));
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| CappedReadError::Read(e.without_url()))?
    {
        if body.len() + chunk.len() > limit {
            return Err(too_large);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::assert_matches;

    /// A listener answering one request with `reply`, written as is.
    fn serve_once(reply: &'static str) -> std::net::SocketAddr {
        use std::io::{Read as _, Write as _};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut request = [0u8; 4096];
                let _ = stream.read(&mut request);
                let _ = stream.write_all(reply.as_bytes());
            }
        });
        addr
    }

    /// A body is read whole under the cap, decoded when chunked, and refused
    /// past it whether its length is declared or only read.
    #[tokio::test]
    async fn read_capped_cases() {
        const LENGTH: &str =
            "HTTP/1.1 200 OK\r\ncontent-length: 5\r\nconnection: close\r\n\r\nhello";
        const CHUNKED: &str = "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n3\r\nhel\r\n2\r\nlo\r\n0\r\n\r\n";
        let cases: [(&str, &'static str, usize, Option<&[u8]>); 4] = [
            ("declared, under the cap", LENGTH, 5, Some(b"hello")),
            ("declared, over the cap", LENGTH, 4, None),
            ("chunked, under the cap", CHUNKED, 5, Some(b"hello")),
            ("chunked, over the cap", CHUNKED, 4, None),
        ];
        for (name, reply, limit, want) in cases {
            let addr = serve_once(reply);
            let response = reqwest::get(format!("http://{addr}/")).await.unwrap();
            let got = read_capped(response, limit).await;
            match want {
                Some(body) => assert_eq!(got.unwrap(), body, "{name}"),
                None => {
                    assert_matches!(
                        got,
                        Err(CappedReadError::TooLarge { limit: l }) if l == limit,
                        "{name}"
                    );
                }
            }
        }
    }
}
