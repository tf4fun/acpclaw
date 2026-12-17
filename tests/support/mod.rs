use std::{collections::HashMap, time::Duration};

use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

pub async fn bounded<T>(f: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(15), f)
        .await
        .expect("loopback scenario timed out")
}

pub struct Http {
    listener: TcpListener,
    pub url: String,
}

pub struct Request {
    pub target: String,
    pub headers: HashMap<String, String>,
    pub body: Value,
    stream: TcpStream,
}

impl Http {
    pub async fn bind() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        Self { listener, url }
    }

    // One request per connection. Holding a Request open simulates a long poll.
    pub async fn expect(&self, target: &str) -> Request {
        let req = self.accept().await;
        assert_eq!(req.target, target);
        req
    }

    pub async fn accept(&self) -> Request {
        let mut stream = BufReader::new(self.listener.accept().await.unwrap().0);
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        let target = line
            .trim_end()
            .strip_suffix(" HTTP/1.1")
            .unwrap()
            .to_owned();
        let mut headers = HashMap::new();
        loop {
            line.clear();
            assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
        }
        let body = if let Some(size) = headers.get("content-length") {
            let mut bytes = vec![0; size.parse().unwrap()];
            stream.read_exact(&mut bytes).await.unwrap();
            serde_json::from_slice(&bytes).unwrap()
        } else {
            Value::Null
        };
        Request {
            target,
            headers,
            body,
            stream: stream.into_inner(),
        }
    }
}

impl Request {
    pub async fn reply(mut self, status: u16, body: Value) {
        let body = body.to_string();
        let response = format!(
            "HTTP/1.1 {status} Mock\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        self.stream.write_all(response.as_bytes()).await.unwrap();
    }
}
