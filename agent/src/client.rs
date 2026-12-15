//! One OpenAI-compatible request per budget slot. Never retry billable requests.
use crate::config::Endpoint;
use reqwest::{
    blocking::Client,
    header::{AUTHORIZATION, HeaderValue},
    redirect, retry,
};
use serde_json::{Value, json};
use std::time::Duration;

const CONNECT_TIMEOUT: u64 = 15;
const REQUEST_TIMEOUT: u64 = 300;

pub(crate) struct Reply {
    pub source: String,
    pub usage: Value,
}

pub(crate) trait ModelClient: Sync {
    fn name(&self) -> &str {
        "model"
    }
    fn complete(&self, messages: &Value) -> Result<Reply, String>;
}

pub(crate) struct Chat<'a> {
    client: Client,
    endpoint: &'a Endpoint,
    authorization: Option<HeaderValue>,
}

pub(crate) fn client() -> Result<Client, String> {
    Client::builder()
        .connect_timeout(Duration::from_secs(CONNECT_TIMEOUT))
        .redirect(redirect::Policy::none())
        .retry(retry::never())
        .build()
        .map_err(|e| format!("无法初始化模型客户端: {e}"))
}

impl<'a> Chat<'a> {
    pub fn new(client: &Client, endpoint: &'a Endpoint) -> Result<Option<Self>, String> {
        let authorization = if let Some(token) = &endpoint.api_key {
            let token = token.trim();
            if token.is_empty() || token == "your-api-key" {
                return Ok(None);
            }
            let mut header = HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| "api_key 格式无效")?;
            header.set_sensitive(true);
            Some(header)
        } else {
            None
        };
        Ok(Some(Self {
            client: client.clone(),
            endpoint,
            authorization,
        }))
    }

    fn timeout_secs(&self) -> u64 {
        self.endpoint
            .model
            .model_kwargs
            .timeout
            .unwrap_or(REQUEST_TIMEOUT)
    }

    fn request(&self, messages: &Value) -> reqwest::blocking::RequestBuilder {
        let model = &self.endpoint.model;
        let opts = &model.model_kwargs;
        let mut body = json!({
            "model": model.model_name,
            "messages": messages,
            "reasoning_effort": opts.reasoning_effort,
            "temperature": opts.temperature,
            "service_tier": opts.service_tier
        });
        body.as_object_mut().unwrap().retain(|_, v| !v.is_null());
        let url = format!("{}/chat/completions", opts.api_base.trim_end_matches('/'));
        let mut request = self
            .client
            .post(url)
            .timeout(Duration::from_secs(self.timeout_secs()))
            .json(&body);
        if let Some(auth) = &self.authorization {
            request = request.header(AUTHORIZATION, auth.clone());
        }
        request
    }
}

impl ModelClient for Chat<'_> {
    fn name(&self) -> &str {
        &self.endpoint.model.model_name
    }
    fn complete(&self, messages: &Value) -> Result<Reply, String> {
        let model = &self.endpoint.model;
        let opts = &model.model_kwargs;
        let timeout = self.timeout_secs();
        let request = self.request(messages);
        tracing::debug!(target: "covnnl::call", model = self.name(), timeout_s = timeout,
            auth = self.authorization.is_some(), reasoning_effort = opts.reasoning_effort.as_deref(),
            temperature = opts.temperature, service_tier = opts.service_tier.as_deref(),
            "发送 Chat Completions 请求");
        let describe = |e: reqwest::Error| match (e.is_timeout(), e.is_connect()) {
            (true, true) => format!(
                "连接超时（{} 秒），请检查 api_base、网络和代理",
                CONNECT_TIMEOUT.min(timeout)
            ),
            (true, false) => format!(
                "模型请求超时（{timeout} 秒），请检查服务负载或调大 model.model_kwargs.timeout"
            ),
            (false, true) => "模型服务连接失败，请检查 api_base、DNS、代理和 TLS 证书".into(),
            (false, false) => e.without_url().to_string(),
        };
        let response = request.send().map_err(describe)?;
        if !response.status().is_success() {
            return Err(format!("HTTP {}", response.status()));
        }
        let bytes = response.bytes().map_err(describe)?;
        let response: Value =
            serde_json::from_slice(&bytes).map_err(|_| "模型响应不是有效的 JSON")?;
        let source = response["choices"][0]["message"]["content"]
            .as_str()
            .ok_or("模型响应缺少 choices[0].message.content")?;
        let usage = &response["usage"];
        Ok(Reply {
            source: source.to_owned(),
            usage: json!({
                "model": model.model_name,
                "returned_model": response["model"],
                "requested_service_tier": opts.service_tier,
                "returned_service_tier": response["service_tier"],
                "input_tokens": usage["prompt_tokens"],
                "output_tokens": usage["completion_tokens"],
                "cost_usd": usage["cost_usd"]
            }),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Config;
    use std::{
        fs,
        io::{BufRead, BufReader, Read, Write},
        net::TcpListener,
        thread,
    };

    #[test]
    fn omitted_empty_and_invalid_keys_are_distinct() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("model.yaml");
        let client = Client::builder().no_proxy().build().unwrap();
        let load = |key: &str| {
            let model = "model_name: test\n  model_kwargs: {api_base: 'http://127.0.0.1/v1'}";
            fs::write(&path, format!("{key}\nmodel:\n  {model}")).unwrap();
            Config::load(&path, None).unwrap()
        };
        let local = load("");
        let chat = Chat::new(&client, &local.endpoints[&path])
            .unwrap()
            .unwrap();
        assert!(chat.authorization.is_none());
        for key in ["api_key:", "api_key: '   '", "api_key: null"] {
            let empty = load(key);
            assert!(
                Chat::new(&client, &empty.endpoints[&path])
                    .unwrap()
                    .is_none()
            );
        }
        let invalid = load(r#"api_key: "private\nvalue""#);
        assert!(
            matches!(Chat::new(&client, &invalid.endpoints[&path]), Err(e) if !e.contains("private"))
        );
    }

    #[test]
    fn stalled_response_identifies_timeout_without_credentials_or_url() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("model.yaml");
        fs::write(&path,format!(
            "api_key: test-secret\nmodel:\n  model_name: test\n  model_kwargs:\n    api_base: http://{addr}/private\n    timeout: 1"
        )).unwrap();
        let config = Config::load(&path, None).unwrap();
        let http = Client::builder().no_proxy().build().unwrap();
        let chat = Chat::new(&http, &config.endpoints[&path]).unwrap().unwrap();
        // The listening socket accepts TCP connections but never sends HTTP headers.
        let Err(error) = chat.complete(&json!([])) else {
            panic!("expected a timeout")
        };
        assert!(error.contains("超时") && error.contains("1 秒"), "{error}");
        assert!(!error.contains("private") && !error.contains("test-secret"));
    }

    #[test]
    fn http_request_and_usage_are_separate_from_credentials() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("model.yaml");
        fs::write(
            &path,
            format!(
                "api_key: 'test-key'
model:
  model_name: openai/test
  model_kwargs:
    api_base: 'http://{addr}/v1/'
    service_tier: standard
    reasoning_effort: low
    temperature: 0
    timeout: 5"
            ),
        )
        .unwrap();
        let config = Config::load(&path, None).unwrap();
        let chat = Chat::new(
            &Client::builder().no_proxy().build().unwrap(),
            &config.endpoints[&path],
        )
        .unwrap()
        .unwrap();
        assert!(chat.authorization.as_ref().unwrap().is_sensitive());
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(&stream);
            let mut lines = reader.by_ref().lines().map(Result::unwrap);
            assert_eq!(lines.next().unwrap(), "POST /v1/chat/completions HTTP/1.1");
            let headers = lines
                .take_while(|l| !l.is_empty())
                .collect::<Vec<_>>()
                .join("\n")
                .to_lowercase();
            assert!(headers.contains("authorization: bearer test-key"));
            let len = headers
                .split("content-length: ")
                .nth(1)
                .unwrap()
                .lines()
                .next()
                .unwrap()
                .parse()
                .unwrap();
            let mut body = vec![0; len];
            reader.read_exact(&mut body).unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                json!({"model":"test","messages":[],"temperature":0.0,"service_tier":"standard","reasoning_effort":"low"})
            );
            let body = r#"{"choices":[{"message":{"content":"{}"}}],"usage":{"prompt_tokens":7}}"#;
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        });
        let reply = chat.complete(&json!([])).unwrap();
        server.join().unwrap();
        assert_eq!(reply.source, "{}");
        assert_eq!(reply.usage["input_tokens"], 7);
        assert!(!reply.usage.to_string().contains("test-key"));
    }
}
