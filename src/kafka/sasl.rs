use super::{iam, invalid};
use bytes::{Bytes, BytesMut};
use kafka_protocol::{
    messages::{
        ApiKey, RequestHeader, ResponseHeader, SaslAuthenticateRequest, SaslAuthenticateResponse,
        SaslHandshakeRequest, SaslHandshakeResponse,
    },
    protocol::{Decodable, Encodable},
};
use std::{io, time::Duration};
use tokio::time::Instant;

pub struct Authentication {
    iam: iam::Iam,
    mechanism: Option<String>,
    legacy: bool,
    session: Option<iam::Session>,
    deadline: Instant,
}

pub enum Frame {
    Forward,
    Reply(Bytes),
    Reject(Bytes),
}

impl Authentication {
    pub fn new(iam: iam::Iam) -> Self {
        Self {
            iam,
            mechanism: None,
            legacy: false,
            session: None,
            deadline: Instant::now() + Duration::from_secs(10),
        }
    }

    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    pub async fn handle(&mut self, frame: &Bytes) -> io::Result<Frame> {
        if Instant::now() >= self.deadline {
            return Err(iam::denied());
        }
        if self.legacy && self.mechanism.is_some() {
            let (_, response) = self.authenticate(frame).await?;
            return Ok(Frame::Reply(response));
        }
        if frame.len() < 4 {
            return Err(invalid("Invalid Kafka frame"));
        }
        let key = i16::from_be_bytes([frame[0], frame[1]]);
        let version = i16::from_be_bytes([frame[2], frame[3]]);
        if key == ApiKey::SaslHandshake as i16 {
            if !(0..=1).contains(&version) {
                return Err(invalid("Unsupported SASL handshake version"));
            }
            let mut body = frame.clone();
            let header = RequestHeader::decode(
                &mut body,
                ApiKey::SaslHandshake.request_header_version(version),
            )
            .map_err(|_| iam::denied())?;
            let request =
                SaslHandshakeRequest::decode(&mut body, version).map_err(|_| iam::denied())?;
            if !body.is_empty() {
                return Err(iam::denied());
            }
            let error = if self.mechanism.is_some() {
                34
            } else if !matches!(request.mechanism.as_str(), "OAUTHBEARER" | "AWS_MSK_IAM") {
                33
            } else {
                0
            };
            let response = SaslHandshakeResponse::default()
                .with_error_code(error)
                .with_mechanisms(vec!["OAUTHBEARER".into(), "AWS_MSK_IAM".into()]);
            let bytes = reply(&header, ApiKey::SaslHandshake, &response)?;
            if error != 0 {
                return Ok(Frame::Reject(bytes));
            }
            self.mechanism = Some(request.mechanism.to_string());
            self.legacy = version == 0;
            self.deadline = self.deadline.min(Instant::now() + Duration::from_secs(10));
            return Ok(Frame::Reply(bytes));
        }
        if key == ApiKey::SaslAuthenticate as i16 {
            if !(0..=2).contains(&version) {
                return Err(invalid("Unsupported SASL authentication version"));
            }
            let mut body = frame.clone();
            let header = RequestHeader::decode(
                &mut body,
                ApiKey::SaslAuthenticate.request_header_version(version),
            )
            .map_err(|_| iam::denied())?;
            let request =
                SaslAuthenticateRequest::decode(&mut body, version).map_err(|_| iam::denied())?;
            if !body.is_empty() {
                return Err(iam::denied());
            }
            let error = if self.mechanism.is_none() { 34 } else { 58 };
            let result = self.authenticate(&request.auth_bytes).await;
            let response = match &result {
                Ok((lifetime, bytes)) => SaslAuthenticateResponse::default()
                    .with_auth_bytes(bytes.clone())
                    .with_session_lifetime_ms(*lifetime),
                Err(_) => SaslAuthenticateResponse::default()
                    .with_error_code(error)
                    .with_error_message(Some("MSK IAM authentication failed".into())),
            };
            let bytes = reply(&header, ApiKey::SaslAuthenticate, &response)?;
            return Ok(if result.is_ok() {
                Frame::Reply(bytes)
            } else {
                Frame::Reject(bytes)
            });
        }
        if self.mechanism.is_some() || (self.session.is_none() && key != ApiKey::ApiVersions as i16)
        {
            return Err(iam::denied());
        }
        Ok(Frame::Forward)
    }

    async fn authenticate(&mut self, payload: &[u8]) -> io::Result<(i64, Bytes)> {
        let mechanism = self.mechanism.as_deref().ok_or_else(iam::denied)?;
        let session = self.iam.authenticate(mechanism, payload).await?;
        if self
            .session
            .as_ref()
            .is_some_and(|previous| previous.principal != session.principal)
        {
            return Err(iam::denied());
        }
        let response = if mechanism == "AWS_MSK_IAM" {
            Bytes::from(serde_json::json!({"version":"2020_10_22","request-id":uuid::Uuid::new_v4().to_string()}).to_string())
        } else {
            Bytes::new()
        };
        let lifetime = session
            .deadline
            .saturating_duration_since(Instant::now())
            .as_millis() as i64;
        self.deadline = session.deadline;
        self.session = Some(session);
        self.mechanism = None;
        self.legacy = false;
        Ok((lifetime, response))
    }
}

fn reply(header: &RequestHeader, key: ApiKey, body: &impl Encodable) -> io::Result<Bytes> {
    let mut bytes = BytesMut::new();
    ResponseHeader::default()
        .with_correlation_id(header.correlation_id)
        .encode(
            &mut bytes,
            key.response_header_version(header.request_api_version),
        )
        .map_err(|e| invalid(e.to_string()))?;
    body.encode(&mut bytes, header.request_api_version)
        .map_err(|e| invalid(e.to_string()))?;
    Ok(bytes.freeze())
}
