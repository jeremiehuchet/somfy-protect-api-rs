use anyhow::anyhow;
use anyhow::Error;
use anyhow::Result;

use crate::auth::{describe_token_error, SomfyAuthMiddleware, SomfyAuthMiddlewareBuilder};
use futures_util::lock::Mutex;
use futures_util::stream::SplitSink;
use futures_util::SinkExt;
use futures_util::Stream;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use log::debug;
use log::info;
use log::trace;
use log::warn;
use serde_derive::Deserialize;
use serde_derive::Serialize;

use std::sync::Arc;
use tokio::net::TcpStream;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as TungsteniteMessage;
use tokio_tungstenite::MaybeTlsStream;
use tokio_tungstenite::WebSocketStream;

const WEBSOCKET_BASE_URL: &str = "wss://websocket.myfox.io/events/websocket";
const KEEPALIVE_INTERVAL_SECONDS: u64 = 45;

/// Builds a [`SomfyWebsocketClient`]. Like `SomfyProtectClientBuilder`, it takes the OAuth2
/// client and user credentials: the WebSocket client logs in on its own.
#[derive(Default)]
pub struct SomfyWebsocketClientBuilder {
    url: Option<String>,
    auth_base_url: Option<String>,
    client_credentials: Option<(String, String)>,
    user_credentials: Option<(String, String)>,
}

impl SomfyWebsocketClientBuilder {
    pub fn with_url<S: Into<String>>(mut self, url: S) -> Self {
        self.url = Some(url.into());
        self
    }

    pub fn with_auth_base_url<S: Into<String>>(mut self, base_url: S) -> Self {
        self.auth_base_url = Some(base_url.into());
        self
    }

    pub fn with_client_credentials<S: Into<String>>(
        mut self,
        client_id: S,
        client_secret: S,
    ) -> Self {
        self.client_credentials = Some((client_id.into(), client_secret.into()));
        self
    }

    pub fn with_user_credentials<S: Into<String>>(mut self, username: S, password: S) -> Self {
        self.user_credentials = Some((username.into(), password.into()));
        self
    }

    pub fn build(&self) -> SomfyWebsocketClient {
        let (client_id, client_secret) = self.client_credentials.clone().expect(
            "ClientId and ClientSecret are required to authenticate with Somfy Protect API",
        );
        let (username, password) = self
            .user_credentials
            .clone()
            .expect("Username and password is required to authenticate with Somfy Protect API");
        let mut auth = SomfyAuthMiddlewareBuilder::default()
            .with_client_credentials(client_id, client_secret)
            .with_user_credentials(username, password);
        if let Some(auth_base_url) = &self.auth_base_url {
            auth = auth.with_base_url(auth_base_url.clone());
        }
        SomfyWebsocketClient {
            url: self
                .url
                .clone()
                .unwrap_or_else(|| WEBSOCKET_BASE_URL.to_string()),
            auth: auth.build(),
        }
    }
}

/// Subscribes to the Somfy Protect real-time events. It keeps its own access token,
/// separate from the one of `SomfyProtectClient`.
#[derive(Clone)]
pub struct SomfyWebsocketClient {
    url: String,
    auth: SomfyAuthMiddleware,
}

impl SomfyWebsocketClient {
    /// Opens a WebSocket connection, logging in or refreshing the access token first when
    /// needed. Events come on the returned stream; the connection sends the acks and the
    /// keepalive pings, so keep it as long as the stream.
    pub async fn connect(
        &self,
    ) -> Result<(
        SomfyWebsocketConnection,
        impl Stream<Item = Result<EventMessage>>,
    )> {
        let token = self.auth.access_token().await.map_err(|error| {
            anyhow!(
                "Somfy Protect login failed: {}",
                describe_token_error(&error)
            )
        })?;
        info!("Connecting to {}", self.url);
        let url = url::Url::parse_with_params(&self.url, &[("token", token.secret())])?;
        let (ws_stream, _initial_message) = connect_async(url.as_str()).await?;

        let (write, read) = ws_stream.split();

        let connection = SomfyWebsocketConnection::new(write);
        let connection2 = connection.clone();

        let somfy_event_stream = read
            .map_ok(move |item| (item, connection2.clone()))
            .map_err(|err| anyhow!(err))
            .and_then(|(message, connection)| async move {
                handle_incoming_message(message.clone(), connection.clone()).await
            })
            .filter_map(|result| async {
                match result {
                    Ok(Some(event)) => Some(Ok(event)),
                    Err(error) => Some(Err(error)),
                    _ => None,
                }
            });

        Ok((connection, somfy_event_stream))
    }
}

#[derive(Clone)]
pub struct SomfyWebsocketConnection {
    write: Arc<Mutex<SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, TungsteniteMessage>>>,
}
impl SomfyWebsocketConnection {
    fn new(
        write: SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, TungsteniteMessage>,
    ) -> Self {
        SomfyWebsocketConnection {
            write: Arc::new(Mutex::new(write)),
        }
    }

    async fn acknowledge(&self, message_id: String) -> Result<()> {
        let mut write = self.write.lock().await;
        debug!(">>> Ack({message_id})");
        let ack = EventAck::new(message_id);
        write.send(ack.into()).await?;
        Ok(())
    }

    async fn ping(&self) -> Result<()> {
        let mut write = self.write.lock().await;
        let now = chrono::Utc::now().timestamp_millis() as u32;
        debug!(">>> Ping({now})");
        write
            .send(TungsteniteMessage::Ping(now.to_ne_bytes().into()))
            .await?;
        Ok(())
    }

    async fn pong(&self, payload: Vec<u8>) -> Result<()> {
        let mut write = self.write.lock().await;
        debug!(">>> Pong({payload:?})");
        write.send(TungsteniteMessage::Pong(payload)).await?;
        Ok(())
    }

    pub async fn close(&self) -> Result<()> {
        let mut write = self.write.lock().await;
        debug!(">>> Close()");
        write.send(TungsteniteMessage::Close(None)).await?;
        write.close().await?;
        Ok(())
    }
}

async fn handle_incoming_message(
    message: TungsteniteMessage,
    connection: SomfyWebsocketConnection,
) -> Result<Option<EventMessage>> {
    trace!("<<< {message:?}");
    if message.is_close() {
        debug!("<<< Close({message})");
        info!("Received close event from websocket server");
        Ok(None)
    } else if message.is_ping() {
        debug!("<<< Ping({message})");
        connection.pong(message.into()).await?;
        Ok(None)
    } else if message.is_pong() {
        if let Some(ping_send_time) = message.clone().into_data().try_into().ok() {
            let ping_send_time = u32::from_ne_bytes(ping_send_time);
            let now = chrono::Utc::now().timestamp_millis() as u32;
            debug!(
                "<<< Pong({}) latency: {}ms",
                ping_send_time,
                now - ping_send_time
            );
        } else {
            debug!("<<< Pong({message:?})");
        }
        schedule_next_keepalive_ping(&connection);
        Ok(None)
    } else if message.is_text() {
        match message.into() {
            SomfyIncomingMessage::TokenError => {
                Err(anyhow!("Invalid token used for authentication"))
            }
            SomfyIncomingMessage::UnparseableEvent(error, body) => Err(anyhow!(
                "Received unsupported event data structure: {error}\n{body}"
            )),
            SomfyIncomingMessage::SomfyEvent(event) => {
                let message_id = event.message_id.clone();
                match event.data {
                    EventData::ConnectionReady => {
                        schedule_next_keepalive_ping(&connection);
                    }
                    _ => {}
                };
                // send ack
                if let Some(message_id) = message_id {
                    connection.acknowledge(message_id).await?;
                }
                Ok(Some(event))
            }
        }
    } else {
        Err(anyhow!("Unsupported message: {message:?}"))
    }
}

fn schedule_next_keepalive_ping(connection: &SomfyWebsocketConnection) {
    trace!("scheduling next keepalive ping in {KEEPALIVE_INTERVAL_SECONDS}s");
    let connection = connection.clone();
    tokio::spawn(async move {
        tokio::time::sleep(tokio::time::Duration::from_secs(KEEPALIVE_INTERVAL_SECONDS)).await;
        match connection.ping().await {
            Err(error) => {
                warn!("Error sending keepalive ping, this means the connection will likely be closed by remote server: {error}");
            }
            _ => {}
        };
    });
}

impl From<TungsteniteMessage> for SomfyIncomingMessage {
    fn from(message: TungsteniteMessage) -> Self {
        let text = message.to_text().unwrap();
        if text == "websocket.error.token" {
            return SomfyIncomingMessage::TokenError;
        }
        return match serde_json::from_str::<EventMessage>(text) {
            Ok(event) => SomfyIncomingMessage::SomfyEvent(event),
            Err(error) => SomfyIncomingMessage::UnparseableEvent(error.into(), text.into()),
        };
    }
}

enum SomfyIncomingMessage {
    SomfyEvent(EventMessage),
    UnparseableEvent(Error, String),
    TokenError,
}

#[derive(Deserialize, Debug, PartialEq)]
pub struct EventMessage {
    pub message_id: Option<String>,

    #[serde(flatten)]
    pub data: EventData,
}

#[derive(Deserialize, Debug, PartialEq)]
#[serde(tag = "key")]
pub enum EventData {
    #[serde(rename = "websocket.connection.ready")]
    ConnectionReady,

    #[serde(rename = "security.level.change")]
    SecurityLevelChange {
        site_id: String,
        security_level: SecurityLevel,
    },

    #[serde(rename = "alarm.trespass")]
    AlarmTrespass(AlarmDetails),

    #[serde(rename = "alarm.panic")]
    AlarmPanic(AlarmDetails),

    #[serde(rename = "alarm.end")]
    AlarmEnd {
        site_id: String,
        device_id: Option<String>,
        device_type: Option<String>,
        end_at: Option<String>,
        end_siren_at: Option<String>,
        stopped_by_user_id: Option<String>,
    },

    #[serde(rename = "presence_in")]
    PresenceIn,

    #[serde(rename = "presence_out")]
    PresenceOut,

    #[serde(rename = "device.status")]
    DeviceStatus {
        /// Profiles of users.
        profiles: Option<Vec<String>>,
        /// The device site identifier.
        site_id: String,
        ///
        #[serde(rename = "type")]
        status_type: Option<String>,
        /// The device unique identifier.
        device_id: String,
        /// Is device lost ? (Pir, Siren, OutdoorSiren, Remote, Tag, Extender).
        device_lost: Option<bool>,
        /// rLink Quality.
        rlink_quality: Option<i32>,
        /// rLink Quality Percent.
        rlink_quality_percent: Option<i32>,
        /// Battery level.
        battery_level: Option<i32>,
        /// Is Tag recalibration required (Tag).
        recalibration_required: Option<bool>,
        /// Is Tag cover present (Tag).
        cover_present: Option<bool>,
        /// Last status date (Box, AIO, AIO+, Pir, Siren, OutdoorSiren, Remote, Tag, Extender).
        last_status_at: Option<String>,
        /// The device diagnosis.
        diagnosis: Option<Diagnosis>,
    },

    #[serde(rename = "site.device.testing.status")]
    SiteDeviceTestingStatus {
        /// Profiles of users.
        profiles: Option<Vec<String>>,
        /// The device site identifier.
        site_id: String,
        ///
        #[serde(rename = "type")]
        status_type: Option<String>,
        /// The site testing diagnosis.
        diagnosis: Option<SiteDiagnosis>,
    },
}

#[derive(Deserialize, Debug, PartialEq)]
pub struct AlarmDetails {
    /// The device site identifier.
    pub site_id: String,
    /// The device unique identifier.
    pub device_id: Option<String>,
    ///
    pub device_type: Option<String>,
    /// Starting time of last alarm.
    pub start_at: Option<String>,
    /// Starting siren time of last alarm.
    pub start_siren_at: Option<String>,
    /// End time of last alarm.
    pub end_at: Option<String>,
    /// End siren time of last alarm.
    pub end_siren_at: Option<String>,
    /// Is last alarm manual or automatic.
    pub manual_alarm: Option<bool>,
}

pub type SecurityLevel = somfy_protect_openapi::models::site_output::SecurityLevel;

pub type Diagnosis = somfy_protect_openapi::models::Diagnosis;

pub type SiteDiagnosis = somfy_protect_openapi::models::SiteDiagnosis;

#[derive(Serialize, Debug)]
pub struct EventAck {
    ack: bool,
    message_id: String,
    client: String,
}

impl EventAck {
    fn new(message_id: String) -> Self {
        EventAck {
            ack: true,
            message_id,
            client: "Android".to_string(),
        }
    }
}

impl Into<TungsteniteMessage> for EventAck {
    fn into(self) -> TungsteniteMessage {
        let ack_body = serde_json::to_string(&self).unwrap();
        TungsteniteMessage::Text(ack_body)
    }
}

#[cfg(test)]
mod tests {
    use httpmock::{Method::POST, MockServer};

    use super::SomfyWebsocketClientBuilder;

    #[tokio::test]
    async fn refused_login_fails_before_connecting() {
        let server = MockServer::start();
        let login_mock = server.mock(|when, then| {
            when.method(POST).path("/auth/token/jwt");
            then.status(400)
                .header("content-type", "application/json")
                .body(r#"{"error": "invalid_grant", "error_description": "bad password"}"#);
        });
        let client = SomfyWebsocketClientBuilder::default()
            .with_url(format!("ws://{}/websocket", server.address()))
            .with_auth_base_url(format!("{}/auth", server.base_url()))
            .with_client_credentials("client_id", "client_secret")
            .with_user_credentials("username", "password")
            .build();

        let error = match client.connect().await {
            Ok(_) => panic!("a refused login"),
            Err(error) => error,
        };

        login_mock.assert();
        assert!(error.to_string().contains("bad password"), "{error:#}");
    }
}
