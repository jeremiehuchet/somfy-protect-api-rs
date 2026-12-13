use reqwest::{redirect::Policy, Client};
use reqwest_middleware::{ClientBuilder, Middleware};
use somfy_protect_openapi::{
    apis::{
        configuration::Configuration,
        device_api::{self, GetCompatibleDevicesParams, GetInstalledDevicesParams},
        site_api::{self, ChangeSecurityLevelParams, SiteAlarmStopParams},
    },
    models::{security, DeviceCompatibility, DeviceOutput, Security, SiteOutput},
};
use std::sync::Arc;

use crate::auth::SomfyAuthMiddlewareBuilder;
use crate::{SecurityLevel, SomfyProtectError};

const API_BASE_URL: &str = "https://api.myfox.io/v3";
const AUTH_BASE_URL: &str = "https://sso.myfox.io/oauth/oauth/v2";
const USER_AGENT: &str = "Somfy Protect";

#[derive(Default)]
pub struct SomfyProtectClientBuilder {
    auth_base_url: Option<String>,
    api_base_url: Option<String>,
    client_credentials: Option<(String, String)>,
    user_credentials: Option<(String, String)>,
    reqwest_middleware: Option<Arc<dyn Middleware>>,
}

impl SomfyProtectClientBuilder {
    pub fn with_auth_base_url<S: Into<String>>(mut self, base_url: S) -> Self {
        self.auth_base_url = Some(base_url.into());
        self
    }

    pub fn with_api_base_url<S: Into<String>>(mut self, base_url: S) -> Self {
        self.api_base_url = Some(base_url.into());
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

    pub fn enable_metrics(mut self, reqwest_middleware: Arc<dyn Middleware>) -> Self {
        self.reqwest_middleware = Some(reqwest_middleware);
        self
    }

    pub fn build(&self) -> SomfyProtectClient {
        let auth_base_url = self
            .auth_base_url
            .clone()
            .unwrap_or(AUTH_BASE_URL.to_string());
        let api_base_url = self
            .api_base_url
            .clone()
            .unwrap_or(API_BASE_URL.to_string());
        let (client_id, client_secret) = self.client_credentials.clone().expect(
            "ClientId and ClientSecret are required to authenticate with Somfy Protect API",
        );
        let (username, password) = self
            .user_credentials
            .clone()
            .expect("Username and password is required to authenticate with Somfy Protect API");

        let inner_client = Client::builder()
            .redirect(Policy::none())
            .build()
            .expect("an http client");
        let auth_middleware = SomfyAuthMiddlewareBuilder::default()
            .with_base_url(auth_base_url)
            .with_client_credentials(client_id, client_secret)
            .with_user_credentials(username, password)
            .build();
        let mut client = ClientBuilder::new(inner_client).with(auth_middleware);
        if let Some(reqwest_middleware) = self.reqwest_middleware.as_ref() {
            client = client.with_arc(reqwest_middleware.clone());
        }

        SomfyProtectClient {
            configuration: Configuration {
                client: client.build(),
                base_path: api_base_url,
                user_agent: Some(USER_AGENT.to_string()),
                ..Default::default()
            },
        }
    }
}

#[derive(Clone)]
pub struct SomfyProtectClient {
    configuration: Configuration,
}

impl SomfyProtectClient {
    pub async fn list_sites(&self) -> Result<Vec<SiteOutput>, SomfyProtectError> {
        let sites_response = site_api::site_get_list(&self.configuration).await?;
        Ok(sites_response.items)
    }

    pub async fn list_devices(
        &self,
        site_id: String,
    ) -> Result<Vec<DeviceOutput>, SomfyProtectError> {
        let devices_response = device_api::get_installed_devices(
            &self.configuration,
            GetInstalledDevicesParams { site_id },
        )
        .await?;
        Ok(devices_response.items)
    }

    pub async fn list_compatible_devices(
        &self,
        site_id: String,
    ) -> Result<Vec<DeviceCompatibility>, SomfyProtectError> {
        let compatible_devices_response = device_api::get_compatible_devices(
            &self.configuration,
            GetCompatibleDevicesParams { site_id },
        )
        .await?;
        Ok(compatible_devices_response.items)
    }

    /// Arms, partially arms or disarms a site. The API runs the change as an asynchronous
    /// job: the new level is confirmed by the site and by a `security.level.change` event.
    pub async fn change_security_level(
        &self,
        site_id: String,
        level: SecurityLevel,
    ) -> Result<(), SomfyProtectError> {
        let status = match level {
            SecurityLevel::Disarmed => security::Status::Disarmed,
            SecurityLevel::Partial => security::Status::Partial,
            SecurityLevel::Armed => security::Status::Armed,
        };
        site_api::change_security_level(
            &self.configuration,
            ChangeSecurityLevelParams {
                site_id,
                security_level: Security::new(status),
            },
        )
        .await?;
        Ok(())
    }

    /// Stops the ongoing alarm of a site (sirens included).
    pub async fn stop_alarm(&self, site_id: String) -> Result<(), SomfyProtectError> {
        site_api::site_alarm_stop(&self.configuration, SiteAlarmStopParams { site_id }).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use httpmock::{
        Method::{GET, PUT},
        MockServer,
    };
    use somfy_protect_openapi::apis::configuration::Configuration;

    use super::SomfyProtectClient;
    use crate::{SecurityLevel, SomfyProtectError};

    const SITE_ID: &str = "Szr5IxqYraaPqh2FFGNms2BQUT0R0hNT";
    const JOB: &str = r#"{"job_id": "job", "site_id": "Szr5IxqYraaPqh2FFGNms2BQUT0R0hNT", "user_id": "user", "state": "pending"}"#;

    /// A client that calls the API mock without authentication.
    fn somfy_protect_client(server: &MockServer) -> SomfyProtectClient {
        SomfyProtectClient {
            configuration: Configuration {
                base_path: format!("{}/api", server.base_url()),
                ..Default::default()
            },
        }
    }

    #[tokio::test]
    async fn can_change_security_level() {
        let server = MockServer::start();
        let mock = server.mock(|when, then| {
            when.method(PUT)
                .path(format!("/api/site/{SITE_ID}/security"))
                .json_body(serde_json::json!({"status": "partial"}));
            then.status(200).body(JOB);
        });

        somfy_protect_client(&server)
            .change_security_level(SITE_ID.to_string(), SecurityLevel::Partial)
            .await
            .expect("a successful security level change");

        mock.assert();
    }

    #[tokio::test]
    async fn can_stop_alarm() {
        let server = MockServer::start();
        let mock = server.mock(|when, then| {
            when.method(PUT)
                .path(format!("/api/site/{SITE_ID}/alarm/stop"));
            then.status(200).body(JOB);
        });

        somfy_protect_client(&server)
            .stop_alarm(SITE_ID.to_string())
            .await
            .expect("a successful alarm stop");

        mock.assert();
    }

    #[tokio::test]
    async fn refused_credentials_are_unauthorized() {
        let server = MockServer::start();
        server.mock(|when, then| {
            when.method(PUT)
                .path(format!("/api/site/{SITE_ID}/alarm/stop"));
            then.status(401).body("{}");
        });

        let error = somfy_protect_client(&server)
            .stop_alarm(SITE_ID.to_string())
            .await
            .expect_err("a refused call");

        assert!(
            matches!(error, SomfyProtectError::Unauthorized(_)),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn other_failures_keep_status_and_body() {
        let server = MockServer::start();
        server.mock(|when, then| {
            when.method(GET).path("/api/site");
            then.status(503).body("unavailable");
        });

        let error = somfy_protect_client(&server)
            .list_sites()
            .await
            .expect_err("a failed call");

        assert!(
            matches!(&error, SomfyProtectError::Http { status: 503, body } if body == "unavailable"),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn can_list_sites() {
        let server = MockServer::start();
        let list_sites_mock = server.mock(|when, then| {
            when.method(GET).path("/api/site");
            then.status(200)
                .body_from_file("tests/resources/list_sites.json");
        });

        let client = somfy_protect_client(&server);

        let sites = client
            .list_sites()
            .await
            .expect("a successful site listing");

        list_sites_mock.assert();
        assert_eq!(sites.len(), 1, "one site is fetched");
        assert_eq!(
            sites.get(0).unwrap().site_id,
            "Szr5IxqYraaPqh2FFGNms2BQUT0R0hNT".to_string()
        );
        assert_eq!(sites.get(0).unwrap().name, Some("Hausalarm".to_string()));
    }

    #[tokio::test]
    async fn can_list_devices() {
        let server = MockServer::start();
        let list_devices_mock = server.mock(|when, then| {
            when.method(GET)
                .path("/api/site/Szr5IxqYraaPqh2FFGNms2BQUT0R0hNT/device");
            then.status(200)
                .body_from_file("tests/resources/list_devices.json");
        });

        let client = somfy_protect_client(&server);

        let devices = client
            .list_devices("Szr5IxqYraaPqh2FFGNms2BQUT0R0hNT".to_string())
            .await
            .expect("a successful device listing");

        list_devices_mock.assert();
        assert_eq!(devices.len(), 8, "expect 8 devices");
        for device in devices {
            assert_eq!(
                device.site_id,
                "Szr5IxqYraaPqh2FFGNms2BQUT0R0hNT".to_string(),
                "expect consistent site_id"
            );
        }
    }

    #[tokio::test]
    async fn can_list_compatible_devices() {
        let server = MockServer::start();
        let list_compatible_devices_mock = server.mock(|when, then| {
            when.method(GET)
                .path("/api/site/Szr5IxqYraaPqh2FFGNms2BQUT0R0hNT/device-compatible");
            then.status(200)
                .body_from_file("tests/resources/list_compatible_devices.json");
        });

        let client = somfy_protect_client(&server);

        let devices = client
            .list_compatible_devices("Szr5IxqYraaPqh2FFGNms2BQUT0R0hNT".to_string())
            .await
            .expect("a successful compatible device listing");

        list_compatible_devices_mock.assert();
        assert_eq!(devices.len(), 15, "expect 15 device types");
    }
}
