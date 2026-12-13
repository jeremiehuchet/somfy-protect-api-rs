use std::fmt;

use somfy_protect_openapi::apis;

/// Failure of a Somfy Protect API call.
#[derive(Debug)]
pub enum SomfyProtectError {
    /// The credentials were refused: login failure, or HTTP 401 or 403 from the API.
    Unauthorized(String),
    /// The API answered with another non-success HTTP status.
    Http { status: u16, body: String },
    /// The request could not be sent or its response could not be read.
    Transport(String),
}

impl fmt::Display for SomfyProtectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SomfyProtectError::Unauthorized(details) => write!(f, "unauthorized: {details}"),
            SomfyProtectError::Http { status, body } => write!(f, "HTTP {status}: {body}"),
            SomfyProtectError::Transport(details) => f.write_str(details),
        }
    }
}

impl std::error::Error for SomfyProtectError {}

impl<T> From<apis::Error<T>> for SomfyProtectError {
    fn from(error: apis::Error<T>) -> Self {
        match error {
            apis::Error::ResponseError(response) => {
                let status = response.status.as_u16();
                if status == 401 || status == 403 {
                    SomfyProtectError::Unauthorized(format!("HTTP {}", response.status))
                } else {
                    SomfyProtectError::Http {
                        status,
                        body: response.content,
                    }
                }
            }
            other => SomfyProtectError::Transport(other.to_string()),
        }
    }
}
