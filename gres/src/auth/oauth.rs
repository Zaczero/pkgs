//! OAUTHBEARER SASL data only. The application validates identity-provider metadata and supplies the token.
use crate::failure::Failure;
use crate::wire::packet;

pub(crate) const MECHANISM: &str = "OAUTHBEARER";
#[derive(serde::Deserialize)]
pub(crate) struct Discovery {
    #[serde(rename = "status")]
    _status: DiscoveryStatus,
    #[serde(rename = "openid-configuration")]
    pub(crate) url: String,
    pub(crate) scope: Option<String>,
}
#[derive(serde::Deserialize)]
enum DiscoveryStatus {
    #[serde(rename = "invalid_token")]
    InvalidToken,
}
impl Discovery {
    pub(super) fn parse(body: &[u8]) -> Result<Self, Failure> {
        let discovery: Self = serde_json::from_slice(body)
            .map_err(|_| Failure::Protocol("invalid PostgreSQL OAuth discovery metadata"))?;
        if discovery.url.is_empty() {
            return Err(Failure::Protocol("missing PostgreSQL OAuth discovery URL"));
        }
        Ok(discovery)
    }
}
pub(super) fn initial(token: Option<&[u8]>) -> Result<Vec<u8>, Failure> {
    // None explicitly asks for discovery. An empty supplied token is sent and may be rejected.
    let prefix: &[u8] = if token.is_some() {
        b"n,,\x01auth=Bearer "
    } else {
        b"n,,\x01auth="
    };
    let token = token.unwrap_or_default();
    if token.iter().any(u8::is_ascii_control) {
        return Err(Failure::Input("OAuth token contains a control character"));
    }
    let end = b"\x01\x01";
    let len = i32::try_from(
        prefix
            .len()
            .saturating_add(token.len())
            .saturating_add(end.len()),
    )
    .map_err(|_| Failure::Input("OAuth response exceeds PostgreSQL wire limit"))?;
    packet(Some(b'p'), &[
        MECHANISM.as_bytes(),
        b"\0",
        &len.to_be_bytes(),
        prefix,
        token,
        end,
    ])
}
