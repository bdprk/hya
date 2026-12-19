//! Authenticated prelude for paired streams. Never dispatch application data
//! until the pinned hybrid handshake AND the current device proof succeeded.
use super::{
    client::{ClientConfig, RelayClient},
    keys::Psk,
    link::RelayLink,
    secure::{self, PairedStream},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use prost::Message;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    io,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use zeroize::{Zeroize, Zeroizing};

const PREFIX: &str = "hya-pair://v2/#";
const LIMIT: usize = 65536;
pub const PROFILE: &str = "HYA_PQ_1";
pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
fn invalid() -> io::Error {
    io::Error::other("invalid or expired Hya pairing")
}
fn denied() -> io::Error {
    io::Error::other("device authentication failed")
}

#[derive(Clone, Message)]
#[prost(skip_debug)]
pub struct Ticket {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(string, tag = "2")]
    profile: String,
    #[prost(string, tag = "3")]
    link: String,
    #[prost(bytes = "vec", tag = "4")]
    pin: Vec<u8>,
    #[prost(bool, tag = "5")]
    worker: bool,
    #[prost(string, tag = "6")]
    pub id: String,
    #[prost(uint64, tag = "7")]
    pub expires: u64,
    #[prost(bool, tag = "8")]
    invitation: bool,
}
impl Drop for Ticket {
    fn drop(&mut self) {
        self.link.zeroize()
    }
}
impl Ticket {
    pub fn new(
        link: &RelayLink,
        pin: [u8; 32],
        worker: bool,
        id: String,
        expires: u64,
        invitation: bool,
    ) -> Self {
        Self {
            version: 2,
            profile: PROFILE.into(),
            link: link.to_secret_string(),
            pin: pin.to_vec(),
            worker,
            id,
            expires,
            invitation,
        }
    }
    pub fn url(&self) -> String {
        format!(
            "{PREFIX}{}",
            B64.encode(Zeroizing::new(self.encode_to_vec()).as_slice())
        )
    }
    pub fn parse(url: &str, invitation: bool) -> io::Result<Self> {
        let s = url
            .trim()
            .strip_prefix(PREFIX)
            .filter(|s| s.len() <= 4096)
            .ok_or_else(invalid)?;
        let buf = Zeroizing::new(B64.decode(s).map_err(|_| invalid())?);
        let t = Self::decode(buf.as_slice()).map_err(|_| invalid())?;
        if t.version != 2
            || t.profile != PROFILE
            || t.pin.len() != 32
            || t.id.is_empty()
            || t.id.len() > 128
            || t.invitation != invitation
            || (invitation && now() >= t.expires)
            || (invitation && t.expires == 0)
        {
            return Err(invalid());
        }
        t.route()?;
        Ok(t)
    }
    pub fn route(&self) -> io::Result<RelayLink> {
        let link = RelayLink::parse(&self.link).map_err(|_| invalid())?;
        let addr = link.address();
        if !addr.is_secure() && !matches!(addr.host(), "127.0.0.1" | "[::1]" | "localhost") {
            return Err(invalid());
        }
        Ok(link)
    }
    /// A relay client for this ticket's route. Share one across the streams
    /// opened with the ticket, so they reuse its relay connection.
    pub fn client(&self) -> io::Result<RelayClient> {
        let link = self.route()?;
        if self.worker {
            RelayClient::cloudflare(link.address().clone(), link.room_id().clone(), None)
        } else {
            RelayClient::from_link(&link, ClientConfig::default())
        }
        .map_err(io::Error::other)
    }
    async fn connect(&self, client: &RelayClient) -> io::Result<PairedStream> {
        secure::connect(
            client,
            &self.route()?,
            self.pin.as_slice().try_into().map_err(|_| invalid())?,
        )
        .await
    }
}

#[derive(Clone, Message)]
struct Challenge {
    #[prost(bytes = "vec", tag = "1")]
    nonce: Vec<u8>,
    #[prost(string, tag = "2")]
    id: String,
    #[prost(bool, tag = "3")]
    invitation: bool,
}
#[derive(Message)]
struct Response {
    #[prost(bytes = "vec", tag = "1")]
    key: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    signature: Vec<u8>,
    #[prost(string, tag = "3")]
    label: String,
    #[prost(bytes = "vec", tag = "4")]
    session: Vec<u8>,
}
#[derive(Message)]
#[prost(skip_debug)]
pub struct Ready {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    pub ticket: String,
    #[prost(string, tag = "3")]
    pub host_id: String,
}
pub async fn send(io: &mut PairedStream, msg: &impl Message) -> io::Result<()> {
    let bytes = Zeroizing::new(msg.encode_to_vec());
    secure::write_frame(io, &bytes, LIMIT).await
}
pub async fn read<T: Message + Default>(io: &mut PairedStream) -> io::Result<T> {
    let buf = Zeroizing::new(secure::read_frame(io, LIMIT).await?);
    T::decode(buf.as_slice()).map_err(|_| denied())
}
fn signed(
    c: &Challenge,
    secured: &[u8; 32],
    key: &[u8; 32],
    label: &str,
    session: &[u8; 32],
) -> Vec<u8> {
    let mut input = b"hya-remote/2/device-proof\0".to_vec();
    for field in [
        c.encode_to_vec().as_slice(),
        secured,
        key,
        label.as_bytes(),
        session,
    ] {
        input.extend_from_slice(&(field.len() as u32).to_be_bytes());
        input.extend_from_slice(field);
    }
    input
}
fn code(bytes: &[u8]) -> String {
    let hash = Sha256::digest(bytes);
    let value = u32::from_be_bytes([hash[0], hash[1], hash[2], hash[3]]) % 1_000_000;
    format!("{value:06}")
}

/// An implementation must authenticate the entire TLS-bound transcript.
pub trait IdentityProvider: Send + Sync {
    fn id(&self) -> &str;
    fn verify(&self, key: &[u8; 32], transcript: &[u8], proof: &[u8]) -> io::Result<String>;
}
pub struct LocalDevice;
impl IdentityProvider for LocalDevice {
    fn id(&self) -> &str {
        "local-device"
    }
    fn verify(&self, key: &[u8; 32], transcript: &[u8], proof: &[u8]) -> io::Result<String> {
        let pk = VerifyingKey::from_bytes(key).map_err(|_| denied())?;
        let sig = Signature::from_slice(proof).map_err(|_| denied())?;
        pk.verify_strict(transcript, &sig).map_err(|_| denied())?;
        Ok(B64.encode(Sha256::digest(key)))
    }
}

pub struct Verified {
    pub session: String,
    pub subject: String,
    pub label: String,
    pub confirmation: String,
}
pub async fn authenticate(
    io: &mut PairedStream,
    id: &str,
    invitation: bool,
    provider: &dyn IdentityProvider,
) -> io::Result<Verified> {
    let c = Challenge {
        nonce: Psk::generate()
            .map_err(io::Error::other)?
            .as_bytes()
            .to_vec(),
        id: id.into(),
        invitation,
    };
    send(io, &c).await?;
    let response: Response = read(io).await?;
    if response.label.is_empty()
        || response.label.len() > 96
        || response.label.chars().any(char::is_control)
    {
        return Err(denied());
    }
    let key = response.key.as_slice().try_into().map_err(|_| denied())?;
    let session: &[u8; 32] = response
        .session
        .as_slice()
        .try_into()
        .map_err(|_| denied())?;
    let transcript = signed(&c, &secure::binding(io)?, key, &response.label, session);
    let subject = provider.verify(key, &transcript, &response.signature)?;
    Ok(Verified {
        session: B64.encode(session),
        subject,
        label: response.label,
        confirmation: code(&transcript),
    })
}
#[derive(Clone, Serialize, Deserialize)]
pub struct Device {
    seed: [u8; 32],
    label: String,
}
impl Drop for Device {
    fn drop(&mut self) {
        self.seed.zeroize()
    }
}
impl Device {
    pub fn new(label: String) -> io::Result<Self> {
        if label.is_empty() || label.len() > 96 || label.chars().any(char::is_control) {
            return Err(io::Error::other("invalid device label"));
        }
        Ok(Self {
            seed: *Psk::generate().map_err(io::Error::other)?.as_bytes(),
            label,
        })
    }
    async fn prove(
        &self,
        t: &Ticket,
        client: &RelayClient,
        session: &[u8; 32],
    ) -> io::Result<(PairedStream, String)> {
        let mut io = t.connect(client).await?;
        let challenge: Challenge = read(&mut io).await?;
        if challenge.id != t.id
            || challenge.nonce.len() != 32
            || challenge.invitation != t.invitation
        {
            return Err(denied());
        }
        let sk = SigningKey::from_bytes(&self.seed);
        let key = sk.verifying_key().to_bytes();
        let transcript = signed(
            &challenge,
            &secure::binding(&io)?,
            &key,
            &self.label,
            session,
        );
        send(
            &mut io,
            &Response {
                key: key.to_vec(),
                session: session.to_vec(),
                signature: sk.sign(&transcript).to_bytes().to_vec(),
                label: self.label.clone(),
            },
        )
        .await?;
        Ok((io, code(&transcript)))
    }
    /// Authenticate a diagnostic room and require a non-authorizing response.
    pub async fn diagnose(&self, offer: &str) -> io::Result<()> {
        let t = Ticket::parse(offer, true)?;
        tokio::time::timeout(Duration::from_secs(20), async {
            let (mut io, _) = self
                .prove(
                    &t,
                    &t.client()?,
                    Psk::generate().map_err(io::Error::other)?.as_bytes(),
                )
                .await?;
            let receipt: Ready = read(&mut io).await?;
            if !receipt.ticket.is_empty() || receipt.id != t.id {
                return Err(denied());
            }
            send(&mut io, &receipt).await
        })
        .await?
    }

    /// Callers persist the returned ticket before opening the first device stream.
    pub async fn claim(&self, url: &str, display: impl FnOnce(String)) -> io::Result<Ready> {
        let invite = Ticket::parse(url, true)?;
        let (mut io, confirmation) = tokio::time::timeout(
            Duration::from_secs(25),
            self.prove(
                &invite,
                &invite.client()?,
                Psk::generate().map_err(io::Error::other)?.as_bytes(),
            ),
        )
        .await??;
        display(confirmation);
        let ttl = Duration::from_secs(invite.expires.saturating_sub(now()).min(600));
        let ready: Ready = tokio::time::timeout(ttl, read(&mut io)).await??;
        let grant = Ticket::parse(&ready.ticket, false)?;
        if grant.id != ready.id
            || grant.pin != invite.pin
            || grant.worker != invite.worker
            || grant.route()?.address() != invite.route()?.address()
        {
            return Err(denied());
        }
        let receipt = Ready {
            id: ready.id.clone(),
            ..Default::default()
        };
        let _ = send(&mut io, &receipt).await;
        Ok(ready)
    }
    pub async fn open(&self, url: &str) -> io::Result<PairedStream> {
        let grant = Ticket::parse(url, false)?;
        self.open_in(
            &grant,
            &grant.client()?,
            Psk::generate().map_err(io::Error::other)?.as_bytes(),
        )
        .await
    }
    /// Share one random session identifier and one `grant.client()` across the
    /// concurrent connections of a running client. Never persist the session
    /// with the grant.
    pub async fn open_in(
        &self,
        grant: &Ticket,
        client: &RelayClient,
        session: &[u8; 32],
    ) -> io::Result<PairedStream> {
        tokio::time::timeout(Duration::from_secs(25), async {
            let (mut io, _) = self.prove(grant, client, session).await?;
            let ready: Ready = read(&mut io).await?;
            if ready.id != grant.id || !ready.ticket.is_empty() {
                return Err(denied());
            }
            Ok(io)
        })
        .await?
    }
}
impl std::fmt::Debug for Ticket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Ticket(<redacted>)")
    }
}
impl std::fmt::Debug for Ready {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Ready(<redacted>)")
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::relay_net::{
        keys::StaticKeypair,
        link::{RelayAddress, RoomId, Transport},
    };

    #[test]
    fn offer_purpose_profile_and_expiry_are_mandatory() {
        let key = SigningKey::from_bytes(Psk::generate().unwrap().as_bytes());
        let link = RelayLink::from_keys(
            RelayAddress::new(true, "example.org", None, "").unwrap(),
            RoomId::from_ed25519(key.verifying_key().as_bytes()),
            Transport::Ws,
            *StaticKeypair::generate().unwrap().public(),
            &Psk::generate().unwrap(),
        );
        let mut offer = Ticket::new(&link, [1; 32], true, "invite".into(), now() + 100, true);
        let url = offer.url();
        assert!(Ticket::parse(&url, true).is_ok());
        assert!(Ticket::parse(&url, false).is_err());
        assert!(Ticket::parse(&link.to_secret_string(), true).is_err());
        assert_eq!(format!("{offer:?}"), "Ticket(<redacted>)");
        offer.profile.clear();
        assert!(Ticket::parse(&offer.url(), true).is_err());
        offer.profile = PROFILE.into();
        offer.version = 1;
        assert!(Ticket::parse(&offer.url(), true).is_err());
        offer.version = 2;
        offer.expires = now() - 1;
        assert!(Ticket::parse(&offer.url(), true).is_err());
    }

    #[test]
    fn device_proof_is_bound_to_challenge_transport_and_session() {
        let identity = SigningKey::from_bytes(Psk::generate().unwrap().as_bytes());
        let key = identity.verifying_key().to_bytes();
        let c = Challenge {
            nonce: vec![7; 32],
            id: "offer".into(),
            invitation: true,
        };
        let transcript = signed(&c, &[2; 32], &key, "test", &[3; 32]);
        let sig = identity.sign(&transcript).to_bytes();
        let verify = |bytes: &[u8]| LocalDevice.verify(&key, bytes, &sig);
        assert!(verify(&transcript).is_ok());
        for input in [
            signed(&c, &[4; 32], &key, "test", &[3; 32]),
            signed(&c, &[2; 32], &key, "test", &[5; 32]),
            signed(&c, &[2; 32], &key, "different", &[3; 32]),
            signed(
                &Challenge {
                    invitation: false,
                    ..c.clone()
                },
                &[2; 32],
                &key,
                "test",
                &[3; 32],
            ),
            signed(
                &Challenge {
                    nonce: vec![9; 32],
                    ..c
                },
                &[2; 32],
                &key,
                "test",
                &[3; 32],
            ),
        ] {
            assert!(verify(&input).is_err());
        }
    }
}
