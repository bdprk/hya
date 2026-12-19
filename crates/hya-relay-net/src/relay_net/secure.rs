//! Endpoints for hya-remote/2. The relay sees only Noise records. Requiring
//! hybrid TLS *inside* the tunnel keeps hop TLS, WebSocket and gRPC independent.
use super::{
    client::RelayClient,
    link::RelayLink,
    transport::ChunkTransport,
    tunnel::{NoiseStream, TunnelConfig},
};
use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    crypto::{
        CryptoProvider,
        aws_lc_rs::{self, kx_group},
    },
    pki_types::{CertificateDer, PrivatePkcs8KeyDer},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{io, sync::Arc};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_rustls::{TlsAcceptor, TlsConnector, TlsStream};
use zeroize::Zeroize;

pub type Tunnel = NoiseStream<ChunkTransport>;
pub type PairedStream = TlsStream<Tunnel>;
const NAME: &str = "remote.hya.invalid";
const ALPN: &[u8] = b"hya-remote/2";
const MAX_ANCHOR: usize = 16 * 1024;
fn provider() -> Arc<CryptoProvider> {
    let mut p = aws_lc_rs::default_provider();
    p.kx_groups = vec![kx_group::X25519MLKEM768];
    p.cipher_suites = vec![aws_lc_rs::cipher_suite::TLS13_AES_256_GCM_SHA384];
    Arc::new(p)
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Identity {
    cert: Vec<u8>,
    key: Vec<u8>,
}
impl Drop for Identity {
    fn drop(&mut self) {
        self.key.zeroize();
    }
}
impl Identity {
    pub fn generate() -> io::Result<Self> {
        let cert =
            rcgen::generate_simple_self_signed(vec![NAME.to_owned()]).map_err(io::Error::other)?;
        Ok(Self {
            cert: cert.cert.der().to_vec(),
            key: cert.key_pair.serialize_der(),
        })
    }
    pub fn pin(&self) -> [u8; 32] {
        Sha256::digest(&self.cert).into()
    }
    pub async fn accept(&self, mut io: Tunnel) -> io::Result<PairedStream> {
        let mut server = ServerConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(io::Error::other)?
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from(self.cert.clone())],
                PrivatePkcs8KeyDer::from(self.key.clone()).into(),
            )
            .map_err(io::Error::other)?;
        server.alpn_protocols = vec![ALPN.to_vec()];
        server.send_tls13_tickets = 0;
        write_frame(&mut io, &self.cert, MAX_ANCHOR).await?;
        let secured = TlsAcceptor::from(Arc::new(server)).accept(io).await?;
        validate(secured.into())
    }
}

fn validate(secured: PairedStream) -> io::Result<PairedStream> {
    let state = secured.get_ref().1;
    if state.protocol_version() != Some(rustls::ProtocolVersion::TLSv1_3)
        || state.alpn_protocol() != Some(ALPN)
        || state.negotiated_key_exchange_group().map(|k| k.name())
            != Some(kx_group::X25519MLKEM768.name())
    {
        return Err(io::Error::other(
            "remote requires TLS 1.3 with X25519MLKEM768",
        ));
    }
    Ok(secured)
}

pub fn binding(secured: &PairedStream) -> io::Result<[u8; 32]> {
    let label = b"EXPORTER-Channel-Binding";
    match secured {
        PairedStream::Client(s) => s
            .get_ref()
            .1
            .export_keying_material([0; 32], label, Some(&[])),
        PairedStream::Server(s) => s
            .get_ref()
            .1
            .export_keying_material([0; 32], label, Some(&[])),
    }
    .map_err(io::Error::other)
}

/// A pin is always supplied by the invitation or device store, never by the proxy.
/// `client` must reach `link`'s relay; reusing it shares its relay connection.
pub async fn connect(
    client: &RelayClient,
    link: &RelayLink,
    pin: &[u8; 32],
) -> io::Result<PairedStream> {
    let leg = client
        .open_with_token(link.room_id(), &link.open_token())
        .await
        .map_err(io::Error::other)?;
    let mut io = NoiseStream::initiate_link(leg, link, TunnelConfig::default())
        .await
        .map_err(io::Error::other)?;
    let cert = read_frame(&mut io, MAX_ANCHOR).await?;
    if <[u8; 32]>::from(Sha256::digest(&cert)) != *pin {
        return Err(io::Error::other(
            "remote certificate does not match paired host",
        ));
    }
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from(cert))
        .map_err(io::Error::other)?;
    let mut cfg = ClientConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(io::Error::other)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    cfg.alpn_protocols = vec![ALPN.to_vec()];
    cfg.resumption = rustls::client::Resumption::disabled();
    let secured = TlsConnector::from(Arc::new(cfg))
        .connect(NAME.try_into().map_err(io::Error::other)?, io)
        .await?;
    validate(secured.into())
}

pub(crate) async fn read_frame(
    io: &mut (impl AsyncReadExt + Unpin),
    max: usize,
) -> io::Result<Vec<u8>> {
    let n = io.read_u32().await? as usize;
    if n == 0 || n > max {
        return Err(io::Error::other("invalid remote frame length"));
    }
    let mut b = vec![0; n];
    io.read_exact(&mut b).await?;
    Ok(b)
}
pub(crate) async fn write_frame(
    io: &mut (impl AsyncWriteExt + Unpin),
    b: &[u8],
    max: usize,
) -> io::Result<()> {
    if b.is_empty() || b.len() > max {
        return Err(io::Error::other("invalid remote frame length"));
    }
    io.write_u32(b.len() as u32).await?;
    io.write_all(b).await?;
    io.flush().await
}

#[cfg(test)]
mod tests;
