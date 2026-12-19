#![allow(clippy::unwrap_used)]
use super::*;
use crate::relay_net::{
    client::{ClientConfig as RelayConfig, register_host},
    keys::{Psk, StaticKeypair},
    link::{RelayAddress, RoomId, Transport},
    proto::proxy_to_host::Frame,
    server::{RelayServer, RelayServerConfig},
};
use ed25519_dalek::SigningKey;
use futures::StreamExt;
use tokio::time::{Duration, timeout};

async fn exercise(addr: RelayAddress, transport: Transport, registration: Option<&str>) {
    let key = SigningKey::from_bytes(Psk::generate().unwrap().as_bytes());
    let room = RoomId::from_ed25519(key.verifying_key().as_bytes());
    let noise = StaticKeypair::generate().unwrap();
    let id = Identity::generate().unwrap();
    let link = RelayLink::from_keys(
        addr.clone(),
        room.clone(),
        transport,
        *noise.public(),
        &Psk::generate().unwrap(),
    );
    // One client for both attempts, as a paired bridge shares it across streams.
    let peer = if registration.is_some() {
        RelayClient::cloudflare(addr.clone(), room.clone(), None)
    } else {
        RelayClient::from_link(&link, RelayConfig::default())
    }
    .unwrap();
    let host = if registration.is_some() {
        RelayClient::cloudflare(addr, room.clone(), registration)
    } else {
        RelayClient::new(
            addr,
            RelayConfig {
                transport,
                ..Default::default()
            },
        )
    }
    .unwrap();
    let mut ctrl = host.host().await.unwrap();
    register_host(
        &mut ctrl,
        &key,
        &link.open_token().hash(),
        Duration::from_secs(10),
    )
    .await
    .unwrap();
    for correct in [false, true] {
        let pin = if correct { id.pin() } else { [0; 32] };
        let (client, server) = tokio::join!(connect(&peer, &link, &pin), async {
            let Some(Frame::Incoming(msg)) = ctrl.next().await.unwrap().unwrap().frame else {
                panic!("expected incoming")
            };
            let leg = host.accept(&msg.stream_id).await.unwrap();
            let io = NoiseStream::respond(leg, &room, &noise, &link.psk_key(), Default::default())
                .await
                .unwrap();
            id.accept(io).await
        });
        if !correct {
            assert!(
                client
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("certificate does not match")
            );
            assert!(server.is_err());
            continue;
        }
        let (mut c, mut s) = (client.unwrap(), server.unwrap());
        assert_eq!(binding(&c).unwrap(), binding(&s).unwrap());
        let data = vec![77; 2 * 1024 * 1024 + 1];
        let mut received = vec![0; data.len()];
        let (send, read) = tokio::join!(
            async {
                c.write_all(&data).await?;
                c.flush().await
            },
            s.read_exact(&mut received)
        );
        send.unwrap();
        read.unwrap();
        assert_eq!(received, data);
        s.write_all(b"ok").await.unwrap();
        s.flush().await.unwrap();
        let mut response = [0; 2];
        c.read_exact(&mut response).await.unwrap();
        assert_eq!(&response, b"ok");
    }
}
#[tokio::test]
async fn hybrid_tls_both_bindings() {
    let cfg = RelayServerConfig::new("127.0.0.1:0".parse().unwrap());
    let (socket, serve) = RelayServer::bind(cfg, std::future::pending())
        .await
        .unwrap();
    let task = tokio::spawn(serve);
    let addr = RelayAddress::new(false, "127.0.0.1", Some(socket.port()), "").unwrap();
    for binding in [Transport::Ws, Transport::Grpc] {
        timeout(
            Duration::from_secs(30),
            exercise(addr.clone(), binding, None),
        )
        .await
        .unwrap()
    }
    task.abort();
}
#[tokio::test]
#[ignore = "requires an operator-owned deployed Worker"]
async fn hybrid_tls_worker() {
    let url = std::env::var("HYA_TEST_WORKER_URL").unwrap();
    let key = std::env::var("HYA_TEST_WORKER_KEY").unwrap();
    timeout(
        Duration::from_secs(60),
        exercise(
            RelayAddress::parse_proxy_url(&url).unwrap(),
            Transport::Ws,
            Some(&key),
        ),
    )
    .await
    .unwrap()
}
