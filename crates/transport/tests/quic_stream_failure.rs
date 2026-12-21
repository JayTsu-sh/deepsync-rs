#![cfg(feature = "quic")]
#![allow(clippy::unwrap_used)]

use quinn::{Endpoint, TransportConfig};
use rustls::crypto::ring;
use serde::{Serialize, Serializer, ser::SerializeSeq};
use std::io::Read;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::timeout;
use transport::{
    message::{ProtocolHandshake, ReceiverMsg, SenderMsg},
    quic::{self, QuicSenderTransport, cert, error::QuicTransportError, framing},
    traits::{ReceiverTransport, SenderTransport},
};

const LIMIT: Duration = Duration::from_secs(2);

#[tokio::test]
async fn reset_single_stream_stops_receiver() {
    let _ = ring::default_provider().install_default();
    let (server, cert) = quic::bind("[::1]:0".parse().unwrap()).unwrap();
    let addr = server.local_addr().unwrap();
    let (ready_tx, ready_rx) = oneshot::channel();
    let server_task = tokio::spawn(async move {
        let receiver = quic::accept_connection(&server, LIMIT).await.unwrap();
        assert!(matches!(receiver.recv().await, Some(SenderMsg::Handshake(_))));
        ready_tx.send(()).unwrap();
        timeout(LIMIT, receiver.closed()).await.unwrap();
        assert!(timeout(LIMIT, receiver.recv()).await.unwrap().is_none());
    });
    let mut client = Endpoint::client("[::]:0".parse().unwrap()).unwrap();
    client.set_default_client_config(cert::build_client_config_with_ca(cert.into()).unwrap());
    let conn = client.connect(addr, "localhost").unwrap().await.unwrap();
    let (mut stream, _recv) = conn.open_bi().await.unwrap();
    framing::write_msg(&mut stream, &SenderMsg::Handshake(ProtocolHandshake::current()))
        .await
        .unwrap();
    ready_rx.await.unwrap();
    stream.reset(0u32.into()).unwrap();
    server_task.await.unwrap();
}

async fn sender_and_peer() -> (QuicSenderTransport, quinn::Connection) {
    let _ = ring::default_provider().install_default();
    let (server, cert) = quic::bind("[::1]:0".parse().unwrap()).unwrap();
    let addr = server.local_addr().unwrap();
    let (sender, peer) = tokio::join!(quic::connect(addr, "localhost", Some(cert.into())), async {
        server.accept().await.unwrap().await.unwrap()
    });
    (sender.unwrap(), peer)
}

#[tokio::test]
async fn reset_control_stops_sender() {
    let (sender, peer) = sender_and_peer().await;
    sender
        .send(SenderMsg::Handshake(ProtocolHandshake::current()))
        .await
        .unwrap();
    let (mut reply, mut request) = peer.accept_bi().await.unwrap();
    assert!(matches!(
        framing::read_msg(&mut request).await.unwrap(),
        Some(SenderMsg::Handshake(_))
    ));
    reply.reset(0u32.into()).unwrap();
    assert!(timeout(LIMIT, sender.recv()).await.unwrap().is_none());
}

#[tokio::test]
async fn ack_progress_fin_delivers_all_done_before_sender_stops() {
    let (sender, peer) = sender_and_peer().await;
    let (mut ack, _unused) = peer.open_bi().await.unwrap();
    framing::write_msg(&mut ack, &ReceiverMsg::AllDone).await.unwrap();
    ack.finish().unwrap();
    assert!(matches!(
        timeout(LIMIT, sender.recv()).await.unwrap(),
        Some(ReceiverMsg::AllDone)
    ));
    assert!(timeout(LIMIT, sender.recv()).await.unwrap().is_none());
}

#[tokio::test]
async fn unused_data_reply_fin_does_not_interrupt_ack_progress() {
    let (sender, peer) = sender_and_peer().await;
    sender.send(SenderMsg::MirrorTransferDone).await.unwrap();
    let _control = peer.accept_bi().await.unwrap();
    let _file_list = peer.accept_bi().await.unwrap();
    let (mut reply, _data) = peer.accept_bi().await.unwrap();
    reply.finish().unwrap();
    timeout(LIMIT, reply.stopped()).await.unwrap().unwrap();

    let (mut ack, _unused) = peer.open_bi().await.unwrap();
    framing::write_msg(&mut ack, &ReceiverMsg::AllDone).await.unwrap();
    assert!(matches!(
        timeout(LIMIT, sender.recv()).await.unwrap(),
        Some(ReceiverMsg::AllDone)
    ));
}

#[tokio::test]
async fn frame_limit_includes_flag_after_decompression() {
    let _ = ring::default_provider().install_default();
    let (server, cert) = quic::bind("[::1]:0".parse().unwrap()).unwrap();
    let mut client = Endpoint::client("[::]:0".parse().unwrap()).unwrap();
    client.set_default_client_config(cert::build_client_config_with_ca(cert.into()).unwrap());
    let connecting = client.connect(server.local_addr().unwrap(), "localhost").unwrap();
    let (client, server) = tokio::join!(connecting, async { server.accept().await.unwrap().await.unwrap() });
    let mut send = client.unwrap().open_uni().await.unwrap();
    // 使用单字节消息和零填充，避免把反序列化错误误认为帧大小错误。
    for len in [268_435_455, 268_435_456] {
        let payload = zstd::encode_all(std::io::repeat(0).take(len), 1).unwrap();
        send.write_all(&(1 + payload.len() as u32).to_le_bytes()).await.unwrap();
        send.write_all(&[1]).await.unwrap();
        send.write_all(&payload).await.unwrap();
    }
    send.finish().unwrap();
    let mut recv = server.accept_uni().await.unwrap();
    assert_eq!(framing::read_msg::<u8>(&mut recv).await.unwrap(), Some(0));
    assert!(matches!(
        framing::read_msg::<u8>(&mut recv).await,
        Err(QuicTransportError::SerializationError(_))
    ));
}

#[tokio::test]
async fn frame_writer_stops_serializing_at_the_limit() {
    struct Oversized;
    impl Serialize for Oversized {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let chunk = "x".repeat(1024 * 1024);
            let mut seq = serializer.serialize_seq(Some(257))?;
            for _ in 0..256 {
                seq.serialize_element(&chunk)?;
            }
            panic!("continued serializing after exceeding the raw frame limit")
        }
    }
    let (_sender, peer) = sender_and_peer().await;
    let mut send = peer.open_uni().await.unwrap();
    assert!(matches!(
        framing::write_msg(&mut send, &Oversized).await,
        Err(QuicTransportError::SerializationError(_))
    ));
}

#[tokio::test]
async fn live_quic_without_control_stream_times_out() {
    use transport::error::TransportError;
    let _ = ring::default_provider().install_default();
    let (server, cert) = quic::bind("[::1]:0".parse().unwrap()).unwrap();
    let mut client = Endpoint::client("[::]:0".parse().unwrap()).unwrap();
    client.set_default_client_config(cert::build_client_config_with_ca(cert.into()).unwrap());
    let connect = client.connect(server.local_addr().unwrap(), "localhost").unwrap();
    let budget = Duration::from_millis(500);
    let (peer, result) = tokio::join!(connect, timeout(LIMIT, quic::accept_connection(&server, budget)));
    let peer = peer.unwrap();
    assert!(matches!(result.unwrap(),Err(TransportError::SetupTimeout(t)) if t==budget));
    timeout(LIMIT, peer.closed()).await.unwrap();
}

#[tokio::test]
async fn no_ack_stream_credit_releases_control_reader_on_setup_timeout() {
    use std::sync::Arc;
    use transport::error::TransportError;
    let _ = ring::default_provider().install_default();
    let (server, cert) = quic::bind("[::1]:0".parse().unwrap()).unwrap();
    let mut client = Endpoint::client("[::]:0".parse().unwrap()).unwrap();
    let mut config = cert::build_client_config_with_ca(cert.into()).unwrap();
    let mut limits = TransportConfig::default();
    limits.max_concurrent_bidi_streams(0u32.into());
    config.transport_config(Arc::new(limits));
    client.set_default_client_config(config);
    let connect = async {
        let peer = client
            .connect(server.local_addr().unwrap(), "localhost")
            .unwrap()
            .await
            .unwrap();
        let (mut send, recv) = peer.open_bi().await.unwrap();
        framing::write_msg(&mut send, &SenderMsg::Handshake(ProtocolHandshake::current()))
            .await
            .unwrap();
        (peer, send, recv)
    };
    let budget = Duration::from_millis(500);
    let ((peer, _send, _recv), result) =
        tokio::join!(connect, timeout(LIMIT, quic::accept_connection(&server, budget)));
    assert!(matches!(result.unwrap(),Err(TransportError::SetupTimeout(t)) if t==budget));
    timeout(LIMIT, peer.closed()).await.unwrap();
}

#[tokio::test]
async fn dropping_receiver_releases_open_file_list_before_data_arrives() {
    let _ = ring::default_provider().install_default();
    let (server, cert) = quic::bind("[::1]:0".parse().unwrap()).unwrap();
    let mut client = Endpoint::client("[::]:0".parse().unwrap()).unwrap();
    client.set_default_client_config(cert::build_client_config_with_ca(cert.into()).unwrap());
    let connect = async {
        let peer = client
            .connect(server.local_addr().unwrap(), "localhost")
            .unwrap()
            .await
            .unwrap();
        let (mut control, reply) = peer.open_bi().await.unwrap();
        framing::write_msg(&mut control, &SenderMsg::Handshake(ProtocolHandshake::current()))
            .await
            .unwrap();
        (peer, control, reply)
    };
    let ((peer, _control, _reply), receiver) = tokio::join!(connect, quic::accept_connection(&server, LIMIT));
    let receiver = receiver.unwrap();
    assert!(matches!(
        timeout(LIMIT, receiver.recv()).await.unwrap(),
        Some(SenderMsg::Handshake(_))
    ));
    let (mut list, _requests) = peer.open_bi().await.unwrap();
    framing::write_msg(&mut list, &SenderMsg::FileListDone { pages: 0, entries: 0 })
        .await
        .unwrap();
    assert!(matches!(
        timeout(LIMIT, receiver.recv()).await.unwrap(),
        Some(SenderMsg::FileListDone { .. })
    ));

    // 模拟会话提前返回。对端保持两条流打开，服务端继续监听。
    drop(receiver);
    timeout(LIMIT, peer.closed()).await.unwrap();
}
