//! QUIC Receiver 侧传输实现

// 标准库
use std::net::SocketAddr;
use std::time::Duration;
use tokio::time::timeout;

// 外部 crate
use async_trait::async_trait;
use tokio::sync::Mutex;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::JoinHandle;
use tracing::info;

// 内部模块
use super::cert;
use super::error::QuicTransportError;
use super::mux::{self, Incoming};
use crate::error::{Result, TransportError};
use crate::message::{ReceiverMsg, SenderMsg};
use crate::traits::ReceiverTransport;

/// QUIC Receiver 侧传输
///
/// 与 Sender 之间建立 4 条 bidirectional stream 做多路复用（控制 / 文件列表 /
/// 数据 / ack+进度，见 `quic::mux`），大文件数据流不再阻塞 progress/ack 等控制消息：
/// - `recv()` 从统一的 fan-in channel 读取（各 stream 由独立后台 task 读帧后转发进来）
/// - `send()` 按 `ReceiverMsg` variant 路由到对应物理 stream
pub struct QuicReceiverTransport {
    conn: quinn::Connection,
    send_streams: Vec<Mutex<mux::StreamSlot>>,
    incoming_rx: Mutex<UnboundedReceiver<Incoming>>,
    reader_tasks: Vec<JoinHandle<()>>,
}

impl Drop for QuicReceiverTransport {
    fn drop(&mut self) {
        for handle in &self.reader_tasks {
            handle.abort();
        }
    }
}

/// 生成自签名证书并 bind 一个 QUIC endpoint，立即返回（不等待任何连接）
///
/// 返回 `(Endpoint, cert_der)`：`cert_der` 是服务端自签名证书的 DER 字节。
///
/// 调用方应在此之后**立即**把 `cert_der` 写入文件供 Sender 侧 `--tls-server-cert` 校验，
/// 再调用 [`accept_connection`] 等待 Sender 连接进来。若把写证书文件放在
/// `accept_connection` 之后，会形成死锁：Sender 在发起连接前必须先读到证书文件，
/// 而 Receiver 却要等一个连接建立后才写文件。
pub fn bind(listen_addr: SocketAddr) -> Result<(quinn::Endpoint, Vec<u8>)> {
    let (certs, key) = cert::generate_self_signed(&[])?;

    // 在 certs 被 build_server_config 消费前，先保存 DER 字节
    let cert_der: Vec<u8> = certs[0].as_ref().to_vec();

    let server_config = cert::build_server_config(certs, key)?;

    let endpoint =
        quinn::Endpoint::server(server_config, listen_addr).map_err(|source| QuicTransportError::IoError {
            stage: "bind server endpoint",
            source,
        })?;

    let local_addr = local_addr(&endpoint)?;
    info!("[QUIC Receiver] Listening on {}", local_addr);

    Ok((endpoint, cert_der))
}

/// 在已 bind 的 endpoint 上等待并接受一个 QUIC 连接
pub async fn accept_connection(endpoint: &quinn::Endpoint, budget: Duration) -> Result<QuicReceiverTransport> {
    let incoming = endpoint.accept().await.ok_or(TransportError::ChannelClosed)?;

    // 等待首个客户端不计时。连接到达后，TLS 和首条控制流共享建连预算。
    timeout(budget, async {
        let conn = incoming.await.map_err(|source| QuicTransportError::ConnectionError {
            stage: "server handshake",
            source,
        })?;

        info!("[QUIC Receiver] Accepted connection from {}", conn.remote_address());

        let (send_streams, incoming_rx, reader_tasks) = mux::receiver_setup(&conn).await?;

        Ok(QuicReceiverTransport {
            conn,
            send_streams,
            incoming_rx: Mutex::new(incoming_rx),
            reader_tasks,
        })
    })
    .await
    .map_err(|_| TransportError::SetupTimeout(budget))?
}

/// 获取 Endpoint 监听的实际地址（用于测试时获取随机端口）
pub fn local_addr(endpoint: &quinn::Endpoint) -> Result<SocketAddr> {
    endpoint.local_addr().map_err(|source| {
        QuicTransportError::IoError {
            stage: "query listening address",
            source,
        }
        .into()
    })
}

#[async_trait]
impl ReceiverTransport for QuicReceiverTransport {
    async fn closed(&self) {
        self.conn.closed().await;
    }

    async fn recv(&self) -> Option<SenderMsg> {
        let mut rx = self.incoming_rx.lock().await;
        rx.recv().await.map(Incoming::into_msg)
    }

    async fn send(&self, msg: ReceiverMsg) -> Result<()> {
        let kind = mux::receiver_stream_kind(&msg);
        mux::send_routed(&self.send_streams, kind, &msg).await
    }

    async fn close(&self) -> Result<()> {
        self.conn.close(0u32.into(), b"done");
        for handle in &self.reader_tasks {
            handle.abort();
        }
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::{QuicTransportError, TransportError, accept_connection, bind};
    use crate::directory::DirPageResult;
    use crate::message::{ProtocolHandshake, ReceiverMsg, SenderMsg};
    use crate::quic::connect;
    use crate::traits::{ReceiverTransport, SenderTransport};
    use quinn::ConnectionError;
    use rustls::crypto::ring;
    use std::time::Duration;
    use tokio::task::yield_now;
    use tokio::time::timeout;

    #[tokio::test]
    async fn stalled_inventory_bounds_read_ahead_and_allows_data_and_ack() {
        let _ = ring::default_provider().install_default();
        let (server, cert) = bind("[::1]:0".parse().unwrap()).unwrap();
        let addr = server.local_addr().unwrap();
        let limit = Duration::from_secs(3);
        timeout(limit, async {
            let (receiver, sender) = tokio::join!(accept_connection(&server, limit), async {
                let sender = connect(addr, "localhost", Some(cert.into())).await.unwrap();
                sender
                    .send(SenderMsg::Handshake(ProtocolHandshake::current()))
                    .await
                    .unwrap();
                sender
            });
            let receiver = receiver.unwrap();
            assert!(matches!(receiver.recv().await, Some(SenderMsg::Handshake(_))));
            for ndx_start in 0..32 {
                sender
                    .send(SenderMsg::FilePage(DirPageResult {
                        dir_path: ndx_start.to_string(),
                        ndx_start,
                        files: vec![],
                        subdirs: vec![],
                        gap_ndx: ndx_start,
                    }))
                    .await
                    .unwrap();
            }
            // 第一页已入队，模拟应用层等待磁盘。数据和反向回执仍须独立推进。
            while receiver.incoming_rx.lock().await.is_empty() {
                yield_now().await;
            }
            sender.send(SenderMsg::TransferDone).await.unwrap();
            receiver.send(ReceiverMsg::AllDone).await.unwrap();
            assert!(matches!(sender.recv().await, Some(ReceiverMsg::AllDone)));
            while receiver.incoming_rx.lock().await.len() < 2 {
                yield_now().await;
            }
            assert_eq!(receiver.incoming_rx.lock().await.len(), 2);
            assert!(matches!(receiver.recv().await, Some(SenderMsg::FilePage(page)) if page.ndx_start == 0));
            assert!(matches!(receiver.recv().await, Some(SenderMsg::TransferDone)));
            for expected in 1..32 {
                assert!(matches!(receiver.recv().await, Some(SenderMsg::FilePage(page)) if page.ndx_start == expected));
            }
            sender
                .send(SenderMsg::FileListDone { pages: 32, entries: 0 })
                .await
                .unwrap();
            while receiver.incoming_rx.lock().await.is_empty() {
                yield_now().await;
            }
            sender.close().await.unwrap();
            receiver.closed().await;
            while receiver.reader_tasks.iter().any(|task| !task.is_finished()) {
                yield_now().await;
            }
            assert!(matches!(
                receiver.recv().await,
                Some(SenderMsg::FileListDone { pages: 32, entries: 0 })
            ));
            assert!(receiver.recv().await.is_none());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn bind_failure_retains_server_stage_and_io_cause() -> std::io::Result<()> {
        let _ = ring::default_provider().install_default();
        let occupied = std::net::UdpSocket::bind("[::1]:0")?;
        assert!(
            matches!(bind(occupied.local_addr()?), Err(TransportError::Quic(QuicTransportError::IoError {stage: "bind server endpoint", source})) if source.kind() == std::io::ErrorKind::AddrInUse)
        );
        Ok(())
    }

    #[tokio::test]
    async fn certificate_name_failure_retains_client_handshake_cause() {
        let _ = ring::default_provider().install_default();
        let (server, cert) = bind("[::1]:0".parse().unwrap()).unwrap();
        let limit = Duration::from_secs(3);
        let address = server.local_addr().unwrap();
        let (result, _) = timeout(limit, async {
            tokio::join!(
                connect(address, "wrong.invalid", Some(cert.into())),
                accept_connection(&server, limit)
            )
        })
        .await
        .unwrap();
        assert!(matches!(
            result,
            Err(TransportError::Quic(QuicTransportError::ConnectionError {
                stage: "client handshake",
                source: ConnectionError::TransportError(_)
            }))
        ));
    }
}
