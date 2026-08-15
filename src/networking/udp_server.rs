use futures::FutureExt;
use std::sync::{Arc, atomic::AtomicBool};
use tokio::net::UdpSocket;
use tokio::sync::{
    mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
};

use crate::networking::udp_packet::UDPPacket;

use super::AddressType;

pub struct UDPServer {
    pub run: Arc<AtomicBool>,
    pub socket: Arc<UdpSocket>,
    pub senders: (
        Arc<UnboundedSender<UDPPacket>>,
        UnboundedReceiver<UDPPacket>,
    ),
    pub counter: u64,
}

impl UDPServer {
    pub async fn new(
        addr: AddressType<'_>,
        port: u16,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let bind_addr = match addr {
            AddressType::Any => format!("0.0.0.0:{}", port),
            AddressType::Address(a) => format!("{}:{}", a, port),
        };

        let socket = UdpSocket::bind(bind_addr).await?;
        let run = Arc::new(AtomicBool::new(true));
        let (sender, receiver) = unbounded_channel::<UDPPacket>();

        Ok(Self {
            run,
            socket: Arc::new(socket),
            senders: (Arc::new(sender), receiver),
            counter: 0,
        })
    }

    pub async fn run<F>(
        mut self,
        token: tokio_util::sync::CancellationToken,
        callback: F,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
    where
        F: Fn(UDPPacket) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
            + Send
            + Sync
            + 'static,
    {
        self.run.store(true, std::sync::atomic::Ordering::SeqCst);
        let cb = Arc::new(callback);

        let mut buf = vec![0u8; super::UDP_PACKET_MAX_SIZE];

        loop {
            tokio::select! {
                result = self.socket.recv_from(&mut buf) => {
                    match result {
                        Ok((len, addr)) => {
                            let cb = cb.clone();
                            let sender = self.senders.0.clone();

                            let packet = UDPPacket::new(sender, addr, buf[..len].to_vec());

                            tokio::spawn(async move {
                                let result = std::panic::AssertUnwindSafe(cb(packet)).catch_unwind().await;
                                if let Err(e) = result {
                                    log::info!("UDP packet processing panicked for {}: {:?}", addr, e);
                                }
                            });
                        }
                        Err(e) => {
                            log::info!("Error receiving from socket: {:?}", e);
                        }
                    }
                }

                result = self.senders.1.recv() => {
                    if let Some(packet) = result {
                        if let Err(e) = self.socket.send_to(&packet.data, packet.endpoint).await {
                            log::info!("UDP: Error sending to {}: {:?}", packet.endpoint, e);
                        }
                    }
                }

                _ = token.cancelled() => {
                    self.run.store(false, std::sync::atomic::Ordering::SeqCst);
                    break;
                }
            }
        }

        Ok(())
    }
}
