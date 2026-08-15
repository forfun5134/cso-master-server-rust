use futures::FutureExt;
use std::collections::HashMap;
use std::sync::{Arc, atomic::AtomicBool};
use tokio::net::TcpListener;
use tokio::sync::{
    Mutex,
    mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
};

use super::AddressType;

pub struct TCPServer {
    pub run: Arc<AtomicBool>,
    pub listener: TcpListener,
    pub socket: HashMap<u64, Arc<Mutex<super::tcp_client::TCPClient>>>,
    pub mpsc: (UnboundedSender<u64>, UnboundedReceiver<u64>),
    pub counter: u64,
}

impl TCPServer {
    pub async fn new(
        addr: AddressType<'_>,
        port: u16,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let bind_addr = match addr {
            AddressType::Any => format!("0.0.0.0:{}", port),
            AddressType::Address(a) => format!("{}:{}", a, port),
        };

        let listener = TcpListener::bind(bind_addr).await?;
        let run = Arc::new(AtomicBool::new(true));
        let channel = unbounded_channel::<u64>();

        Ok(Self {
            run,
            listener,
            socket: HashMap::new(),
            mpsc: channel,
            counter: 0,
        })
    }

    pub(crate) fn gen_next_id(&mut self) -> u64 {
        let id = self.counter;
        self.counter += 1;
        id
    }

    pub async fn run<F>(
        mut self,
        token: tokio_util::sync::CancellationToken,
        callback: F,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
    where
        F: for<'a> Fn(
                &'a mut super::tcp_client::TCPClient,
            )
                -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>>
            + Send
            + Sync
            + 'static,
    {
        self.run.store(true, std::sync::atomic::Ordering::SeqCst);
        let cb = Arc::new(callback);

        let client_token = tokio_util::sync::CancellationToken::new();

        loop {
            tokio::select! {
                result = self.listener.accept() => {
                    let (socket, _) = result?;
                    let run = self.run.clone();
                    let id = self.gen_next_id();

                    let client = super::tcp_client::TCPClient::create_client(socket, run, id, client_token.child_token());
                    let sender = self.mpsc.0.clone();
                    let cb = cb.clone();

                    log::info!("New client connected: ID={:?}", id);

                    self.socket.insert(id, client.clone());

                    tokio::spawn(async move {
                        let id = {
                            let mut client = client.lock().await;
                            client.id();

                            if let Err(e) = client.send_raw(super::TCP_HANDSHAKE.as_bytes()).await {
                                log::info!("Failed to send handshake to client {}: {:?}", client.id(), e);
                                return;
                            }

                            let result = std::panic::AssertUnwindSafe(cb(&mut client)).catch_unwind().await;
                            if let Err(e) = result {
                                log::info!("Client {} panicked: {:?}", client.id(), e);
                            }

                            client.id()
                        };

                        log::info!("Client {} disconnected", id);

                        let _ = sender.send(id);
                    });
                }

                result = self.mpsc.1.recv() => {
                    if let Some(id) = result {
                        self.socket.remove(&id);
                    }
                }

                _ = token.cancelled() => {
                    self.run.store(false, std::sync::atomic::Ordering::SeqCst);
                    self.socket.clear();

                    break;
                }
            }
        }

        Ok(())
    }
}