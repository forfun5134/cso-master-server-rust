use futures::FutureExt;
use std::collections::HashMap;
use std::sync::{atomic::AtomicBool, Arc};
use tokio::net::UdpSocket;
use tokio::sync::{
    mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
    Mutex,
};

#[trait_variant::make(UDPClient: Send + Sync)]
pub trait LocalUDPClient {
    fn create_client(
        socket: Arc<UdpSocket>,
        addr: std::net::SocketAddr,
        rx: UnboundedReceiver<Vec<u8>>,
        run: Arc<AtomicBool>,
        id: u64,
        token: tokio_util::sync::CancellationToken,
    ) -> Arc<Mutex<Self>>;

    fn id(&self) -> u64;
    fn addr(&self) -> std::net::SocketAddr;
    fn is_running(&self) -> bool;
    fn data(&self) -> &[u8];

    async fn send(&mut self, data: &[u8]) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
    async fn read(&mut self) -> Result<usize, Box<dyn std::error::Error + Send + Sync>>;
}

#[macro_export]
macro_rules! udp_client {
    ($client:ty, $new_callback:expr) => {
        // Change `udpserver::` if your module has a different name
        impl UDPClient for $client {
            fn create_client(
                socket: std::sync::Arc<tokio::net::UdpSocket>,
                addr: std::net::SocketAddr,
                rx: tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>,
                run: std::sync::Arc<std::sync::atomic::AtomicBool>,
                id: u64,
                token: tokio_util::sync::CancellationToken,
            ) -> std::sync::Arc<tokio::sync::Mutex<Self>> {
                std::sync::Arc::new(tokio::sync::Mutex::new($new_callback(
                    socket, addr, rx, run, id, token,
                )))
            }

            fn id(&self) -> u64 {
                self.id
            }

            fn addr(&self) -> std::net::SocketAddr {
                self.addr
            }

            fn is_running(&self) -> bool {
                self.run.load(std::sync::atomic::Ordering::SeqCst)
            }

            fn data(&self) -> &[u8] {
                &self.data
            }

            async fn send(
                &mut self,
                data: &[u8],
            ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
                use tokio::time::{timeout, Duration};

                let dur = Duration::from_secs(5);

                // Sending datagrams to the client's specific SocketAddr
                match timeout(dur, self.socket.send_to(data, self.addr)).await {
                    Ok(Ok(_)) => Ok(()),
                    Ok(Err(e)) => Err(Box::new(e)),
                    Err(_) => Err(Box::new(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "send timed out",
                    ))),
                }
            }

            async fn read(&mut self) -> Result<usize, Box<dyn std::error::Error + Send + Sync>> {
                self.data.clear();
                let timeout = tokio::time::Duration::from_secs(5);

                loop {
                    tokio::select! {
                        // In UDP, we read from the internal MPSC channel routed by the server
                        result = tokio::time::timeout(timeout, self.rx.recv()) => {
                            match result {
                                Ok(Some(msg)) => {
                                    self.data.extend_from_slice(&msg);
                                    return Ok(msg.len());
                                }
                                Ok(None) => {
                                    // Channel closed means the server dropped the connection
                                    return Ok(0);
                                }
                                Err(_) => {
                                    // Timeout occurred, loop again to check cancellation
                                    continue;
                                }
                            }
                        }

                        _ = self.token.cancelled() => {
                            return Err(Box::new(std::io::Error::new(
                                std::io::ErrorKind::Interrupted,
                                "Client read cancelled",
                            )));
                        }
                    }
                }
            }
        }
    };
}

const CSO_HANDSHAKE: &str = "~SERVERCONNECTED";

pub enum AddressType<'a> {
    Any,
    Address(&'a str),
}

pub struct Server<C: UDPClient + Send + Sync + 'static> {
    pub run: Arc<AtomicBool>,
    pub socket: Arc<UdpSocket>,
    pub clients: HashMap<std::net::SocketAddr, Arc<Mutex<C>>>,
    pub routing: HashMap<std::net::SocketAddr, UnboundedSender<Vec<u8>>>,
    pub mpsc: (
        UnboundedSender<std::net::SocketAddr>,
        UnboundedReceiver<std::net::SocketAddr>,
    ),
    pub counter: u64,
}

impl<C: UDPClient + Send + Sync> Server<C> {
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
        let channel = unbounded_channel::<std::net::SocketAddr>();

        Ok(Self {
            run,
            socket: Arc::new(socket),
            clients: HashMap::new(),
            routing: HashMap::new(),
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
                &'a mut C,
            )
                -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>>
            + Send
            + Sync
            + 'static,
    {
        self.run.store(true, std::sync::atomic::Ordering::SeqCst);
        let cb = Arc::new(callback);
        let client_token = tokio_util::sync::CancellationToken::new();
        
        let mut buf = vec![0u8; super::UDP_PACKET_MAX_SIZE];

        loop {
            tokio::select! {
                result = self.socket.recv_from(&mut buf) => {
                    match result {
                        Ok((len, addr)) => {
                            if let Some(sender) = self.routing.get(&addr) {
                                // Route incoming datagram to existing client handler
                                let _ = sender.send(buf[..len].to_vec());
                            } else {
                                // Handle completely new peer
                                let id = self.gen_next_id();
                                let (tx, rx) = unbounded_channel::<Vec<u8>>();
                                
                                self.routing.insert(addr, tx.clone());
                                // Forward the very first packet payload that initiated the connection
                                let _ = tx.send(buf[..len].to_vec());

                                let run = self.run.clone();
                                let client = C::create_client(
                                    self.socket.clone(),
                                    addr,
                                    rx,
                                    run,
                                    id,
                                    client_token.child_token(),
                                );

                                println!("New UDP peer connected: ID={:?} Addr={}", id, addr);

                                self.clients.insert(addr, client.clone());

                                let sender_mpsc = self.mpsc.0.clone();
                                let cb = cb.clone();

                                tokio::spawn(async move {
                                    {
                                        let mut client = client.lock().await;

                                        if let Err(e) = client.send(CSO_HANDSHAKE.as_bytes()).await {
                                            println!("Failed to send handshake to client {}: {:?}", client.id(), e);
                                        } else {
                                            let result = std::panic::AssertUnwindSafe(cb(&mut *client)).catch_unwind().await;
                                            if let Err(e) = result {
                                                println!("Client {} panicked: {:?}", client.id(), e);
                                            }
                                        }
                                    }
                                    
                                    // Make sure we unregister the client regardless of early exits or panics.
                                    let _ = sender_mpsc.send(addr);
                                });
                            }
                        }
                        Err(e) => {
                            println!("Error receiving from socket: {:?}", e);
                        }
                    }
                }

                result = self.mpsc.1.recv() => {
                    if let Some(addr) = result {
                        self.routing.remove(&addr);
                        self.clients.remove(&addr);
                    }
                }

                _ = token.cancelled() => {
                    self.run.store(false, std::sync::atomic::Ordering::SeqCst);
                    self.routing.clear();
                    self.clients.clear();
                    break;
                }
            }
        }

        Ok(())
    }
}