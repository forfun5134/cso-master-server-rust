use futures::FutureExt;
use std::collections::HashMap;
use std::sync::{Arc, atomic::AtomicBool};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{
    Mutex,
    mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
};

#[trait_variant::make(TCPClient: Send + Sync)]
pub trait LocalTCPClient {
    fn create_client(
        socket: TcpStream,
        run: Arc<AtomicBool>,
        id: u64,
        token: tokio_util::sync::CancellationToken,
    ) -> Arc<Mutex<Self>>;
    fn id(&self) -> u64;
    fn is_running(&self) -> bool;
    fn data(&self) -> &[u8];

    async fn send(&mut self, data: &[u8]) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
    async fn read(&mut self) -> Result<usize, Box<dyn std::error::Error + Send + Sync>>;
}

#[macro_export]
macro_rules! tcp_client {
    ($client:ty, $new_callback:expr) => {
        impl networking::tcp_server::TCPClient for $client {
            fn create_client(
                socket: tokio::net::TcpStream,
                run: std::sync::Arc<std::sync::atomic::AtomicBool>,
                id: u64,
                token: tokio_util::sync::CancellationToken,
            ) -> std::sync::Arc<tokio::sync::Mutex<Self>> {
                std::sync::Arc::new(tokio::sync::Mutex::new($new_callback(socket, run, id, token)))
            }

            fn id(&self) -> u64 {
                self.id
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
                use tokio::io::AsyncWriteExt;
                use tokio::time::{timeout, Duration};

                let dur = Duration::from_secs(5);

                match timeout(dur, self.socket.write_all(data)).await {
                    Ok(Ok(())) => Ok(()),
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
                        // Timeout used, since .readable() might hang forever
                        // if the client disconnects without closing the connection properly.
                        // like client crashes, or network issues, etc.
                        result = tokio::time::timeout(timeout, self.socket.readable()) => {
                            match result {
                                Ok(Ok(())) => {
                                    match self.socket.try_read(&mut self.buffer) {
                                        Ok(0) => {
                                            // Connection closed by client.
                                            return Ok(0);
                                        }
                                        Ok(n) => {
                                            self.data.extend_from_slice(&self.buffer[..n]);
                                        }
                                        Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                                            // No more data to read.
                                            break;
                                        }
                                        Err(e) => {
                                            return Err(Box::new(e));
                                        }
                                    }
                                }
                                Ok(Err(e)) => {
                                    return Err(Box::new(e));
                                }
                                Err(_) => {
                                    continue // Timeout occurred, continue to the next iteration to check for cancellation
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

                Ok(self.data.len())
            }
        }
    };
}

pub enum AddressType<'a> {
    Any,
    Address(&'a str),
}

pub struct Server<C: TCPClient + Send + Sync + 'static> {
    pub run: Arc<AtomicBool>,
    pub listener: TcpListener,
    pub socket: HashMap<u64, Arc<Mutex<C>>>,
    pub mpsc: (UnboundedSender<u64>, UnboundedReceiver<u64>),
    pub counter: u64,
}

impl<C: TCPClient + Send + Sync> Server<C> {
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

        loop {
            tokio::select! {
                result = self.listener.accept() => {
                    let (socket, _) = result?;
                    let run = self.run.clone();
                    let id = self.gen_next_id();

                    let client = C::create_client(socket, run, id, client_token.child_token());
                    let sender = self.mpsc.0.clone();
                    let cb = cb.clone();

                    println!("New client connected: ID={:?}", id);

                    self.socket.insert(id, client.clone());

                    tokio::spawn(async move {
                        let id = {
                            let mut client = client.lock().await;
                            client.id();

                            if let Err(e) = client.send(super::TCP_HANDSHAKE.as_bytes()).await {
                                println!("Failed to send handshake to client {}: {:?}", client.id(), e);
                                return;
                            }

                            let result = std::panic::AssertUnwindSafe(cb(&mut client)).catch_unwind().await;
                            if let Err(e) = result {
                                println!("Client {} panicked: {:?}", client.id(), e);
                            }

                            client.id()
                        };

                        println!("Client {} disconnected", id);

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

pub struct Packet {
    pub signature: u8,
    pub sequence: u8,
    pub length: u16,
    pub id: u32,
    pub data: Vec<u8>,
    pub offset: usize,
}

impl Packet {
    pub fn new(raw_data: &[u8]) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        if raw_data.len() < super::TCP_PACKET_HEADER_SIZE {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Packet too short",
            )));
        }

        let signature = raw_data[0];
        let sequence = raw_data[1];
        let length = u16::from_le_bytes([raw_data[2], raw_data[3]]);

        let (id, data) = if raw_data.len() > 4 {
            let id = raw_data[5];

            let buffer = &raw_data[super::TCP_PACKET_HEADER_SIZE + 1..];
            let data = buffer.to_vec();

            (id, data)
        } else {
            (0, vec![])
        };

        Ok(Self {
            signature,
            sequence,
            length,
            id: id as u32,
            data,
            offset: 0,
        })
    }

    pub fn signature(&self) -> u8 {
        self.signature
    }

    pub fn sequence(&self) -> u8 {
        self.sequence
    }

    pub fn id(&self) -> u32 {
        self.id
    }

    pub fn length(&self) -> u16 {
        self.length
    }

    pub fn read_i8(&mut self) -> i8 {
        if self.offset >= self.data.len() {
            return 0;
        }

        let value = self.data[self.offset] as i8;
        self.offset += 1;
        value
    }

    pub fn read_u8(&mut self) -> u8 {
        if self.offset >= self.data.len() {
            return 0;
        }

        let value = self.data[self.offset];
        self.offset += 1;
        value
    }

    pub fn read_i16(&mut self) -> i16 {
        if self.offset + 1 >= self.data.len() {
            return 0;
        }

        let value = i16::from_le_bytes([self.data[self.offset], self.data[self.offset + 1]]);
        self.offset += 2;
        value
    }

    pub fn read_u16(&mut self) -> u16 {
        if self.offset + 1 >= self.data.len() {
            return 0;
        }

        let value = u16::from_le_bytes([self.data[self.offset], self.data[self.offset + 1]]);
        self.offset += 2;
        value
    }

    pub fn read_i32(&mut self) -> i32 {
        if self.offset + 3 >= self.data.len() {
            return 0;
        }

        let value = i32::from_le_bytes([
            self.data[self.offset],
            self.data[self.offset + 1],
            self.data[self.offset + 2],
            self.data[self.offset + 3],
        ]);
        self.offset += 4;
        value
    }

    pub fn read_u32(&mut self) -> u32 {
        if self.offset + 3 >= self.data.len() {
            return 0;
        }

        let value = u32::from_le_bytes([
            self.data[self.offset],
            self.data[self.offset + 1],
            self.data[self.offset + 2],
            self.data[self.offset + 3],
        ]);
        self.offset += 4;
        value
    }

    pub fn read_i64(&mut self) -> i64 {
        if self.offset + 7 >= self.data.len() {
            return 0;
        }

        let value = i64::from_le_bytes([
            self.data[self.offset],
            self.data[self.offset + 1],
            self.data[self.offset + 2],
            self.data[self.offset + 3],
            self.data[self.offset + 4],
            self.data[self.offset + 5],
            self.data[self.offset + 6],
            self.data[self.offset + 7],
        ]);
        self.offset += 8;
        value
    }

    pub fn read_u64(&mut self) -> u64 {
        if self.offset + 7 >= self.data.len() {
            return 0;
        }

        let value = u64::from_le_bytes([
            self.data[self.offset],
            self.data[self.offset + 1],
            self.data[self.offset + 2],
            self.data[self.offset + 3],
            self.data[self.offset + 4],
            self.data[self.offset + 5],
            self.data[self.offset + 6],
            self.data[self.offset + 7],
        ]);
        self.offset += 8;
        value
    }

    pub fn read_bytes(&mut self, length: usize) -> Vec<u8> {
        if self.offset + length > self.data.len() {
            return vec![];
        }

        let value = self.data[self.offset..self.offset + length].to_vec();
        self.offset += length;
        value
    }
}