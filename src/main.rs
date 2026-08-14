use crate::networking::{PacketID, reader::PacketReader, tcp_server::TCPClient, writer::PacketWriter};

pub mod networking;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let cancellation_token = tokio_util::sync::CancellationToken::new();
    let server = networking::tcp_server::Server::<TCPSocket>::new(networking::tcp_server::AddressType::Any, 30002).await?;

    server.run(cancellation_token, pin!(process)).await
}

async fn process(socket: &mut TCPSocket) {
    'read_loop: loop {
        match socket.read().await {
            Ok(size) => {
                if size == 0 {
                    break 'read_loop;
                }

                let packet = match PacketReader::new(socket.data()) {
                    Ok(packet) => packet,
                    Err(e) => {
                        println!("Error parsing packet from client {}: {:?}", socket.id(), e);
                        break 'read_loop;
                    }
                };

                if socket.read_sequence() != packet.sequence() {
                    println!("Sequence mismatch for client {}: expected {}, got {}", socket.id(), socket.read_sequence(), packet.sequence());
                }

                println!("Received packet from client {}: sequence={}, size={}, signature={:?}", socket.id(), packet.sequence(), packet.length(), packet.signature());

                match packet.id() {
                    PacketID::Version => {
                        println!("Received Version packet from client {}", socket.id());

                        let mut writer = PacketWriter::new(PacketID::Version);
                        writer.sequence = socket.write_sequence();
                        writer.write_u8(0);

                        socket.send(&writer.into_bytes()).await.unwrap_or_else(|e| {
                            println!("Error sending packet to client {}: {:?}", socket.id(), e);
                        });
                    }

                    _ => {
                        println!("Received packet with ID: {:?}", packet.id());
                    }
                }
            }
            Err(e) => {
                println!("Error receiving data from client {}: {:?}", socket.id(), e);
                break 'read_loop;
            }
        }
    }
}

const MAX_PACKET_SIZE: usize = 0x100000;

pub struct TCPSocket {
    pub id: u64,
    pub run: std::sync::Arc<std::sync::atomic::AtomicBool>,
    pub socket: tokio::net::TcpStream,
    pub buffer: Vec<u8>,
    pub data: Vec<u8>,
    pub token: tokio_util::sync::CancellationToken,

    pub read_sequence: u8,
    pub write_sequence: u8,
}

impl TCPSocket {
    pub fn read_sequence(&mut self) -> u8 {
        let seq = self.read_sequence;
        self.read_sequence = self.read_sequence.wrapping_add(1);

        seq
    }

    pub fn write_sequence(&mut self) -> u8 {
        let seq = self.write_sequence;
        self.write_sequence = self.write_sequence.wrapping_add(1);

        seq
    }
}

tcp_client!(TCPSocket, |socket, run, id, token| {
    TCPSocket {
        id,
        run,
        socket,
        token,
        buffer: vec![0u8; MAX_PACKET_SIZE],
        data: Vec::new(),

        read_sequence: 1,
        write_sequence: 1,
    }
});