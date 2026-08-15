use crate::networking::{PacketID, tcp_client::TCPClient, tcp_server::TCPServer, udp_server::UDPServer, writer::PacketWriter};

pub mod networking;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let addr = networking::AddressType::Address("127.0.0.1");
    let port = 30002;

    let cancellation_token = tokio_util::sync::CancellationToken::new();
    let tcpserver = TCPServer::new(addr, port).await?;
    let udpserver = UDPServer::new(addr, port).await?;
    
    println!("Server is running on {}:{}", addr, port);

    tokio::try_join!(
        tcpserver.run(cancellation_token.clone(), pin!(process_tcp)),
        udpserver.run(cancellation_token, pin!(process_udp)),
    )?;

    Ok(())
}

#[allow(unused_mut)]
async fn process_udp(mut packet: networking::udp_packet::UDPPacket) {
    println!("Received UDP packet from {}: {:?}", packet.endpoint, packet.data);
}

async fn process_tcp(socket: &mut TCPClient) {
    'read_loop: loop {
        match socket.read().await {
            Ok(Some(packet)) => {
                match packet.id() {
                    PacketID::Version => {
                        println!("Received Version packet from client {}", socket.id());

                        let mut writer = PacketWriter::new(PacketID::Version);
                        writer.write_u8(0);

                        socket.send(writer).await.unwrap_or_else(|e| {
                            println!("Error sending packet to client {}: {:?}", socket.id(), e);
                        });
                    }

                    PacketID::Login => {
                        println!("Received Login packet from client {}", socket.id());

                        if socket.setup_encrypt_cipher(networking::tcp_client::CipherMethod::RC4_40).is_ok() {

                        }
                    }

                    PacketID::Crypt => {
                        println!("Received Crypt packet from client {}", socket.id());

                        socket.set_decrypt_enabled(true);
                        socket.set_encrypt_enabled(true);
                    }

                    _ => {
                        println!("Received packet with ID: {:?}", packet.id());
                    }
                }
            }
            Ok(None) => {
                println!("Client {} disconnected", socket.id());
                break 'read_loop;
            }
            Err(e) => {
                println!("Error receiving data from client {}: {:?}", socket.id(), e);
                break 'read_loop;
            }
        }
    }
}