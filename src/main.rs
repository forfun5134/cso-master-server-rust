use crate::networking::{PacketID, tcp_client::TCPClient, tcp_server::TCPServer, udp_server::UDPServer, writer::PacketWriter};

pub mod networking;
pub mod handlers;
pub mod managers;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (_console, mut input_rx) = log::init_console("> ").await;

    let addr = networking::AddressType::Address("127.0.0.1");
    let port = 30002;

    let cancellation_token = tokio_util::sync::CancellationToken::new();
    let tcpserver = TCPServer::new(addr, port).await?;
    let udpserver = UDPServer::new(addr, port).await?;
    
    log::info!("Server is running on {}:{}", addr, port);

    let task_cancellation_token = cancellation_token.clone();
    let main_task = tokio::spawn(async move {
        let tcp_task = tcpserver.run(task_cancellation_token.clone(), pin!(process_tcp));
        let udp_task = udpserver.run(task_cancellation_token, pin!(process_udp));

        tokio::try_join!(tcp_task, udp_task)
    });

    loop {
        match input_rx.recv().await {
            Some(log::ReadEvent::Line(_data)) => {
                // if !cli::handle(_data).await {
                //     break;
                // }
            }
            Some(log::ReadEvent::Interrupted) | None => {
                break;
            }
        }
    }

    cancellation_token.cancel();
    
    match main_task.await {
        Ok(Ok(_)) => {},
        Ok(Err(e)) => log::info!("Server tasks encountered an error: {:?}", e),
        Err(e) => log::info!("Main task panicked: {:?}", e),
    }

    Ok(())
}

#[allow(unused_mut)]
async fn process_udp(mut packet: networking::udp_packet::UDPPacket) {
    log::info!("Received UDP packet from {}: {:?}", packet.endpoint, packet.data);
}

async fn process_tcp(socket: &mut TCPClient) {
    'read_loop: loop {
        match socket.read().await {
            Ok(Some(packet)) => {
                match packet.id() {
                    PacketID::Version => handlers::version::parse_packet_version(socket, packet).await,
                    PacketID::Login => handlers::login::parse_packet_login(socket, packet).await,

                    PacketID::Crypt => {
                        log::info!("Received Crypt packet from client {}", socket.id());

                        socket.set_decrypt_enabled(true);
                        socket.set_encrypt_enabled(true);
                    }

                    _ => {
                        log::info!("Received packet with ID: {:?}", packet.id());
                    }
                }
            }
            Ok(None) => {
                log::info!("Client {} disconnected", socket.id());
                break 'read_loop;
            }
            Err(e) => {
                log::info!("Error receiving data from client {}: {:?}", socket.id(), e);
                break 'read_loop;
            }
        }
    }
}