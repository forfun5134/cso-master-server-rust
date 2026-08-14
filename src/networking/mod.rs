pub mod tcp_server;
pub mod udp_server;

#[macro_export]
macro_rules! pin {
    ($callback:ident) => {{
        |client| {
            Box::pin(async move {
                $callback(client).await;
            })
        }
    }};
}

const UDP_CLIENT_PACKET_SIGNATURE: u8 = b'W';
const UDP_RELAY_PACKET_SIGNATURE: u8 = b'Y';
const UDP_PING_PACKET_SIGNATURE: u8 = b'`';
const UDP_SERVER_PACKET_SIGNATURE: u8 = b'Z';
const UDP_PACKET_MAX_SIZE: usize = 4010;
const UDP_CLIENT_HEARTBEAT_TIMEOUT: u64 = 15;
const UDP_SERVER_HEARTBEAT_TIMEOUT: u64 = 3;

const TCP_HANDSHAKE: &str = "~SERVERCONNECTED\n\0";
const TCP_PACKET_SIGNATURE: u8 = b'U';
const TCP_PACKET_HEADER_SIZE: usize = 4;
const TCP_PACKET_MAX_SIZE: usize = 0x10000;
const KEY_SIZE: usize = 32;
const BLOCK_SIZE: usize = 32;