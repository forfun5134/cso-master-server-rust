use crate::{
    managers::server_reply,
    networking::{ServerReply, reader::PacketReader, tcp_client::TCPClient},
};

pub async fn parse_packet_login(client: &mut TCPClient, mut reader: PacketReader) {
    let username = reader.read_string();
    let password_len = reader.read_u8() as usize;
    let password = reader.read_string_len(password_len);
    let hwid_len = reader.read_u8() as usize;
    let is_pc_bang = reader.read_u32() != 0;

    let mut hwid = String::new();
    for _ in 0..hwid_len {
        let byte = reader.read_u8();
        hwid.push_str(&format!("{:02X}", byte));
    }

    log::info!(
        "Client {} sent Login packet: username={}, password={}, hwid={}, is_pc_bang={}",
        client.id(),
        username,
        password,
        hwid,
        is_pc_bang
    );

    server_reply::send(client, ServerReply::InvalidName, &[]).await;
}
