use crate::networking::{PacketID, ServerReply, tcp_client::TCPClient, writer::PacketWriter};

pub async fn send(client: &mut TCPClient, r#type: ServerReply, messages: &[&str]) {
    let mut writer = PacketWriter::new(PacketID::Reply);
    writer.write_u8(r#type as u8);
    writer.write_string("");

    for message in messages {
        writer.write_string(message);
    }

    client.send(writer).await.unwrap_or_else(|e| {
        log::info!(
            "Error sending ServerReply packet to client {}: {:?}",
            client.id(),
            e
        );
    });
}