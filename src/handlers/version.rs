use crate::networking::{
    PacketID, reader::PacketReader, tcp_client::TCPClient, writer::PacketWriter,
};

pub async fn parse_packet_version(client: &mut TCPClient, mut reader: PacketReader) {
    let launcher_version = reader.read_u8();
    let client_version = reader.read_u16();
    let client_build = reader.read_u32();
    let nar_crc = reader.read_u32();

    log::info!(
        "Client {} sent Version packet: launcher_version={}, client_version={}, client_build={}, nar_crc={}",
        client.id(),
        launcher_version,
        client_version,
        client_build,
        nar_crc
    );

    send_packet_version(client).await;
}

pub async fn send_packet_version(client: &mut TCPClient) {
    let mut writer = PacketWriter::new(PacketID::Version);
    writer.write_u8(0); // 0: Success, 1: Failed, 2: Unknown

    client.send(writer).await.unwrap_or_else(|e| {
        log::info!(
            "Error sending Version packet to client {}: {:?}",
            client.id(),
            e
        );
    });
}
