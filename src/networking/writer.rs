use super::{PacketID, TCP_PACKET_SIGNATURE};

pub struct PacketWriter {
    pub signature: u8,
    pub sequence: u8,
    pub id: PacketID,
    pub data: Vec<u8>,
}

impl PacketWriter {
    pub fn new(id: PacketID) -> Self {
        Self {
            signature: TCP_PACKET_SIGNATURE,
            sequence: 0,
            id,
            data: Vec::new(),
        }
    }

    pub fn write_i8(&mut self, value: i8) {
        self.data.push(value as u8);
    }

    pub fn write_u8(&mut self, value: u8) {
        self.data.push(value);
    }

    pub fn write_i16(&mut self, value: i16) {
        self.data.extend_from_slice(&value.to_le_bytes());
    }

    pub fn write_u16(&mut self, value: u16) {
        self.data.extend_from_slice(&value.to_le_bytes());
    }

    pub fn write_i32(&mut self, value: i32) {
        self.data.extend_from_slice(&value.to_le_bytes());
    }

    pub fn write_u32(&mut self, value: u32) {
        self.data.extend_from_slice(&value.to_le_bytes());
    }

    pub fn write_i64(&mut self, value: i64) {
        self.data.extend_from_slice(&value.to_le_bytes());
    }

    pub fn write_u64(&mut self, value: u64) {
        self.data.extend_from_slice(&value.to_le_bytes());
    }

    pub fn write_bytes(&mut self, bytes: &[u8]) {
        self.data.extend_from_slice(bytes);
    }

    pub fn write_string(&mut self, value: &str) {
        self.data.extend_from_slice(value.as_bytes());
        self.data.push(0); // Null-terminated string
    }

    pub fn into_bytes(self) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.push(self.signature);
        bytes.push(self.sequence);

        let length = (self.data.len() + 1) as u16;
        bytes.extend_from_slice(&length.to_le_bytes());

        bytes.push(self.id.into());
        bytes.extend_from_slice(&self.data);
        bytes
    }
}