use super::{PacketID, TCP_PACKET_HEADER_SIZE};

pub struct PacketReader {
    pub signature: u8,
    pub sequence: u8,
    pub length: u16,
    pub id: PacketID,
    pub data: Vec<u8>,
    pub offset: usize,
}

impl PacketReader {
    pub fn new(raw_data: &[u8]) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        if raw_data.len() < TCP_PACKET_HEADER_SIZE {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Packet too short",
            )));
        }

        let signature = raw_data[0];
        let sequence = raw_data[1];
        let length = u16::from_le_bytes([raw_data[2], raw_data[3]]);

        let (id, data) = if raw_data.len() > 4 {
            let id = raw_data[4];

            let buffer = &raw_data[TCP_PACKET_HEADER_SIZE + 1..];
            let data = buffer.to_vec();

            (id, data)
        } else {
            (0, vec![])
        };

        Ok(Self {
            signature,
            sequence,
            length,
            id: PacketID::from(id),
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

    pub fn id(&self) -> PacketID {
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

    pub fn read_string(&mut self) -> String {
        let mut string_bytes = Vec::new();

        while self.offset < self.data.len() {
            let byte = self.data[self.offset];
            self.offset += 1;

            if byte == 0 {
                break;
            }

            string_bytes.push(byte);
        }

        String::from_utf8_lossy(&string_bytes).to_string()
    }

    pub fn read_string_len(&mut self, length: usize) -> String {
        let string_bytes = self.read_bytes(length);
        String::from_utf8_lossy(&string_bytes).to_string()
    }
}