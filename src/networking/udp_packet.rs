use std::sync::Arc;

use tokio::sync::mpsc::UnboundedSender;

pub struct UDPPacket {
    pub sender: Arc<UnboundedSender<UDPPacket>>,
    pub endpoint: std::net::SocketAddr,
    pub data: Vec<u8>,

    read_offset: usize,
    write_offset: usize,
}

impl UDPPacket {
    pub fn new(sender: Arc<UnboundedSender<UDPPacket>>, endpoint: std::net::SocketAddr, data: Vec<u8>) -> Self {
        Self { sender, endpoint, data, read_offset: 0, write_offset: 0 }
    }

    pub fn send(self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Arc::clone(&self.sender).send(self).map_err(|e| {
            Box::new(std::io::Error::new(
                std::io::ErrorKind::Other,
                format!("Failed to send packet: {}", e),
            )) as Box<dyn std::error::Error + Send + Sync>
        })
    }

    pub fn string(&self, le: bool) -> String {
        if le {
            String::from_utf8_lossy(&self.data).to_string()
        } else {
            String::from_utf8_lossy(&self.data.iter().rev().cloned().collect::<Vec<u8>>()).to_string()
        }
    }

    pub fn bytes(&self, le: bool) -> Vec<u8> {
        if le {
            self.data.clone()
        } else {
            self.data.iter().rev().cloned().collect::<Vec<u8>>()
        }
    }

    pub fn byte_str(&self, le: bool) -> String {
        let mut result = String::new();
        if le {
            for byte in &self.data {
                result.push_str(&format!("{:02x} ", byte));
            }
        } else {
            for byte in self.data.iter().rev() {
                result.push_str(&format!("{:02x} ", byte));
            }
        }
        result
    }

    pub fn set_read_offset(&mut self, offset: usize) {
        self.read_offset = offset;
    }

    pub fn get_read_offset(&self) -> usize {
        self.read_offset
    }

    pub fn set_write_offset(&mut self, offset: usize) {
        self.write_offset = offset;
    }

    pub fn get_write_offset(&self) -> usize {
        self.write_offset
    }

    pub fn write_bytes<T: Into<Vec<u8>>>(&mut self, val: T, le: bool) {
        let bytes = val.into();
        if le {
            for byte in bytes {
                self.data.insert(self.write_offset, byte);
                self.write_offset += 1;
            }
        } else {
            for (_, byte) in bytes.iter().enumerate().rev() {
                self.data.insert(self.write_offset, *byte);
                self.write_offset += 1;
            }
        }
    }

    pub fn write_bool(&mut self, val: bool) {
        self.data.insert(self.write_offset, if val { 1 } else { 0 });
        self.write_offset += 1;
    }

    pub fn write_i8(&mut self, val: i8) {
        self.data.insert(self.write_offset, val as u8);
        self.write_offset += 1;
    }

    pub fn write_u8(&mut self, val: u8) {
        self.data.insert(self.write_offset, val);
        self.write_offset += 1;
    }

    pub fn write_i16_le(&mut self, val: i16) {
        for byte in val.to_le_bytes().iter() {
            self.data.insert(self.write_offset, *byte);
            self.write_offset += 1;
        }
    }

    pub fn write_i16_be(&mut self, val: i16) {
        for byte in val.to_be_bytes().iter() {
            self.data.insert(self.write_offset, *byte);
            self.write_offset += 1;
        }
    }

    pub fn write_u16_le(&mut self, val: u16) {
        for byte in val.to_le_bytes().iter() {
            self.data.insert(self.write_offset, *byte);
            self.write_offset += 1;
        }
    }

    pub fn write_u16_be(&mut self, val: u16) {
        for byte in val.to_be_bytes().iter() {
            self.data.insert(self.write_offset, *byte);
            self.write_offset += 1;
        }
    }

    pub fn write_i32_le(&mut self, val: i32) {
        for byte in val.to_le_bytes().iter() {
            self.data.insert(self.write_offset, *byte);
            self.write_offset += 1;
        }
    }

    pub fn write_i32_be(&mut self, val: i32) {
        for byte in val.to_be_bytes().iter() {
            self.data.insert(self.write_offset, *byte);
            self.write_offset += 1;
        }
    }

    pub fn write_u32_le(&mut self, val: u32) {
        for byte in val.to_le_bytes().iter() {
            self.data.insert(self.write_offset, *byte);
            self.write_offset += 1;
        }
    }

    pub fn write_u32_be(&mut self, val: u32) {
        for byte in val.to_be_bytes().iter() {
            self.data.insert(self.write_offset, *byte);
            self.write_offset += 1;
        }
    }

    pub fn write_i64_le(&mut self, val: i64) {
        for byte in val.to_le_bytes().iter() {
            self.data.insert(self.write_offset, *byte);
            self.write_offset += 1;
        }
    }

    pub fn write_i64_be(&mut self, val: i64) {
        for byte in val.to_be_bytes().iter() {
            self.data.insert(self.write_offset, *byte);
            self.write_offset += 1;
        }
    }

    pub fn write_u64_le(&mut self, val: u64) {
        for byte in val.to_le_bytes().iter() {
            self.data.insert(self.write_offset, *byte);
            self.write_offset += 1;
        }
    }

    pub fn write_u64_be(&mut self, val: u64) {
        for byte in val.to_be_bytes().iter() {
            self.data.insert(self.write_offset, *byte);
            self.write_offset += 1;
        }
    }

    pub fn write_f32_le(&mut self, val: f32) {
        for byte in val.to_le_bytes().iter() {
            self.data.insert(self.write_offset, *byte);
            self.write_offset += 1;
        }
    }

    pub fn write_f32_be(&mut self, val: f32) {
        for byte in val.to_be_bytes().iter() {
            self.data.insert(self.write_offset, *byte);
            self.write_offset += 1;
        }
    }

    pub fn write_f64_le(&mut self, val: f64) {
        for byte in val.to_le_bytes().iter() {
            self.data.insert(self.write_offset, *byte);
            self.write_offset += 1;
        }
    }

    pub fn write_f64_be(&mut self, val: f64) {
        for byte in val.to_be_bytes().iter() {
            self.data.insert(self.write_offset, *byte);
            self.write_offset += 1;
        }
    }

    pub fn write_string(&mut self, val: &str) {
        for byte in val.as_bytes() {
            self.data.insert(self.write_offset, *byte);
            self.write_offset += 1;
        }
        self.data.insert(self.write_offset, 0);
        self.write_offset += 1;
    }

    pub fn read_bytes(&mut self, len: usize, le: bool) -> Vec<u8> {
        if self.read_offset + len > self.data.len() {
            return Vec::new();
        }
        let mut result = self.data[self.read_offset..self.read_offset + len].to_vec();
        if !le {
            result.reverse();
        }
        self.read_offset += len;
        result
    }

    pub fn read_bool(&mut self) -> bool {
        if self.read_offset >= self.data.len() {
            return false;
        }
        let result = self.data[self.read_offset] != 0;
        self.read_offset += 1;
        result
    }

    pub fn read_i8(&mut self) -> i8 {
        if self.read_offset >= self.data.len() {
            return 0;
        }
        let result = self.data[self.read_offset] as i8;
        self.read_offset += 1;
        result
    }

    pub fn read_u8(&mut self) -> u8 {
        if self.read_offset >= self.data.len() {
            return 0;
        }
        let result = self.data[self.read_offset];
        self.read_offset += 1;
        result
    }

    pub fn read_i16_le(&mut self) -> i16 {
        let bytes = self.read_bytes(2, true);
        if bytes.len() < 2 { return 0; }
        i16::from_le_bytes([bytes[0], bytes[1]])
    }

    pub fn read_i16_be(&mut self) -> i16 {
        let bytes = self.read_bytes(2, false);
        if bytes.len() < 2 { return 0; }
        i16::from_be_bytes([bytes[0], bytes[1]])
    }

    pub fn read_u16_le(&mut self) -> u16 {
        let bytes = self.read_bytes(2, true);
        if bytes.len() < 2 { return 0; }
        u16::from_le_bytes([bytes[0], bytes[1]])
    }

    pub fn read_u16_be(&mut self) -> u16 {
        let bytes = self.read_bytes(2, false);
        if bytes.len() < 2 { return 0; }
        u16::from_be_bytes([bytes[0], bytes[1]])
    }

    pub fn read_i32_le(&mut self) -> i32 {
        let bytes = self.read_bytes(4, true);
        if bytes.len() < 4 { return 0; }
        i32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
    }

    pub fn read_i32_be(&mut self) -> i32 {
        let bytes = self.read_bytes(4, false);
        if bytes.len() < 4 { return 0; }
        i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
    }

    pub fn read_u32_le(&mut self) -> u32 {
        let bytes = self.read_bytes(4, true);
        if bytes.len() < 4 { return 0; }
        u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
    }

    pub fn read_u32_be(&mut self) -> u32 {
        let bytes = self.read_bytes(4, false);
        if bytes.len() < 4 { return 0; }
        u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
    }

    pub fn read_i64_le(&mut self) -> i64 {
        let bytes = self.read_bytes(8, true);
        if bytes.len() < 8 { return 0; }
        i64::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7]])
    }

    pub fn read_i64_be(&mut self) -> i64 {
        let bytes = self.read_bytes(8, false);
        if bytes.len() < 8 { return 0; }
        i64::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7]])
    }

    pub fn read_u64_le(&mut self) -> u64 {
        let bytes = self.read_bytes(8, true);
        if bytes.len() < 8 { return 0; }
        u64::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7]])
    }

    pub fn read_u64_be(&mut self) -> u64 {
        let bytes = self.read_bytes(8, false);
        if bytes.len() < 8 { return 0; }
        u64::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7]])
    }

    pub fn read_f32_le(&mut self) -> f32 {
        let bytes = self.read_bytes(4, true);
        if bytes.len() < 4 { return 0.0; }
        f32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
    }

    pub fn read_f32_be(&mut self) -> f32 {
        let bytes = self.read_bytes(4, false);
        if bytes.len() < 4 { return 0.0; }
        f32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
    }

    pub fn read_f64_le(&mut self) -> f64 {
        let bytes = self.read_bytes(8, true);
        if bytes.len() < 8 { return 0.0; }
        f64::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7]])
    }

    pub fn read_f64_be(&mut self) -> f64 {
        let bytes = self.read_bytes(8, false);
        if bytes.len() < 8 { return 0.0; }
        f64::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7]])
    }

    pub fn read_string(&mut self) -> String {
        let mut result = String::new();
        loop {
            let byte = self.read_u8();
            if byte == 0 {
                break;
            }
            result.push(byte as char);
        }
        result
    }
}