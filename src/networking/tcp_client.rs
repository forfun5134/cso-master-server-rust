use openssl::nid::Nid;
use openssl::rand::rand_bytes;
use openssl::symm::{Cipher, Crypter, Mode};

use crate::networking::writer::PacketWriter;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CipherMethod {
    CleanUp = 0,
    CleanUp2 = 1,
    RC4 = 2,
    RC4_40 = 3,
    Null = 4,
}

pub struct TCPClient {
    pub id: u64,
    pub run: std::sync::Arc<std::sync::atomic::AtomicBool>,
    pub socket: tokio::net::TcpStream,
    pub buffer: Vec<u8>,
    pub data: Vec<u8>,
    pub token: tokio_util::sync::CancellationToken,

    pub read_sequence: u8,
    pub write_sequence: u8,

    decrypt_cipher: Option<Crypter>,
    encrypt_cipher: Option<Crypter>,

    decrypt_method: CipherMethod,
    encrypt_method: CipherMethod,

    decrypt_key: [u8; 32],
    decrypt_iv: [u8; 32],

    encrypt_key: [u8; 32],
    encrypt_iv: [u8; 32],

    decrypt: bool,
    encrypt: bool,
}

impl TCPClient {
    pub(crate) fn create_client(
        socket: tokio::net::TcpStream,
        run: std::sync::Arc<std::sync::atomic::AtomicBool>,
        id: u64,
        token: tokio_util::sync::CancellationToken,
    ) -> std::sync::Arc<tokio::sync::Mutex<Self>> {
        let client = TCPClient {
            id,
            run,
            socket,
            token,
            buffer: vec![0u8; 0x100000],
            data: Vec::new(),

            read_sequence: 1,
            write_sequence: 1,

            decrypt_cipher: None,
            encrypt_cipher: None,

            decrypt_method: CipherMethod::CleanUp,
            encrypt_method: CipherMethod::CleanUp,

            decrypt_key: [0u8; 32],
            decrypt_iv: [0u8; 32],

            encrypt_key: [0u8; 32],
            encrypt_iv: [0u8; 32],

            decrypt: false,
            encrypt: false,
        };

        std::sync::Arc::new(tokio::sync::Mutex::new(client))
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn is_running(&self) -> bool {
        self.run.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub fn data(&self) -> &[u8] {
        &self.data
    }

    fn cipher_for(method: CipherMethod) -> Result<Cipher, Box<dyn std::error::Error + Send + Sync>> {
        match method {
            CipherMethod::RC4 => Ok(Cipher::rc4()),

            CipherMethod::RC4_40 => {
                Cipher::from_nid(Nid::RC4_40)
                    .ok_or_else(|| "RC4-40 cipher is unavailable".into())
            }

            CipherMethod::Null => {
                Err("Null cipher is not an encryption method".into())
            }

            CipherMethod::CleanUp | CipherMethod::CleanUp2 => {
                Err("CleanUp is not an encryption method".into())
            }
        }
    }

    fn key_for_method<'a>(
        method: CipherMethod,
        key: &'a [u8; 32],
    ) -> &'a [u8] {
        match method {
            CipherMethod::RC4 => &key[..16],
            CipherMethod::RC4_40 => &key[..5],
            CipherMethod::Null
            | CipherMethod::CleanUp
            | CipherMethod::CleanUp2 => key,
        }
    }

    pub fn setup_decrypt_cipher(
        &mut self,
        method: CipherMethod,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        rand_bytes(&mut self.decrypt_key)?;
        rand_bytes(&mut self.decrypt_iv)?;

        let cipher = Self::cipher_for(method);
        let key = Self::key_for_method(method, &self.decrypt_key);

        let cipher = match cipher {
            Ok(c) => c,
            Err(e) => return Err(e),
        };

        let mut crypter = Crypter::new(
            cipher,
            Mode::Decrypt,
            key,
            Some(&self.decrypt_iv),
        )?;

        // EVP_DecryptUpdate() is being used directly by the C++ code,
        // so padding must not be introduced.
        crypter.pad(false);

        self.decrypt_method = method;
        self.decrypt_cipher = Some(crypter);

        Ok(())
    }

    pub fn setup_encrypt_cipher(
        &mut self,
        method: CipherMethod,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        rand_bytes(&mut self.encrypt_key)?;
        rand_bytes(&mut self.encrypt_iv)?;

        let cipher = Self::cipher_for(method);
        let key = Self::key_for_method(method, &self.encrypt_key);

        let cipher = match cipher {
            Ok(c) => c,
            Err(e) => return Err(e),
        };

        let mut crypter = Crypter::new(
            cipher,
            Mode::Encrypt,
            key,
            Some(&self.encrypt_iv),
        )?;

        crypter.pad(false);

        self.encrypt_method = method;
        self.encrypt_cipher = Some(crypter);

        Ok(())
    }

    pub fn decrypt_buffer(
        &mut self,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let Some(crypter) = self.decrypt_cipher.as_mut() else {
            return Ok(());
        };

        let input_len = self.buffer.len();

        // EVP_DecryptUpdate() can theoretically produce input_len bytes
        // plus cipher block overhead. RC4/null do not add anything, but
        // allocating extra space makes this safe for the general EVP API.
        let mut output = vec![0u8; input_len + 32];

        let count = crypter.update(&self.buffer, &mut output)?;

        output.truncate(count);
        self.buffer.clear();
        self.buffer.extend_from_slice(&output);

        Ok(())
    }

    pub fn encrypt_buffer(
        &mut self,
        buffer: &mut Vec<u8>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let Some(crypter) = self.encrypt_cipher.as_mut() else {
            return Ok(());
        };

        let input_len = buffer.len();

        let mut output = vec![0u8; input_len + 32];

        let count = crypter.update(buffer, &mut output)?;

        output.truncate(count);
        buffer.clear();
        buffer.extend_from_slice(&output);

        Ok(())
    }

    pub fn decrypt_enabled(&self) -> bool {
        self.decrypt
    }

    pub fn set_decrypt_enabled(&mut self, enabled: bool) {
        self.decrypt = enabled;
    }

    pub fn encrypt_enabled(&self) -> bool {
        self.encrypt
    }

    pub fn set_encrypt_enabled(&mut self, enabled: bool) {
        self.encrypt = enabled;
    }

    pub async fn send_raw(
        &mut self,
        data: &[u8],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        use tokio::io::AsyncWriteExt;
        use tokio::time::{timeout, Duration};

        let dur = Duration::from_secs(5);

        if self.encrypt_enabled() {
            let mut buffer = data.to_vec();

            self.encrypt_buffer(&mut buffer)?;

            return match timeout(dur, self.socket.write_all(&buffer)).await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(Box::new(e)),
                Err(_) => Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "send timed out",
                ))),
            };
        }

        match timeout(dur, self.socket.write_all(data)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(Box::new(e)),
            Err(_) => Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "send timed out",
            ))),
        }
    }

    pub async fn send(
        &mut self,
        mut data: PacketWriter
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        data.sequence = self.write_sequence();
        
        let buffer = data.into_bytes();
        self.send_raw(&buffer).await
    }

    pub async fn read(
        &mut self,
    ) -> Result<
        Option<super::reader::PacketReader>,
        Box<dyn std::error::Error + Send + Sync>,
    > {
        self.data.clear();
        let timeout = tokio::time::Duration::from_secs(5);

        loop {
            tokio::select! {
                result = tokio::time::timeout(
                    timeout,
                    self.socket.readable()
                ) => {
                    match result {
                        Ok(Ok(())) => {
                            match self.socket.try_read(&mut self.buffer) {
                                Ok(0) => {
                                    return Ok(None);
                                }

                                Ok(n) => {
                                    self.data.extend_from_slice(
                                        &self.buffer[..n]
                                    );
                                }

                                Err(ref e)
                                    if e.kind() ==
                                        std::io::ErrorKind::WouldBlock =>
                                {
                                    break;
                                }

                                Err(e) => {
                                    return Err(Box::new(e));
                                }
                            }
                        }

                        Ok(Err(e)) => {
                            return Err(Box::new(e));
                        }

                        Err(_) => {
                            continue;
                        }
                    }
                }

                _ = self.token.cancelled() => {
                    return Err(Box::new(
                        std::io::Error::new(
                            std::io::ErrorKind::Interrupted,
                            "Client read cancelled",
                        )
                    ));
                }
            }
        }

        if self.decrypt_enabled() {
            self.decrypt_buffer()?;
        }

        let packet = super::reader::PacketReader::new(&self.data)?;
        if packet.sequence() != self.read_sequence() {
            panic!(
                "Sequence mismatch for client {}: expected {}, got {}",
                self.id(),
                self.read_sequence(),
                packet.sequence()
            );
        }

        Ok(Some(packet))
    }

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