pub mod tcp_server;
pub mod udp_server;

pub mod reader;
pub mod writer;
pub mod tcp_client;
pub mod udp_packet;

#[derive(Clone, Copy)]
pub enum AddressType<'a> {
    Any,
    Address(&'a str),
}

impl std::fmt::Display for AddressType<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AddressType::Any => write!(f, "*"),
            AddressType::Address(addr) => write!(f, "{}", addr),
        }
    }
}

impl std::fmt::Debug for AddressType<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AddressType::Any => write!(f, "*"),
            AddressType::Address(addr) => write!(f, "{}", addr),
        }
    }
}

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

#[derive(Debug, Clone, Copy)]
pub enum PacketID {
    Version,
    Reply,
    Transfer,
    RecvCharacter,
    Login,
    ServerList,
    TransferLogin,
    Character,
    Crypt,
    RequestTransfer,
    RequestServerList,
    RecvCrypt,
    Room,
    ClientCheck,
    UMsg,
    Host,
    UpdateInfo,
    Udp,
    Clan,
    Shop,
    Rank,
    Option,
    Favorite,
    Item,
    GameGuard,
    SearchRoom,
    Report,
    UserStart,
    RoomList,
    Lobby,
    Inventory,
    ClanStock,
    CafeItems,
    Unknown(u8),
}

impl From<u8> for PacketID {
    fn from(value: u8) -> Self {
        use self::PacketID::*;

        match value {
            0 => Version,
            1 => Reply,
            2 => Transfer,
            3 => Login,
            5 => ServerList,
            6 => Character,
            7 => Crypt,
            10 => RequestServerList,
            12 => RecvCrypt,
            65 => Room,
            66 => ClientCheck,
            67 => UMsg,
            68 => Host,
            69 => UpdateInfo,
            70 => Udp,
            71 => Clan,
            72 => Shop,
            73 => Rank,
            76 => Option,
            77 => Favorite,
            78 => Item,
            79 => GameGuard,
            80 => SearchRoom,
            83 => Report,
            150 => UserStart,
            151 => RoomList,
            153 => Lobby,
            154 => Inventory,
            155 => ClanStock,
            156 => CafeItems,
            _ => Unknown(value),
        }
    }
}

impl Into<u8> for PacketID {
    fn into(self) -> u8 {
        match self {
            PacketID::Version => 0,
            PacketID::Reply => 1,
            PacketID::Transfer => 2,
            PacketID::RecvCharacter => 2,
            PacketID::Login => 3,
            PacketID::ServerList => 5,
            PacketID::TransferLogin => 5,
            PacketID::Character => 6,
            PacketID::Crypt => 7,
            PacketID::RequestTransfer => 7,
            PacketID::RequestServerList => 10,
            PacketID::RecvCrypt => 12,
            PacketID::Room => 65,
            PacketID::ClientCheck => 66,
            PacketID::UMsg => 67,
            PacketID::Host => 68,
            PacketID::UpdateInfo => 69,
            PacketID::Udp => 70,
            PacketID::Clan => 71,
            PacketID::Shop => 72,
            PacketID::Rank => 73,
            PacketID::Option => 76,
            PacketID::Favorite => 77,
            PacketID::Item => 78,
            PacketID::GameGuard => 79,
            PacketID::SearchRoom => 80,
            PacketID::Report => 83,
            PacketID::UserStart => 150,
            PacketID::RoomList => 151,
            PacketID::Lobby => 153,
            PacketID::Inventory => 154,
            PacketID::ClanStock => 155,
            PacketID::CafeItems => 156,
            PacketID::Unknown(value) => value,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum ServerReply {
    NoReply = -1,
	LoginSuccess = 0,
	CreateCharacterSuccess = 1,
	InvalidName = 3,
	Playing = 4,
	NotExist = 5,
	WrongPassword = 7,
	InvalidPassword = 8,
	ServerDown = 9,
	SysError = 10,
	InvalidServer = 11,
	InvalidSlot = 12,
    IdNotAllowd = 14,
    NexoncomError = 15,
    NexoncomPassportError = 16,
    NexoncomInvalidSession = 17,
    InvalidUserInfo = 18,
    TransferErr = 19,
    IdTooShort = 20,
    IdTooLong = 21,
    InvalidChar = 22,
    IdDigitBeforeChar = 23,
    IdExceedCharCount = 24,
    AlreadyExist = 25,
    IdProhibited = 26,
    ExceedMaxConnection = 27,
    NexoncomUnderAge = 28,
    InvalidClientVersion = 38
}