use crate::resp_types::RespType;

#[derive(Debug)]
pub enum Message {
    Resp(RespType),
    Raw(RespType, Vec<u8>),
}

impl From<RespType> for Message {
    fn from(value: RespType) -> Self {
        Self::Resp(value)
    }
}
