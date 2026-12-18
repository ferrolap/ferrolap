//! Hand-written prost messages (no build.rs).

/// Opaque JSON envelope for Raft / Kv RPC bodies.
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct BytesMsg {
    /// Serde-JSON payload.
    #[prost(bytes = "vec", tag = "1")]
    pub payload: ::std::vec::Vec<u8>,
}

impl BytesMsg {
    /// Wrap raw bytes.
    pub fn new(payload: Vec<u8>) -> Self {
        Self { payload }
    }

    /// Encode a serde value.
    pub fn encode_json<T: serde::Serialize>(value: &T) -> Result<Self, String> {
        serde_json::to_vec(value)
            .map(Self::new)
            .map_err(|e| e.to_string())
    }

    /// Decode a serde value.
    pub fn decode_json<T: serde::de::DeserializeOwned>(&self) -> Result<T, String> {
        serde_json::from_slice(&self.payload).map_err(|e| e.to_string())
    }
}
