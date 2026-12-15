//! Rewrite `COM_STMT_EXECUTE` frames before opensrv parses them.
//!
//! Connector/J 8.4.0 may omit the parameter type table when every bound value
//! is NULL (`new_params_bound = 0`). opensrv then indexes an empty
//! `bound_types` vector and panics. This module rewrites that case so opensrv
//! sees an explicit NULL type for each parameter. It also rejects the case
//! where types are missing and at least one parameter is non-NULL, without
//! panicking.
//!
//! Only a client-supplied type table (`new_params_bound = 1`) counts as
//! "types already bound". Injected NULL types for the all-NULL panic fix must
//! not be recorded as client-bound.
//!
//! The pinned opensrv does not skip the `new_params_bound` byte when it is 0,
//! so a later omitted-type EXECUTE with non-NULL values would mis-decode.
//! When the client previously bound types, this module rewrites such packets
//! to re-insert the saved client type table before the value bytes.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, ReadBuf};

const COM_STMT_EXECUTE: u8 = 0x17;
const COM_STMT_CLOSE: u8 = 0x19;
const MYSQL_TYPE_NULL: u8 = 0x06;

/// Shared prepare/execute bookkeeping for one MySQL connection.
#[derive(Debug, Default)]
pub struct StmtExecuteFixup {
    param_counts: Mutex<HashMap<u32, u16>>,
    /// Client-supplied type tables (`new_params_bound = 1`), 2 bytes per param.
    client_types: Mutex<HashMap<u32, Vec<u8>>>,
    missing_type_error: Mutex<Option<u32>>,
}

impl StmtExecuteFixup {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn record_prepare(&self, stmt_id: u32, param_count: u16) {
        self.param_counts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(stmt_id, param_count);
    }

    pub fn forget(&self, stmt_id: u32) {
        self.param_counts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&stmt_id);
        self.client_types
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&stmt_id);
        let mut pending = self
            .missing_type_error
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *pending == Some(stmt_id) {
            *pending = None;
        }
    }

    pub fn take_missing_type_error(&self, stmt_id: u32) -> bool {
        let mut pending = self
            .missing_type_error
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *pending == Some(stmt_id) {
            *pending = None;
            true
        } else {
            false
        }
    }

    fn param_count(&self, stmt_id: u32) -> Option<u16> {
        self.param_counts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&stmt_id)
            .copied()
    }

    fn store_client_types(&self, stmt_id: u32, types: Vec<u8>) {
        self.client_types
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(stmt_id, types);
    }

    fn client_types(&self, stmt_id: u32) -> Option<Vec<u8>> {
        self.client_types
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&stmt_id)
            .cloned()
    }

    fn had_client_types(&self, stmt_id: u32) -> bool {
        self.client_types
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains_key(&stmt_id)
    }

    fn set_missing_type_error(&self, stmt_id: u32) {
        *self
            .missing_type_error
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(stmt_id);
    }

    /// Possibly rewrite a client command payload in place.
    ///
    /// Returns `true` when the payload bytes changed.
    pub fn rewrite_client_payload(&self, payload: &mut Vec<u8>) -> bool {
        if payload.is_empty() {
            return false;
        }
        match payload[0] {
            COM_STMT_CLOSE => {
                if payload.len() >= 5 {
                    let stmt_id = u32::from_le_bytes(payload[1..5].try_into().unwrap());
                    self.forget(stmt_id);
                }
                false
            }
            COM_STMT_EXECUTE => self.rewrite_execute(payload),
            _ => false,
        }
    }

    fn rewrite_execute(&self, payload: &mut Vec<u8>) -> bool {
        // cmd(1) + stmt_id(4) + flags(1) + iteration_count(4) = 10
        if payload.len() < 10 {
            return false;
        }
        let stmt_id = u32::from_le_bytes(payload[1..5].try_into().unwrap());
        let Some(param_count) = self.param_count(stmt_id) else {
            return false;
        };
        if param_count == 0 {
            return false;
        }
        let nullmap_len = usize::from(param_count).div_ceil(8);
        let nullmap_start = 10;
        let bound_flag_index = nullmap_start + nullmap_len;
        if payload.len() <= bound_flag_index {
            return false;
        }
        let nullmap = &payload[nullmap_start..bound_flag_index];
        let all_null = (0..usize::from(param_count)).all(|index| {
            let byte = nullmap[index / 8];
            (byte & (1u8 << (index % 8))) != 0
        });
        let new_params_bound = payload[bound_flag_index];
        let type_bytes_len = 2 * usize::from(param_count);
        if new_params_bound != 0 {
            // Only a client-supplied type table counts as bound types.
            let types_start = bound_flag_index + 1;
            let types_end = types_start + type_bytes_len;
            if payload.len() < types_end {
                return false;
            }
            self.store_client_types(stmt_id, payload[types_start..types_end].to_vec());
            return false;
        }
        if all_null {
            if self.had_client_types(stmt_id) {
                // Client already bound real types; opensrv will reuse them.
                // Do not inject MYSQL_TYPE_NULL or those types would be lost.
                return false;
            }
            // First EXECUTE with every parameter NULL and no type table.
            // Inject NULL types for opensrv only; do not record as client-bound.
            payload[bound_flag_index] = 1;
            payload.truncate(bound_flag_index + 1);
            for _ in 0..param_count {
                payload.push(MYSQL_TYPE_NULL);
                payload.push(0);
            }
            return true;
        }
        if let Some(types) = self.client_types(stmt_id) {
            // opensrv leaves the new_params_bound=0 byte in the value stream.
            // Re-insert the saved client type table so values decode correctly.
            let values = payload[bound_flag_index + 1..].to_vec();
            payload.truncate(bound_flag_index);
            payload.push(1);
            payload.extend_from_slice(&types);
            payload.extend_from_slice(&values);
            return true;
        }
        // Missing types with non-NULL values: force a safe all-NULL typed
        // packet so opensrv does not panic, then surface 1210 in on_execute.
        // Do not mark as client-bound: the same omitted-type packet must keep
        // returning 1210 on later attempts.
        self.set_missing_type_error(stmt_id);
        let mut rewritten = payload[..nullmap_start].to_vec();
        rewritten.extend(std::iter::repeat_n(0xffu8, nullmap_len));
        rewritten.push(1);
        for _ in 0..param_count {
            rewritten.push(MYSQL_TYPE_NULL);
            rewritten.push(0);
        }
        *payload = rewritten;
        true
    }
}

/// `AsyncRead` wrapper that rewrites complete MySQL client packets.
pub struct FixupRead<R> {
    inner: R,
    fixup: Arc<StmtExecuteFixup>,
    inbound: Vec<u8>,
    outbound: Vec<u8>,
    out_pos: usize,
}

impl<R> FixupRead<R> {
    pub fn new(inner: R, fixup: Arc<StmtExecuteFixup>) -> Self {
        Self {
            inner,
            fixup,
            inbound: Vec::new(),
            outbound: Vec::new(),
            out_pos: 0,
        }
    }

    fn drain_complete_packets(&mut self) {
        loop {
            if self.inbound.len() < 4 {
                break;
            }
            let len =
                u32::from_le_bytes([self.inbound[0], self.inbound[1], self.inbound[2], 0]) as usize;
            let total = 4 + len;
            if self.inbound.len() < total {
                break;
            }
            let mut packet = self.inbound.drain(..total).collect::<Vec<_>>();
            let seq = packet[3];
            let mut payload = packet.split_off(4);
            let _ = self.fixup.rewrite_client_payload(&mut payload);
            let new_len = payload.len();
            if new_len > 0x00ff_ffff {
                // Should not happen for the small NULL-type rewrite.
                continue;
            }
            let mut out = Vec::with_capacity(4 + new_len);
            out.extend_from_slice(&(new_len as u32).to_le_bytes()[..3]);
            out.push(seq);
            out.extend_from_slice(&payload);
            self.outbound.extend_from_slice(&out);
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for FixupRead<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        loop {
            if this.out_pos < this.outbound.len() {
                let available = &this.outbound[this.out_pos..];
                let take = available.len().min(buf.remaining());
                buf.put_slice(&available[..take]);
                this.out_pos += take;
                if this.out_pos == this.outbound.len() {
                    this.outbound.clear();
                    this.out_pos = 0;
                }
                return Poll::Ready(Ok(()));
            }
            this.drain_complete_packets();
            if this.out_pos < this.outbound.len() {
                continue;
            }
            let mut tmp = [0u8; 4096];
            let mut read_buf = ReadBuf::new(&mut tmp);
            ready!(Pin::new(&mut this.inner).poll_read(cx, &mut read_buf))?;
            let filled = read_buf.filled();
            if filled.is_empty() {
                // Propagate EOF after flushing any partial inbound as-is? Keep
                // buffered incomplete packet so a later read can finish it; on
                // true EOF with leftover bytes, forward them unchanged.
                if !this.inbound.is_empty() {
                    this.outbound.append(&mut this.inbound);
                    continue;
                }
                return Poll::Ready(Ok(()));
            }
            this.inbound.extend_from_slice(filled);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewrites_all_null_omitted_types_like_connector_j_8_4() {
        let fixup = StmtExecuteFixup::new();
        fixup.record_prepare(1, 1);
        // 170100000000010000000100 — Connector/J 8.4.0 setNull(INTEGER)
        let mut payload = vec![
            0x17, 0x01, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x00,
        ];
        assert!(fixup.rewrite_client_payload(&mut payload));
        assert_eq!(
            payload,
            vec![
                0x17, 0x01, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x01, 0x06, 0x00,
            ]
        );
        assert!(!fixup.take_missing_type_error(1));
        // Injected NULL types must not count as client-bound.
        assert!(!fixup.had_client_types(1));
    }

    #[test]
    fn missing_types_with_non_null_sets_error_and_safe_packet() {
        let fixup = StmtExecuteFixup::new();
        fixup.record_prepare(2, 1);
        // one non-null LONGLONG-looking value without a type table
        let mut payload = vec![
            0x17, 0x02, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];
        assert!(fixup.rewrite_client_payload(&mut payload));
        assert!(fixup.take_missing_type_error(2));
        assert_eq!(
            payload,
            vec![
                0x17, 0x02, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0xff, 0x01, 0x06, 0x00,
            ]
        );
        assert!(!fixup.had_client_types(2));
    }

    #[test]
    fn missing_types_non_null_repeats_still_set_1210() {
        let fixup = StmtExecuteFixup::new();
        fixup.record_prepare(5, 1);
        let original = vec![
            0x17, 0x05, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];
        let mut first = original.clone();
        assert!(fixup.rewrite_client_payload(&mut first));
        assert!(fixup.take_missing_type_error(5));
        assert!(!fixup.had_client_types(5));

        let mut second = original;
        assert!(fixup.rewrite_client_payload(&mut second));
        assert!(fixup.take_missing_type_error(5));
        assert!(!fixup.had_client_types(5));
        assert_eq!(
            second,
            vec![
                0x17, 0x05, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0xff, 0x01, 0x06, 0x00,
            ]
        );
    }

    #[test]
    fn after_client_bound_types_keeps_all_null_and_reinjects_types_for_non_null() {
        let fixup = StmtExecuteFixup::new();
        fixup.record_prepare(3, 1);
        // Client binds LONGLONG once.
        let mut first = vec![
            0x17, 0x03, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x01, 0x08, 0x00,
            0x2a, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];
        assert!(!fixup.rewrite_client_payload(&mut first));
        assert!(fixup.had_client_types(3));
        assert_eq!(fixup.client_types(3).unwrap(), vec![0x08, 0x00]);

        // All-NULL with types omitted: keep original so opensrv retains LONGLONG.
        let mut all_null = vec![
            0x17, 0x03, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x00,
        ];
        let before = all_null.clone();
        assert!(!fixup.rewrite_client_payload(&mut all_null));
        assert_eq!(all_null, before);
        assert!(!fixup.take_missing_type_error(3));
        assert!(fixup.had_client_types(3));

        // Later omitted-type non-NULL: reinject saved LONGLONG type table; values unchanged.
        let mut second = vec![
            0x17, 0x03, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];
        assert!(fixup.rewrite_client_payload(&mut second));
        assert_eq!(
            second,
            vec![
                0x17, 0x03, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x01, 0x08, 0x00,
                0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            ]
        );
        assert!(!fixup.take_missing_type_error(3));
    }

    #[test]
    fn close_forgets_param_count() {
        let fixup = StmtExecuteFixup::new();
        fixup.record_prepare(4, 2);
        let mut close = vec![0x19, 0x04, 0x00, 0x00, 0x00];
        assert!(!fixup.rewrite_client_payload(&mut close));
        assert_eq!(fixup.param_count(4), None);
        assert!(!fixup.had_client_types(4));
    }
}
