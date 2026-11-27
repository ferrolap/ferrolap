//! Account lookup and password checks for [`crate::Engine::authenticate`].
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §6.2 and the 2026-11-27 M5
//! protocol decision (Q2). Accounts come from `[[auth.users]]`; the stored
//! value is MySQL's `SHA1(SHA1(password))`. Wire protocols hand over the
//! plugin name, the server scramble and the client's response; this module
//! never sees a plaintext password from the wire.
//!
//! The scramble check is a pure function here rather than in
//! `ferrolap-protocol-mysql`: the session crate must not depend on a protocol
//! implementation crate (`scripts/check-deps.sh`).

use std::collections::BTreeMap;

use ferrolap_common::{AuthUser, Error, ErrorKind, Result, effective_auth_users};
use ferrolap_protocol::Credential;

/// The only wire plugin phase 0 accepts.
pub(crate) const MYSQL_NATIVE_PASSWORD: &str = "mysql_native_password";

/// Accounts known to the engine, keyed by user name.
#[derive(Debug)]
pub(crate) struct Accounts {
    users: BTreeMap<String, Option<[u8; 20]>>,
}

impl Accounts {
    /// Build the account table from configuration, including the implicit
    /// `root` when no `root` entry exists. Invalid hashes are rejected; they
    /// are also rejected earlier by `Config::validate`.
    pub(crate) fn from_config(users: &[AuthUser]) -> Result<Self> {
        let mut table = BTreeMap::new();
        for user in effective_auth_users(users) {
            let hash = user.password_hash()?;
            table.insert(user.name, hash);
        }
        Ok(Self { users: table })
    }

    /// First account with an empty password, if any (implicit root included).
    pub(crate) fn first_empty_password_user(&self) -> Option<&str> {
        self.users
            .iter()
            .find(|(_, hash)| hash.is_none())
            .map(|(name, _)| name.as_str())
    }

    /// Check `cred` and return the user name on success.
    ///
    /// Unknown users and wrong passwords produce the same error.
    pub(crate) fn verify(&self, cred: &Credential) -> Result<String> {
        // An unknown user gets exactly the error a wrong password gets. The
        // hash work is skipped for unknown users, so timing is not uniform;
        // phase 0 only promises that the error does not reveal the account.
        let stored = self.users.get(&cred.user);
        let ok = match stored {
            Some(hash) => credential_matches(cred, hash.as_ref()),
            None => false,
        };
        if ok {
            Ok(cred.user.clone())
        } else {
            Err(access_denied(cred))
        }
    }
}

fn access_denied(cred: &Credential) -> Error {
    let using = if cred.auth_data.is_empty() && cred.password.is_empty() {
        "NO"
    } else {
        "YES"
    };
    Error::new(
        ErrorKind::AccessDenied,
        format!(
            "Access denied for user '{}' (using password: {using})",
            cred.user
        ),
    )
}

fn credential_matches(cred: &Credential, stored: Option<&[u8; 20]>) -> bool {
    if cred.plugin.is_empty() {
        // Not a wire protocol: a plaintext password from an in-process caller.
        return match stored {
            None => cred.password.is_empty(),
            Some(hash) => {
                !cred.password.is_empty()
                    && constant_time_eq(&sha1(&sha1(cred.password.as_bytes())), hash)
            }
        };
    }
    if cred.plugin != MYSQL_NATIVE_PASSWORD {
        return false;
    }
    match stored {
        // An empty-password account only accepts an empty response.
        None => cred.auth_data.is_empty(),
        Some(hash) => verify_native_password(&cred.scramble, &cred.auth_data, hash),
    }
}

/// `mysql_native_password` check.
///
/// The client sends `SHA1(password) XOR SHA1(scramble || SHA1(SHA1(password)))`.
/// With the stored `SHA1(SHA1(password))`, the server recovers the candidate
/// `SHA1(password)` and checks that hashing it gives the stored value.
pub(crate) fn verify_native_password(scramble: &[u8], auth_data: &[u8], stored: &[u8; 20]) -> bool {
    if scramble.is_empty() || auth_data.len() != 20 {
        return false;
    }
    let mut input = Vec::with_capacity(scramble.len() + stored.len());
    input.extend_from_slice(scramble);
    input.extend_from_slice(stored);
    let mask = sha1(&input);
    let mut candidate = [0u8; 20];
    for (index, byte) in candidate.iter_mut().enumerate() {
        *byte = auth_data[index] ^ mask[index];
    }
    constant_time_eq(&sha1(&candidate), stored)
}

fn constant_time_eq(left: &[u8; 20], right: &[u8; 20]) -> bool {
    let mut diff = 0u8;
    for (a, b) in left.iter().zip(right.iter()) {
        diff |= a ^ b;
    }
    diff == 0
}

/// SHA-1 (FIPS 180-4). Used only for MySQL's native password scheme; this
/// is not a general-purpose hash API. Implemented here so the session crate
/// does not take a new dependency.
pub(crate) fn sha1(data: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [
        0x6745_2301,
        0xEFCD_AB89,
        0x98BA_DCFE,
        0x1032_5476,
        0xC3D2_E1F0,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut message = data.to_vec();
    message.push(0x80);
    while message.len() % 64 != 56 {
        message.push(0);
    }
    message.extend_from_slice(&bit_len.to_be_bytes());
    for block in message.as_chunks::<64>().0 {
        let mut w = [0u32; 80];
        for (index, word) in block.as_chunks::<4>().0.iter().enumerate() {
            w[index] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        }
        for index in 16..80 {
            w[index] = (w[index - 3] ^ w[index - 8] ^ w[index - 14] ^ w[index - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (index, word) in w.iter().enumerate() {
            let (f, k) = match index {
                0..=19 => ((b & c) | (!b & d), 0x5A82_7999),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                _ => (b ^ c ^ d, 0xCA62_C1D6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(*word);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    let mut out = [0u8; 20];
    for (index, word) in h.iter().enumerate() {
        out[index * 4..index * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

/// Client side of `mysql_native_password`, for tests.
#[cfg(test)]
pub(crate) fn native_password_response(password: &str, scramble: &[u8]) -> Vec<u8> {
    if password.is_empty() {
        return Vec::new();
    }
    let stage1 = sha1(password.as_bytes());
    let stage2 = sha1(&stage1);
    let mut input = scramble.to_vec();
    input.extend_from_slice(&stage2);
    let mask = sha1(&input);
    stage1.iter().zip(mask.iter()).map(|(a, b)| a ^ b).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    const PASSWORD_HASH: &str = "*2470C0C06DEE42FD1618BB99005ADCA2EC9D1E19";
    const SCRAMBLE: &[u8; 20] = b"0123456789abcdefghij";

    #[test]
    fn sha1_matches_fips_vectors() {
        assert_eq!(hex(&sha1(b"")), "da39a3ee5e6b4b0d3255bfef95601890afd80709");
        assert_eq!(
            hex(&sha1(b"abc")),
            "a9993e364706816aba3e25717850c26c9cd0d89d"
        );
        assert_eq!(
            hex(&sha1(
                b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"
            )),
            "84983e441c3bd26ebaae4aa1f95129e5e54670f1"
        );
        let million = vec![b'a'; 1_000_000];
        assert_eq!(
            hex(&sha1(&million)),
            "34aa973cd4c4daa4f61eeb2bdbad27316534016f"
        );
        // Block-boundary lengths around the 56-byte padding cut
        // (expected digests from Python hashlib).
        for (len, expected) in [
            (55usize, "cef734ba81a024479e09eb5a75b6ddae62e6abf1"),
            (56, "901305367c259952f4e7af8323f480d59f81335b"),
            (57, "025ecbd5d70f8fb3c5457cd96bab13fda305dc59"),
            (63, "0ddc4e0cccd9a12850deb5abb0853a4425559fec"),
            (64, "bb2fa3ee7afb9f54c6dfb5d021f14b1ffe40c163"),
            (65, "78c741ddc482e4cdf8c474a0876347a0905b6233"),
        ] {
            assert_eq!(hex(&sha1(&vec![b'x'; len])), expected, "len {len}");
        }
    }

    #[test]
    fn mysql_password_function_vector() {
        // MySQL: SELECT PASSWORD('password') = '*2470C0C06DEE42FD1618BB99005ADCA2EC9D1E19'.
        assert_eq!(
            hex(&sha1(&sha1(b"password"))).to_uppercase(),
            PASSWORD_HASH[1..]
        );
    }

    fn accounts(users: &[(&str, &str)]) -> Accounts {
        let users: Vec<AuthUser> = users
            .iter()
            .map(|(name, hash)| AuthUser {
                name: (*name).to_owned(),
                password_sha1: (*hash).to_owned(),
            })
            .collect();
        Accounts::from_config(&users).unwrap()
    }

    fn wire(user: &str, password: &str) -> Credential {
        Credential {
            user: user.to_owned(),
            plugin: MYSQL_NATIVE_PASSWORD.to_owned(),
            scramble: SCRAMBLE.to_vec(),
            auth_data: native_password_response(password, SCRAMBLE),
            ..Credential::default()
        }
    }

    #[test]
    fn native_password_accepts_only_the_right_password() {
        let accounts = accounts(&[("app", PASSWORD_HASH)]);
        assert_eq!(accounts.verify(&wire("app", "password")).unwrap(), "app");
        for wrong in ["Password", "password ", "", "x"] {
            let err = accounts.verify(&wire("app", wrong)).unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::AccessDenied, "{wrong:?}");
        }
        // A response computed for another scramble is rejected.
        let mut replay = wire("app", "password");
        replay.scramble = b"jihgfedcba9876543210".to_vec();
        assert!(accounts.verify(&replay).is_err());
        // Truncated or overlong responses are rejected.
        let mut short = wire("app", "password");
        short.auth_data.pop();
        assert!(accounts.verify(&short).is_err());
        let mut long = wire("app", "password");
        long.auth_data.push(0);
        assert!(accounts.verify(&long).is_err());
    }

    #[test]
    fn lowercase_and_unstarred_hashes_are_the_same_account() {
        let accounts = accounts(&[("app", "2470c0c06dee42fd1618bb99005adca2ec9d1e19")]);
        assert!(accounts.verify(&wire("app", "password")).is_ok());
    }

    #[test]
    fn unknown_user_and_wrong_password_look_the_same() {
        let accounts = accounts(&[("app", PASSWORD_HASH)]);
        let unknown = accounts.verify(&wire("ghost", "password")).unwrap_err();
        let wrong = accounts.verify(&wire("app", "nope")).unwrap_err();
        assert_eq!(unknown.kind(), &ErrorKind::AccessDenied);
        assert_eq!(wrong.kind(), &ErrorKind::AccessDenied);
        assert_eq!(
            unknown.message().replace("ghost", "U"),
            wrong.message().replace("app", "U")
        );
        assert!(!unknown.message().contains("exist"));
    }

    #[test]
    fn empty_password_accounts_need_an_empty_response() {
        // No root entry: the implicit root has an empty password.
        let accounts = accounts(&[("app", PASSWORD_HASH), ("blank", "")]);
        assert_eq!(accounts.verify(&wire("root", "")).unwrap(), "root");
        assert_eq!(accounts.verify(&wire("blank", "")).unwrap(), "blank");
        assert!(accounts.verify(&wire("root", "password")).is_err());
        assert!(accounts.verify(&wire("blank", "anything")).is_err());
        // A configured root with a hash replaces the implicit one.
        let accounts = self::accounts(&[("root", PASSWORD_HASH)]);
        assert!(accounts.verify(&wire("root", "")).is_err());
        assert!(accounts.verify(&wire("root", "password")).is_ok());
    }

    #[test]
    fn only_mysql_native_password_is_accepted_on_the_wire() {
        let accounts = accounts(&[("blank", "")]);
        let mut cred = wire("blank", "");
        cred.plugin = "caching_sha2_password".to_owned();
        assert!(accounts.verify(&cred).is_err());
        let accounts = self::accounts(&[("app", PASSWORD_HASH)]);
        let mut cred = wire("app", "password");
        cred.plugin = "caching_sha2_password".to_owned();
        assert!(accounts.verify(&cred).is_err());
    }

    #[test]
    fn plaintext_path_is_for_non_wire_callers() {
        let accounts = accounts(&[("app", PASSWORD_HASH)]);
        let plain = |user: &str, password: &str| Credential {
            user: user.to_owned(),
            password: password.to_owned(),
            ..Credential::default()
        };
        assert!(accounts.verify(&plain("app", "password")).is_ok());
        assert!(accounts.verify(&plain("app", "wrong")).is_err());
        assert!(accounts.verify(&plain("app", "")).is_err());
        assert!(accounts.verify(&plain("root", "")).is_ok());
        assert!(accounts.verify(&plain("root", "x")).is_err());
    }
}
