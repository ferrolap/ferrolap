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

    /// 校验 `cred`，成功时返回用户名。
    ///
    /// 未知用户与错误密码返回相同的错误文案和错误码，并走同一条计算路径：
    /// 未知用户对照 [`UNKNOWN_USER_FAKE_HASH`] 做完整计算，再把结果强制为失败
    ///（2026-11-27 P5 定案）。阶段 0 只承诺「错误文本、错误码和计算路径一致」，
    /// 不承诺严格恒定时间。
    pub(crate) fn verify(&self, cred: &Credential) -> Result<String> {
        let (stored, known) = match self.users.get(&cred.user) {
            Some(hash) => (*hash, true),
            None => (Some(UNKNOWN_USER_FAKE_HASH), false),
        };
        // 用非短路的 `&`，匹配结果无论成败都会算完。
        let ok = credential_matches(cred, stored.as_ref()) & known;
        if ok {
            Ok(cred.user.clone())
        } else {
            Err(access_denied(cred))
        }
    }
}

/// 未知用户使用的固定假哈希：`SHA1(SHA1("ferrolap-unknown-user"))`，即
/// `*DEA0B9634F9087DE5317F72B67F53CBE521C2098`。即便应答碰巧匹配此值也不会登录，
/// 只是让计算路径与真实账户相同。
pub(crate) const UNKNOWN_USER_FAKE_HASH: [u8; 20] = [
    0xDE, 0xA0, 0xB9, 0x63, 0x4F, 0x90, 0x87, 0xDE, 0x53, 0x17, 0xF7, 0x2B, 0x67, 0xF5, 0x3C, 0xBE,
    0x52, 0x1C, 0x20, 0x98,
];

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

/// 单个账户的策略与哈希校验。`stored` 为 `None` 表示空密码账户。哈希计算总会跑完
///（没有存储哈希时用假哈希），再用非短路的 `&` 组合布尔结果。
fn credential_matches(cred: &Credential, stored: Option<&[u8; 20]>) -> bool {
    let target = stored.unwrap_or(&UNKNOWN_USER_FAKE_HASH);
    if cred.plugin.is_empty() {
        // 非线协议：进程内调用方提供的明文密码。
        let hash_ok = constant_time_eq(&sha1(&sha1(cred.password.as_bytes())), target);
        return match stored {
            None => cred.password.is_empty(),
            Some(_) => !cred.password.is_empty() & hash_ok,
        };
    }
    let plugin_ok = cred.plugin == MYSQL_NATIVE_PASSWORD;
    let hash_ok = verify_native_password(&cred.scramble, &cred.auth_data, target);
    let account_ok = match stored {
        // 空密码账户只接受空应答。
        None => cred.auth_data.is_empty(),
        Some(_) => hash_ok,
    };
    plugin_ok & account_ok
}

/// `mysql_native_password` 校验。
///
/// 客户端发送 `SHA1(password) XOR SHA1(scramble || SHA1(SHA1(password)))`。
/// 服务器用已存的 `SHA1(SHA1(password))` 还原候选 `SHA1(password)`，再哈希后与
/// 存储值比对。
///
/// 对任何输入都跑完整计算，包括长度不对或 scramble 为空的情况；这些条件在最后
/// 折进结果，中途不提前返回。
pub(crate) fn verify_native_password(scramble: &[u8], auth_data: &[u8], stored: &[u8; 20]) -> bool {
    let shape_ok = !scramble.is_empty() & (auth_data.len() == 20);
    let mut response = [0u8; 20];
    for (slot, byte) in response.iter_mut().zip(auth_data.iter()) {
        *slot = *byte;
    }
    let mut input = Vec::with_capacity(scramble.len() + stored.len());
    input.extend_from_slice(scramble);
    input.extend_from_slice(stored);
    let mask = sha1(&input);
    let mut candidate = [0u8; 20];
    for (index, byte) in candidate.iter_mut().enumerate() {
        *byte = response[index] ^ mask[index];
    }
    constant_time_eq(&sha1(&candidate), stored) & shape_ok
}

/// 定长、逐字节异或比对，中途不退出。手写实现，不引入 `subtle` 或新 crate；
/// `black_box` 避免编译器把它优化回短路比较。
pub(crate) fn constant_time_eq(left: &[u8; 20], right: &[u8; 20]) -> bool {
    let mut diff = 0u8;
    for index in 0..20 {
        diff |= std::hint::black_box(left[index] ^ right[index]);
    }
    std::hint::black_box(diff) == 0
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
    fn unknown_user_fake_hash_is_the_documented_value() {
        assert_eq!(
            hex(&UNKNOWN_USER_FAKE_HASH).to_uppercase(),
            "DEA0B9634F9087DE5317F72B67F53CBE521C2098"
        );
        assert_eq!(
            sha1(&sha1(b"ferrolap-unknown-user")),
            UNKNOWN_USER_FAKE_HASH
        );
    }

    #[test]
    fn unknown_user_fails_even_with_the_answer_that_matches_the_fake_hash() {
        // 该应答对假哈希是合法的，哈希校验会通过；未知账户仍强制失败。
        let accounts = accounts(&[("app", PASSWORD_HASH)]);
        let cred = wire("ghost", "ferrolap-unknown-user");
        assert!(verify_native_password(
            &cred.scramble,
            &cred.auth_data,
            &UNKNOWN_USER_FAKE_HASH
        ));
        let err = accounts.verify(&cred).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::AccessDenied);
        let mut plain = Credential {
            user: "ghost".to_owned(),
            password: "ferrolap-unknown-user".to_owned(),
            ..Credential::default()
        };
        assert!(accounts.verify(&plain).is_err());
        plain.password.clear();
        assert!(accounts.verify(&plain).is_err());
    }

    #[test]
    fn constant_time_eq_compares_every_byte() {
        let base = [7u8; 20];
        assert!(constant_time_eq(&base, &base));
        for index in 0..20 {
            let mut other = base;
            other[index] ^= 0x80;
            assert!(!constant_time_eq(&base, &other), "byte {index}");
        }
    }

    #[test]
    fn malformed_responses_fail_without_panicking() {
        let stored = sha1(&sha1(b"password"));
        let good = native_password_response("password", SCRAMBLE);
        assert!(verify_native_password(SCRAMBLE, &good, &stored));
        assert!(!verify_native_password(&[], &good, &stored));
        assert!(!verify_native_password(SCRAMBLE, &good[..19], &stored));
        let mut long = good.clone();
        long.push(0);
        assert!(!verify_native_password(SCRAMBLE, &long, &stored));
        assert!(!verify_native_password(SCRAMBLE, &[], &stored));
        assert!(!verify_native_password(SCRAMBLE, &[1u8; 300], &stored));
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
