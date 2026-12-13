use ccxt_common::{
    runtime::{ecdsa, eddsa, rsa},
    Exchange, Value,
};
use sha3::{Digest, Keccak256};

// Public test key generated for the OpenSSL PKCS#1 v1.5 comparison.
const RSA_TEST_KEY: &str = r#"-----BEGIN RSA PRIVATE KEY-----
MIICXAIBAAKBgQDNARRZh99UrI5mdGUzw2SvUxej6bDO8T67MRTFyIHAZbU63myr
95CBbnzxcjIzdbBBmtw0LXIuJBWWehl3s4sYNtAJbFxgDVZlYQcT+FT6CNdrGLj/
oRObAhswpBwHKwsTCc2f1Kb+bhuqKmG58D/z2JnMs3jH03Giv9Pdrx3GPQIDAQAB
AoGAOYAKAyq3G3ri3h3bnO87OGnoAZO0gfbsj3iuyOL6ccqVUJO+i2V+5K7m4JoV
NpXWADC9fu0YT5TTcUeCCS8U3g8/Lkco/5pecppZlgXyTfdQOySwyV5HO9A22Fcz
A6AetNZFB1I/eypx613Cid/dpGL4IbmLxYoCCnNRLL1zdoECQQDsN6WRRRdzi8/V
RSRD0J9K5kYEvUW9Q+WJTtglnSH5cHkpiFvCqYuOBH1PPHPVX/xZDBJ/L+3gvMwD
lJpLcOURAkEA3iw9/5bB9279JjOg4v/pvw2pCMmImj4I31hULR4CiQ8K5CwCNQvU
R4zxFlXTyg0dEFsbsgWDxd5OWLRbnPBebQJBALnmnWWzg15LBPiqHn1EXWi7yxUF
xDHMkoO6Sj9n54oAq0o1Z0nO1uagv+GxCNQ/Y0DNUG1KUiKRUtnqhHek1JECQAZG
Y53jaSkO5nF8xc+DgNuXjC2mW4hXtjJwsTfxAAtU9G7LW2iaI+29alXCKNAtHKQI
nrihdT5ScA4LUgcVtuUCQEgweLHDBQdOOo+4DMr4iUUdmZGkMGPIf5UjyYr81Ox/
pe4xssXBu+J7wXSHr9GwH4t2XnRBLlmYALG+Kyb9t7k=
-----END RSA PRIVATE KEY-----
"#;

#[test]
fn rsa_matches_openssl_and_decrypts_pkcs1_v15() {
    let message = "CCXT crypto regression";
    let key = Value::from(RSA_TEST_KEY);
    assert_eq!(
        rsa(Value::from(message), key.clone(), Value::from("sha256")),
        "gAedaDXmXPeu4pPILSyj8Y+vWEkzu0TtLTzcuEYPjUna434T72wF3TTOzu/54hIR5av8uiO+TENGfpnMC1CtAs/GI9euxN0clqrQ3u426XjVijcxMIErtSp80Ywd7tvRgNwamfupJ3r7mp92uOVp6L9Ppxcntjp4M+bS8kkVwkM="
    );
    let decrypted = Exchange::default().decrypt_private_key(
        key,
        Value::from("E6YOZGUKmqfHAXE2XDeIg15txvbnx4jmSn6xoGnwuNNBHar/S6zEwMmKrT3As4COFe15DTm4ZopGQLo849aiQre4bQI7vY3tzlUcrueRygE/+XhyzEftHq3PxjBotDO+o1CX7FoouZi/mC2/rVwpqOybgXef5TEQnn01EHX4xkI="),
    );
    let expected = message
        .bytes()
        .map(|byte| Value::Int(i64::from(byte)))
        .collect();
    assert_eq!(decrypted, Value::Array(expected));
}

#[test]
fn ecdsa_keeps_recoverable_signature_and_short_digest_rejection() {
    // Ethereum vector used in k256 0.13's RFC 6979 compatibility test.
    let key = Value::from("4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318");
    let transaction =
        "e9808504e3b29200831e848094f0109fc8df283027b6285cc889f5aa624eac1f55843b9aca0080018080";
    let bytes: Vec<_> = (0..transaction.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&transaction[index..index + 2], 16).unwrap())
        .collect();
    let digest = Value::from(format!("{:x}", Keccak256::digest(bytes)));
    let signature = ecdsa(digest, key.clone(), Value::Null, Value::Null);
    assert_eq!(
        signature["r"].as_str(),
        Some("c9cf86333bcb065d140032ecaab5d9281bde80f21b9687b3e94161de42d51895")
    );
    assert_eq!(
        signature["s"].as_str(),
        Some("727a108a0b8d101465414033c3f705a9c7b826e596766046ee1183dbc8aeaa68")
    );
    assert_eq!(signature["v"].as_i64(), Some(0));
    assert!(ecdsa(Value::from("01"), key, Value::Null, Value::Null).is_empty());
}

#[test]
fn ed25519_matches_rfc_8032_empty_message() {
    let seed: [u8; 32] = [
        0x9d, 0x61, 0xb1, 0x9d, 0xef, 0xfd, 0x5a, 0x60, 0xba, 0x84, 0x4a, 0xf4, 0x92, 0xec, 0x2c,
        0xc4, 0x44, 0x49, 0xc5, 0x69, 0x7b, 0x32, 0x69, 0x19, 0x70, 0x3b, 0xac, 0x03, 0x1c, 0xae,
        0x7f, 0x60,
    ];
    let seed = Value::Array(
        seed.into_iter()
            .map(|byte| Value::Int(i64::from(byte)))
            .collect(),
    );
    assert_eq!(
        eddsa(Value::Array(Vec::new()), seed, Value::Null),
        "5VZDAMNgrHKQhuLMgG6CioSHfx645dl02HPgZSJJAVVfuIIVkKM7rMYeOXAc+bRr0lv18FlbviRlUUFDjnoQCw=="
    );
}
