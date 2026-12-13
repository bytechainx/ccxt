pub(crate) mod pkcs1v15 {
    use std::marker::PhantomData;

    use rsa_backend::pkcs1v15::Signature;
    use rsa_backend::signature::{Error, Signer};

    // The rest of the runtime still uses digest 0.10 for hashing and HMAC.
    // RSA 0.10 needs its own SHA-256 type from digest 0.11.
    pub(crate) struct SigningKey<D> {
        key: rsa_backend::pkcs1v15::SigningKey<rsa_backend::sha2::Sha256>,
        digest: PhantomData<D>,
    }

    impl SigningKey<sha2::Sha256> {
        pub(crate) fn new(key: rsa_backend::PrivateKey) -> Self {
            Self {
                key: rsa_backend::pkcs1v15::SigningKey::new(key),
                digest: PhantomData,
            }
        }
    }

    impl Signer<Signature> for SigningKey<sha2::Sha256> {
        fn try_sign(&self, message: &[u8]) -> Result<Signature, Error> {
            self.key.try_sign(message)
        }
    }
}

pub(crate) mod ecdsa {
    use k256_backend::ecdsa::{Error, RecoveryId, Signature};

    pub(crate) struct SigningKey(k256_backend::ecdsa::SigningKey);
    pub(crate) struct VerifyingKey<'a>(&'a k256_backend::ecdsa::VerifyingKey);

    impl SigningKey {
        pub(crate) fn from_slice(key: &[u8]) -> Result<Self, Error> {
            k256_backend::ecdsa::SigningKey::from_slice(key).map(Self)
        }

        pub(crate) fn sign_prehash_recoverable(
            &self,
            digest: &[u8],
        ) -> Result<(Signature, RecoveryId), Error> {
            // Keep the original rejection of digests shorter than half the field width.
            if digest.len() < 16 {
                return Err(Error::new());
            }
            Ok(self.0.sign_prehash_recoverable(digest))
        }

        pub(crate) fn verifying_key(&self) -> VerifyingKey<'_> {
            VerifyingKey(self.0.verifying_key())
        }
    }

    impl VerifyingKey<'_> {
        pub(crate) fn to_encoded_point(&self, compress: bool) -> k256_backend::Sec1Point {
            self.0.to_sec1_point(compress)
        }
    }
}
