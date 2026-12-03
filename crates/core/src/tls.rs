//! The process's TLS crypto provider.

pub fn install_crypto_provider() {
    // Reqwest is built without a provider of its own, which would compile aws-lc's C sources on every cold build.
    // Building any reqwest client without one panics, even for plain HTTP...
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        #[cfg(not(target_os = "emscripten"))]
        let _ = rustls::crypto::ring::default_provider().install_default();
        #[cfg(target_os = "emscripten")]
        let _ = rustls_rustcrypto::provider().install_default();
    }
}
