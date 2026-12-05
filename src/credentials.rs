use crate::models::{AccessMode, ConnectionProfile, DbDriver, TlsMode};
use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use anyhow::{anyhow, Result};
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs;
use std::path::PathBuf;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct EncryptedVaultFile {
    version: u8,
    nonce_b64: String,
    ciphertext_b64: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CredentialVault {
    pub profiles: Vec<ConnectionProfile>,
}

impl CredentialVault {
    pub fn vault_path() -> PathBuf {
        let mut dir = dirs::config_dir().unwrap_or_else(|| PathBuf::from("."));
        dir.push("HashBangSqlStudio");
        let _ = fs::create_dir_all(&dir);
        dir.push("credentials.vault.json");
        dir
    }

    fn derive_key(master_passphrase: &str) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(b"HashBangLLC-SQL-Studio-Vault-v1:");
        hasher.update(master_passphrase.as_bytes());
        let result = hasher.finalize();
        let mut key = [0u8; 32];
        key.copy_from_slice(&result[..32]);
        key
    }

    pub fn save_encrypted(&self, master_passphrase: &str) -> Result<()> {
        let key_bytes = Self::derive_key(master_passphrase);
        let key = Key::<Aes256Gcm>::from_slice(&key_bytes);
        let cipher = Aes256Gcm::new(key);

        let mut nonce_bytes = [0u8; 12];
        rand::thread_rng().fill_bytes(&mut nonce_bytes);
        let nonce = Nonce::from_slice(&nonce_bytes);

        let plaintext = serde_json::to_vec(self)?;
        let ciphertext = cipher
            .encrypt(nonce, plaintext.as_ref())
            .map_err(|e| anyhow!("Vault encryption failed: {e}"))?;

        let wrapper = EncryptedVaultFile {
            version: 1,
            nonce_b64: B64.encode(nonce_bytes),
            ciphertext_b64: B64.encode(ciphertext),
        };

        fs::write(Self::vault_path(), serde_json::to_string_pretty(&wrapper)?)?;
        Ok(())
    }

    pub fn load_encrypted(master_passphrase: &str) -> Result<Self> {
        let path = Self::vault_path();
        if !path.exists() {
            return Ok(Self::with_default_demo());
        }

        let content = fs::read_to_string(path)?;
        let wrapper: EncryptedVaultFile = serde_json::from_str(&content)?;
        let nonce_bytes = B64.decode(&wrapper.nonce_b64)?;
        let ciphertext = B64.decode(&wrapper.ciphertext_b64)?;

        let key_bytes = Self::derive_key(master_passphrase);
        let key = Key::<Aes256Gcm>::from_slice(&key_bytes);
        let cipher = Aes256Gcm::new(key);
        let nonce = Nonce::from_slice(&nonce_bytes);

        let plaintext = cipher
            .decrypt(nonce, ciphertext.as_ref())
            .map_err(|_| anyhow!("Invalid vault passphrase or corrupted vault file"))?;

        let vault: CredentialVault = serde_json::from_slice(&plaintext)?;
        Ok(vault)
    }

    pub fn with_default_demo() -> Self {
        Self {
            profiles: vec![
                ConnectionProfile {
                    id: "demo_sqlite".to_string(),
                    name: "Local Demo (SQLite)".to_string(),
                    driver: DbDriver::Sqlite,
                    host: "localhost".to_string(),
                    port: 0,
                    database: "hashbang_demo.db".to_string(),
                    username: String::new(),
                    password: String::new(),
                    api_key: String::new(),
                    access_mode: AccessMode::Standard,
                    tls_mode: TlsMode::Disable,
                    ca_cert_path: None,
                    client_cert_path: None,
                    client_key_path: None,
                },
                ConnectionProfile {
                    id: "local_pg".to_string(),
                    name: "Local PostgreSQL (TLS)".to_string(),
                    driver: DbDriver::Postgres,
                    host: "127.0.0.1".to_string(),
                    port: 5432,
                    database: "postgres".to_string(),
                    username: "postgres".to_string(),
                    password: String::new(),
                    api_key: String::new(),
                    access_mode: AccessMode::Standard,
                    tls_mode: TlsMode::Prefer,
                    ca_cert_path: None,
                    client_cert_path: None,
                    client_key_path: None,
                },
            ],
        }
    }
}
