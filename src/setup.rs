use anyhow::Result;
use binance_sdk::{
    config::{ConfigurationRestApi, PrivateKey},
    spot::{SpotRestApi, rest_api::GetAccountParams},
};
use ed25519_dalek::{
    SigningKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey},
};
use rand_core::OsRng;
use std::io::{self, Write};
use std::path::Path;

fn write_secret_file(path: &Path, content: &[u8]) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)?;
        file.write_all(content)?;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    }
    #[cfg(not(unix))]
    {
        std::fs::write(path, content)?;
    }
    Ok(())
}

pub fn generate_ed25519_keypair(priv_path: &Path) -> Result<String> {
    if let Some(parent) = priv_path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }

    let signing_key = SigningKey::generate(&mut OsRng);
    let priv_pem = signing_key.to_pkcs8_pem(Default::default())?;
    let pub_pem = signing_key.verifying_key().to_public_key_pem(Default::default())?;

    write_secret_file(priv_path, priv_pem.as_bytes())?;

    Ok(pub_pem)
}

fn prompt(label: &str) -> Result<String> {
    print!("{label}");
    io::stdout().flush()?;
    let mut input = String::new();
    io::stdin().read_line(&mut input)?;
    Ok(input.trim().to_string())
}

pub async fn run_setup_wizard() -> Result<()> {
    println!("=== Binance Bot Ed25519 API Key Setup ===");

    let raw_path = prompt("Private key path [./keys/binance_testnet_ed25519.pem]: ")?;
    let key_path = if raw_path.is_empty() {
        "./keys/binance_testnet_ed25519.pem".to_string()
    } else {
        raw_path
    };
    let path = Path::new(&key_path);

    let pub_pem = if path.exists() {
        let overwrite = prompt("Key file already exists. Overwrite? [y/N]: ")?;
        if matches!(overwrite.to_ascii_lowercase().as_str(), "y" | "yes") {
            generate_ed25519_keypair(path)?
        } else {
            use ed25519_dalek::pkcs8::DecodePrivateKey;
            let raw = std::fs::read_to_string(path)?;
            let sk = SigningKey::from_pkcs8_pem(&raw)?;
            sk.verifying_key().to_public_key_pem(Default::default())?
        }
    } else {
        generate_ed25519_keypair(path)?
    };

    println!("\nPrivate key saved to: {key_path}");
    println!("Copy this Public Key PEM and register it on Binance:\n");
    println!("{pub_pem}");
    println!("Steps:");
    println!("  1. Spot Testnet:    https://testnet.binance.vision  (or Futures Testnet: https://testnet.binancefuture.com)");
    println!("  2. Create / Generate Ed25519 API Key and paste the Public Key above.");
    println!("  3. Paste the resulting API Key below (leave empty to write .env without testing).\n");

    let api_key = prompt("BINANCE_API_KEY: ")?;
    let testnet_raw = prompt("Use Testnet? [Y/n]: ")?;
    let testnet = !matches!(testnet_raw.to_ascii_lowercase().as_str(), "n" | "no");

    let existing_futures_lines: Vec<String> = if Path::new(".env").exists() {
        let overwrite = prompt("Existing .env found. Overwrite? [y/N]: ")?;
        if !matches!(overwrite.to_ascii_lowercase().as_str(), "y" | "yes") {
            println!("Kept existing .env unchanged.");
            return Ok(());
        }
        std::fs::read_to_string(".env")
            .unwrap_or_default()
            .lines()
            .filter(|l| {
                let t = l.trim();
                t.starts_with("BINANCE_FUTURES_API_KEY=")
                    || t.starts_with("BINANCE_FUTURES_API_SECRET=")
            })
            .map(ToString::to_string)
            .collect()
    } else {
        Vec::new()
    };

    let mut env_content = format!(
        "BINANCE_API_KEY={api_key}\n\
         BINANCE_API_SECRET=\n\
         BINANCE_PRIVATE_KEY_PATH={key_path}\n\
         BINANCE_PRIVATE_KEY_PASSPHRASE=\n\
         BINANCE_TESTNET={testnet}\n\
         RUST_LOG=info,binance_bot=debug\n"
    );
    for line in existing_futures_lines {
        env_content.push_str(&line);
        env_content.push('\n');
    }
    write_secret_file(Path::new(".env"), env_content.as_bytes())?;
    println!("Wrote .env (git-ignored, mode 0600).");

    if !api_key.is_empty() {
        println!("Testing Spot {} authentication...", if testnet { "Testnet" } else { "Production" });
        let conf = ConfigurationRestApi::builder()
            .api_key(api_key)
            .private_key(PrivateKey::File(key_path))
            .build()?;
        let rest = if testnet {
            SpotRestApi::testnet(conf)
        } else {
            SpotRestApi::production(conf)
        };
        match rest.get_account(GetAccountParams::default()).await {
            Ok(resp) => match resp.data().await {
                Ok(acct) => {
                    let count = acct.balances.as_ref().map(|b| b.len()).unwrap_or(0);
                    println!("Auth OK! Account reachable ({count} asset balances returned).");
                }
                Err(err) => println!("Auth response parse failed: {err}"),
            },
            Err(err) => println!("Auth check failed: {err}"),
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::pkcs8::DecodePrivateKey;

    #[test]
    fn test_generate_ed25519_keypair_writes_valid_pkcs8_pem() {
        let dir = std::env::temp_dir().join(format!("binance_bot_keygen_{}", std::process::id()));
        let priv_path = dir.join("test_ed25519.pem");
        let pub_pem = generate_ed25519_keypair(&priv_path).expect("keygen should succeed");

        assert!(pub_pem.contains("BEGIN PUBLIC KEY"));
        let priv_pem = std::fs::read_to_string(&priv_path).expect("read private pem");
        assert!(priv_pem.contains("BEGIN PRIVATE KEY"));
        let decoded = SigningKey::from_pkcs8_pem(&priv_pem).expect("valid pkcs8 pem");
        assert_eq!(
            decoded.verifying_key().to_public_key_pem(Default::default()).unwrap(),
            pub_pem
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
