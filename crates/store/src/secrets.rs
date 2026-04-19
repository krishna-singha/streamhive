use crate::workspace::{Result, StoreError};
use connector_sdk::Secrets;
use keyring::Entry;

const SERVICE_NAME: &str = "streamhive";

pub struct SecretStore;

impl SecretStore {
    fn entry(connection_id: &str, field: &str) -> Result<Entry> {
        let account = format!("{connection_id}:{field}");
        Entry::new(SERVICE_NAME, &account).map_err(|e| StoreError::Keyring(e.to_string()))
    }

    pub fn set_secret(connection_id: &str, field: &str, value: &str) -> Result<()> {
        let entry = Self::entry(connection_id, field)?;
        entry
            .set_password(value)
            .map_err(|e| StoreError::Keyring(e.to_string()))
    }

    pub fn clear_secret(connection_id: &str, field: &str) -> Result<()> {
        let entry = Self::entry(connection_id, field)?;
        match entry.delete_credential() {
            Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
            Err(e) => Err(StoreError::Keyring(e.to_string())),
        }
    }

    pub fn load_secrets(connection_id: &str, fields: &[String]) -> Result<Secrets> {
        let mut secrets = Secrets::default();
        for field in fields {
            let entry = Self::entry(connection_id, field)?;
            match entry.get_password() {
                Ok(val) => secrets.insert(field.clone(), val),
                Err(keyring::Error::NoEntry) => {}
                Err(e) => return Err(StoreError::Keyring(e.to_string())),
            }
        }
        Ok(secrets)
    }

    pub fn clear_all_for_connection(connection_id: &str, fields: &[String]) -> Result<()> {
        for field in fields {
            Self::clear_secret(connection_id, field)?;
        }
        Ok(())
    }
}
