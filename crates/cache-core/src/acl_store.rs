//! ACL metadata uses commit acknowledgements, independently of cache write-behind.
//! The shared transport never carries plaintext credentials or principal identities.
pub use crate::function_store::{Catalog, Save, Writer};
pub fn channel(initial: Option<Vec<u8>>) -> (Catalog, std::sync::mpsc::Receiver<Save>) {
    crate::function_store::channel_named(initial, "ACL")
}
