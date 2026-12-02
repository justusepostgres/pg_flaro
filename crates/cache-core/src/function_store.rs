//! Thread-safe Function catalog persistence boundary. No Lua handles cross it.
use std::{io, sync::mpsc, time::Duration};

pub struct Save {
    pub payload: Vec<u8>,
    /// Optional ACL catalog committed in the same transaction as this Function catalog.
    pub acl: Option<Vec<u8>>,
    pub data: Option<crate::persistence::Batch>,
    /// The database worker sends this only after the transaction commits.
    pub done: mpsc::SyncSender<()>,
}
pub struct Catalog {
    pub initial: Option<Vec<u8>>,
    pub writer: Writer,
}
pub struct Writer {
    sender: mpsc::SyncSender<Save>,
    uncertain: bool,
    label: &'static str,
}
pub fn channel(initial: Option<Vec<u8>>) -> (Catalog, mpsc::Receiver<Save>) {
    channel_named(initial, "Function")
}
pub(crate) fn channel_named(
    initial: Option<Vec<u8>>,
    label: &'static str,
) -> (Catalog, mpsc::Receiver<Save>) {
    let (sender, receiver) = mpsc::sync_channel(1);
    (
        Catalog {
            initial,
            writer: Writer {
                sender,
                uncertain: false,
                label,
            },
        },
        receiver,
    )
}
impl Writer {
    pub fn is_uncertain(&self) -> bool {
        self.uncertain
    }
    pub fn save(&mut self, payload: Vec<u8>) -> io::Result<()> {
        self.save_with_timeout(payload, Duration::from_secs(30))
    }
    pub(crate) fn save_catalogs(
        &mut self,
        payload: Vec<u8>,
        acl: Option<Vec<u8>>,
        data: Option<crate::persistence::Batch>,
    ) -> io::Result<()> {
        self.send(payload, acl, data, Duration::from_secs(30))
    }
    fn save_with_timeout(&mut self, payload: Vec<u8>, timeout: Duration) -> io::Result<()> {
        self.send(payload, None, None, timeout)
    }
    fn send(
        &mut self,
        payload: Vec<u8>,
        acl: Option<Vec<u8>>,
        data: Option<crate::persistence::Batch>,
        timeout: Duration,
    ) -> io::Result<()> {
        if self.uncertain {
            return Err(io::Error::other(format!(
                "{} catalog commit uncertain; restart required",
                self.label
            )));
        }
        let (done, ack) = mpsc::sync_channel(1);
        self.sender
            .try_send(Save {
                payload,
                acl,
                data,
                done,
            })
            .map_err(|_| io::Error::other(format!("{} catalog writer unavailable", self.label)))?;
        if ack.recv_timeout(timeout).is_err() {
            self.uncertain = true;
            return Err(io::Error::other(format!(
                "{} catalog commit uncertain; restart required",
                self.label
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn acknowledgement_is_required_and_preserves_binary_payload() {
        let (mut catalog, receiver) = channel(Some(vec![0, 255, 1]));
        assert_eq!(catalog.initial, Some(vec![0, 255, 1]));
        std::thread::scope(|scope| {
            let worker = scope.spawn(move || {
                let request = receiver.recv().unwrap();
                assert_eq!(request.payload, vec![0, 255, 2]);
                request.done.send(()).unwrap();
            });
            catalog.writer.save(vec![0, 255, 2]).unwrap();
            worker.join().unwrap();
        });
    }
    #[test]
    fn late_commit_prevents_further_catalog_writes() {
        let (mut catalog, receiver) = channel(None);
        assert!(catalog
            .writer
            .save_with_timeout(vec![1], Duration::ZERO)
            .is_err());
        let pending = receiver.recv().unwrap();
        assert_eq!(pending.payload, vec![1]);
        assert!(pending.done.send(()).is_err());
        assert!(catalog
            .writer
            .save(vec![2])
            .unwrap_err()
            .to_string()
            .contains("uncertain"));
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
    }
}
