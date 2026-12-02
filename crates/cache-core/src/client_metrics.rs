//! Connection counters shared with EXEC shadows and nested Lua invocations.
use std::{cell::Cell, rc::Rc, sync::Arc};

#[derive(Clone, Default)]
pub(crate) struct CommandCounter {
    local: Rc<Cell<u64>>,
    server: Option<Arc<crate::server_info::Counters>>,
}
impl CommandCounter {
    pub(crate) fn for_server(server: Arc<crate::server_info::Counters>) -> Self {
        Self {
            local: Rc::default(),
            server: Some(server),
        }
    }
    pub(crate) fn get(&self) -> u64 {
        self.local.get()
    }
    pub(crate) fn on_completion(&self) -> Completion {
        Completion(self.clone())
    }
    pub(crate) fn restore(&self, value: u64) {
        if let Some(server) = &self.server {
            server.undo_commands(self.get().wrapping_sub(value));
        }
        self.local.set(value);
    }
    pub(crate) fn completed(&self) {
        self.local.set(self.local.get().wrapping_add(1));
        if let Some(server) = &self.server {
            server.command_completed();
        }
    }
}

/// Count after handler execution, including early execution errors.
pub(crate) struct Completion(CommandCounter);
impl Drop for Completion {
    fn drop(&mut self) {
        self.0.completed();
    }
}
