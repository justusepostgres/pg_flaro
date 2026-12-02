use super::Registry;
use crate::server::client_state::BlockedClients;
use std::collections::HashSet;

impl Registry {
    pub(crate) fn expire_idle(
        &mut self,
        now_ms: i64,
        blocked: &BlockedClients,
        deferred: &mut HashSet<usize>,
    ) -> usize {
        let timeout = self.config.timeout_seconds;
        if timeout == 0 || now_ms < self.next_idle_check_ms {
            return 0;
        }
        self.next_idle_check_ms = now_ms.saturating_add(100);
        let mut removed = 0;
        self.retain(|token, client| {
            // Redis exempts blocked commands, including commands postponed by
            // CLIENT PAUSE. NO-EVICT only affects memory-pressure eviction.
            let expired = client.waiting.is_none()
                && !client.paused
                && now_ms / 1000 - client.state.transport.last_interaction_ms / 1000
                    > i64::from(timeout);
            if expired {
                blocked.borrow_mut().remove(&client.state.id);
                deferred.remove(token);
                removed += 1;
            }
            !expired
        });
        removed
    }
}
