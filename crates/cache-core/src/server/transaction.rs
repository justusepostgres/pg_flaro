//! Connection queues, optimistic WATCH guards, and atomic EXEC admission.
use super::{client_state::State, Engine, Sink, MAX_OUTPUT};
use crate::{
    cluster::{self, Cluster},
    now_ms,
    protocol::{Reply, MAX_FRAME},
};
#[cfg(test)]
mod acl_tests;
#[cfg(test)]
mod config_tests;
#[cfg(test)]
mod function_tests;
#[cfg(test)]
mod pause_tests;

#[derive(Clone, Default)]
pub(super) struct Transaction {
    commands: Vec<Vec<Vec<u8>>>,
    bytes: usize,
    argument_memory: Option<usize>,
    dirty: bool,
    may_replicate: bool,
}
impl Transaction {
    pub(super) fn may_replicate(&self) -> bool {
        self.may_replicate
    }
    pub(super) fn command_count(&self) -> usize {
        self.commands.len()
    }

    pub(super) fn argument_memory(&self) -> usize {
        self.argument_memory.unwrap_or_else(|| {
            self.commands
                .iter()
                .flatten()
                .map(|arg| arg.len() + std::mem::size_of::<usize>())
                .sum()
        })
    }

    pub(super) fn allocated_memory(&self) -> usize {
        self.commands.capacity() * std::mem::size_of::<Vec<Vec<u8>>>()
            + self
                .commands
                .iter()
                .map(|command| {
                    command.capacity() * std::mem::size_of::<Vec<u8>>()
                        + command.iter().map(Vec::capacity).sum::<usize>()
                })
                .sum::<usize>()
    }
    pub(super) fn reject(&mut self) {
        self.dirty = true;
    }
}
pub(super) enum Outcome {
    Reply(Reply),
    Encoded(Vec<u8>),
    Deferred,
}
const ABORT: Reply = Reply::Error("EXECABORT Transaction discarded because of previous errors.");

#[cfg(test)]
pub(super) fn handle(
    state: &mut State,
    a: &[&[u8]],
    engine: &mut Engine,
    sink: &mut Sink,
    cluster: &Option<Cluster>,
    asking: bool,
    scripts: &std::cell::RefCell<crate::engine::scripting::Session>,
) -> Option<Outcome> {
    handle_serviced(
        state,
        a,
        engine,
        sink,
        cluster,
        asking,
        super::busy_network::Scripts {
            policy: None,
            session: scripts,
            network: None,
        },
    )
}
pub(super) fn handle_serviced(
    state: &mut State,
    a: &[&[u8]],
    engine: &mut Engine,
    sink: &mut Sink,
    cluster: &Option<Cluster>,
    asking: bool,
    scripts: super::busy_network::Scripts<'_, '_>,
) -> Option<Outcome> {
    // Ordinary GET/SET traffic must not acquire a clock snapshot just to learn
    // that it is outside a transaction.
    if !involves_transaction(state, a) {
        return None;
    }
    let may_replicate = super::client_pause::may_replicate(engine, &scripts.session.borrow(), a);
    let prepared = prepare_classified(
        state,
        a,
        engine,
        cluster.as_ref(),
        asking,
        QueueContext {
            now: now_ms(),
            busy: false,
            may_replicate,
        },
    )?;
    Some(match prepared {
        Preparation::Reply(reply) => Outcome::Reply(reply),
        Preparation::Execute => {
            let before = state.command_counter.get();
            let outcome = exec(state, engine, sink, cluster, asking, scripts);
            if matches!(outcome, Outcome::Deferred) {
                state.command_counter.restore(before);
            }
            outcome
        }
    })
}
pub(super) fn involves_transaction(state: &State, args: &[&[u8]]) -> bool {
    state.transaction.is_some()
        || [
            b"MULTI".as_slice(),
            b"EXEC",
            b"DISCARD",
            b"WATCH",
            b"UNWATCH",
        ]
        .iter()
        .any(|name| args[0].eq_ignore_ascii_case(name))
}

pub(super) enum Preparation {
    Reply(Reply),
    Execute,
}

/// Validate and process transaction controls/queueing without borrowing the
/// persistence sink or Lua session. Busy observations must not expire fields in
/// the active script's dataset snapshot.
pub(super) fn prepare(
    state: &mut State,
    a: &[&[u8]],
    engine: &mut Engine,
    cluster: Option<&Cluster>,
    asking: bool,
    now: i64,
    busy: bool,
) -> Option<Preparation> {
    // Busy controls cannot borrow the executing Lua session. Allowed busy
    // commands do not invoke Functions; EVAL flags can be read from the engine.
    let may_replicate = engine
        .script_may_write(a)
        .unwrap_or_else(|| cluster::may_replicate(a));
    prepare_classified(
        state,
        a,
        engine,
        cluster,
        asking,
        QueueContext {
            now,
            busy,
            may_replicate,
        },
    )
}
struct QueueContext {
    now: i64,
    busy: bool,
    may_replicate: bool,
}
fn prepare_classified(
    state: &mut State,
    a: &[&[u8]],
    engine: &mut Engine,
    cluster: Option<&Cluster>,
    asking: bool,
    context: QueueContext,
) -> Option<Preparation> {
    let QueueContext {
        now,
        busy,
        may_replicate,
    } = context;
    state.refresh_watch_status(engine);
    let is = |name: &[u8]| a[0].eq_ignore_ascii_case(name);
    if !involves_transaction(state, a) {
        return None;
    }
    // Redis executes these immediately rather than queuing them.
    if (is(b"RESET") && a.len() == 1) || is(b"QUIT") {
        return None;
    }
    if let Err(error) = cluster::validate_command(a) {
        if is(b"EXEC") && state.transaction.take().is_some() {
            state.clear_watches();
            return Some(Preparation::Reply(Reply::Error("EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command")));
        }
        if let Some(tx) = &mut state.transaction {
            tx.dirty = true;
        }
        return Some(Preparation::Reply(error));
    }
    if let Some(error) = state.authorize(a) {
        if is(b"EXEC") {
            state.transaction = None;
            state.clear_watches();
            let reason = match error {
                Reply::Error(value) => value.as_bytes().to_vec(),
                Reply::OwnedError(value) => value.into_bytes(),
                Reply::BinaryError(value) => value,
                _ => unreachable!(),
            };
            return Some(Preparation::Reply(Reply::BinaryError(
                [
                    b"EXECABORT Transaction discarded because of: ".as_slice(),
                    &reason,
                ]
                .concat(),
            )));
        }
        if let Some(tx) = &mut state.transaction {
            tx.reject();
        }
        return Some(Preparation::Reply(error));
    }
    if is(b"WATCH") {
        if state.transaction.is_some() {
            state.command_counter.completed();
            return Some(Preparation::Reply(Reply::Error(
                "ERR WATCH inside MULTI is not allowed",
            )));
        }
        if !busy {
            engine.expire_hash_fields(now);
        }
        if let Some(cluster) = cluster {
            if let Some(error) = cluster.route(a, asking, engine, now) {
                return Some(Preparation::Reply(error));
            }
        }
        state.command_counter.completed();
        if state
            .watches
            .iter()
            .any(|(key, watch)| engine.watch_dirty(key, watch, now))
        {
            return Some(Preparation::Reply(Reply::Simple("OK")));
        }
        let bytes = state.watches.keys().map(|k| k.len() + 64).sum::<usize>()
            + a[1..].iter().map(|k| k.len() + 64).sum::<usize>();
        if bytes > MAX_FRAME {
            return Some(Preparation::Reply(Reply::Error(
                "ERR watched keys exceed maximum size",
            )));
        }
        for key in &a[1..] {
            state.watches.entry(key.to_vec()).or_insert_with(|| {
                if busy {
                    engine.watch_without_expiring(key, now)
                } else {
                    engine.watch(key, now)
                }
            });
        }
        return Some(Preparation::Reply(Reply::Simple("OK")));
    }
    if is(b"UNWATCH") && state.transaction.is_none() {
        state.command_counter.completed();
        state.clear_watches();
        return Some(Preparation::Reply(Reply::Simple("OK")));
    }
    if is(b"MULTI") {
        state.command_counter.completed();
        if state.transaction.is_some() {
            return Some(Preparation::Reply(Reply::Error(
                "ERR MULTI calls can not be nested",
            )));
        }
        state.transaction = Some(Transaction::default());
        return Some(Preparation::Reply(Reply::Simple("OK")));
    }
    if is(b"DISCARD") {
        state.command_counter.completed();
        return Some(Preparation::Reply(if state.transaction.take().is_some() {
            state.clear_watches();
            Reply::Simple("OK")
        } else {
            Reply::Error("ERR DISCARD without MULTI")
        }));
    }
    if is(b"EXEC") {
        return Some(Preparation::Execute);
    }
    let tx = state.transaction.as_mut().expect("active transaction");
    if let Some(cluster) = cluster {
        if let Some(error) = cluster.route(a, asking, engine, now) {
            tx.dirty = true;
            return Some(Preparation::Reply(error));
        }
    }
    // Redis acknowledges valid commands but stores nothing once this queue
    // cannot execute. Keep validation/ACL/routing errors above this fast exit.
    if tx.dirty
        || state
            .watches
            .iter()
            .any(|(key, watch)| engine.watch_changed(key, watch))
    {
        return Some(Preparation::Reply(Reply::Simple("QUEUED")));
    }
    let bytes = a.iter().map(|v| v.len() + 32).sum::<usize>();
    if tx.bytes.saturating_add(bytes) > MAX_FRAME || tx.commands.len() >= 4096 {
        tx.dirty = true;
        return Some(Preparation::Reply(Reply::Error(
            "ERR transaction queue exceeds maximum size",
        )));
    }
    tx.argument_memory = Some(
        tx.argument_memory()
            + a.iter()
                .map(|arg| arg.len() + std::mem::size_of::<usize>())
                .sum::<usize>(),
    );
    tx.bytes += bytes;
    tx.may_replicate |= may_replicate;
    tx.commands.push(a.iter().map(|v| v.to_vec()).collect());
    Some(Preparation::Reply(Reply::Simple("QUEUED")))
}
fn exec(
    state: &mut State,
    engine: &mut Engine,
    sink: &mut Sink,
    cluster: &Option<Cluster>,
    asking: bool,
    mut scripts: super::busy_network::Scripts<'_, '_>,
) -> Outcome {
    let Some(tx) = state.transaction.take() else {
        state.command_counter.completed();
        return Outcome::Reply(Reply::Error("ERR EXEC without MULTI"));
    };
    let now = now_ms();
    engine.expire_hash_fields(now);
    // Redis checks the aggregate key set before running EXEC, including before
    // dirty-queue and WATCH checks. Check migration presence on the entire set.
    if let Some(cluster) = cluster {
        for command in &tx.commands {
            let args: Vec<_> = command.iter().map(Vec::as_slice).collect();
            if let Some(error) = cluster.flush_guard(&args) {
                state.clear_watches();
                return Outcome::Reply(error);
            }
        }
        let keys: Vec<_> = tx
            .commands
            .iter()
            .flat_map(|command| {
                let a: Vec<_> = command.iter().map(Vec::as_slice).collect();
                cluster::command_keys(&a)
            })
            .collect();
        if let Some(error) = cluster.route_keys(keys, asking, engine, now) {
            state.clear_watches();
            return Outcome::Reply(error);
        }
    }
    // Routing rejects before Redis calls EXEC; all returns below complete it.
    let _completion = state.command_counter.on_completion();
    if tx.dirty {
        state.clear_watches();
        return Outcome::Reply(ABORT);
    }
    if state
        .watches
        .iter()
        .any(|(key, watch)| engine.watch_dirty(key, watch, now))
    {
        state.clear_watches();
        return Outcome::Reply(Reply::NullArray);
    }
    let has_catalog = tx
        .commands
        .iter()
        .any(|args| args[0].eq_ignore_ascii_case(b"FUNCTION"));
    let has_acl = state.acl.is_some()
        && tx.commands.iter().any(|args| {
            args[0].eq_ignore_ascii_case(b"ACL")
                && args.get(1).is_some_and(|sub| {
                    sub.eq_ignore_ascii_case(b"SETUSER") || sub.eq_ignore_ascii_case(b"DELUSER")
                })
        });
    let session_cell = scripts.session;
    if (has_catalog && session_cell.borrow().catalog_persistent())
        || (has_acl
            && state
                .acl
                .as_ref()
                .is_some_and(crate::acl::Connection::persistent))
    {
        // Capture deferred collection snapshots before speculative EXEC writes.
        if let Err(error) = sink.barrier(engine) {
            session_cell.borrow().request_stop();
            state.clear_watches();
            return Outcome::Reply(Reply::OwnedError(format!("MISCONF {error}")));
        }
    }
    let mut session_owner = has_catalog.then(|| session_cell.borrow_mut());
    let catalog_scope = std::cell::RefCell::new(match session_owner.as_mut() {
        Some(session) => match session.begin_catalog_transaction() {
            Ok(scope) => Some(scope),
            Err(error) => {
                state.clear_watches();
                return Outcome::Reply(error);
            }
        },
        None => None,
    });
    let commit_error = std::cell::RefCell::new(None);
    let mut shadow = state.clone();
    shadow.in_exec = true;
    shadow.exec_commands = tx.commands.len();
    shadow.exec_argument_memory = tx.argument_memory();
    shadow.exec_allocated_memory = tx.allocated_memory();
    shadow.clear_watches();
    let acl_scope = std::cell::RefCell::new(if has_acl {
        match state.acl.as_ref().unwrap().begin_transaction() {
            Ok(scope) => {
                shadow.acl = Some(scope.connection.clone());
                Some(scope)
            }
            Err(error) => {
                state.clear_watches();
                return Outcome::Reply(error);
            }
        }
    } else {
        None
    });
    let committed_acl = std::cell::RefCell::new(None);
    let mut output = if shadow.reply_enabled() {
        format!("*{}\r\n", tx.commands.len()).into_bytes()
    } else {
        Vec::new()
    };
    let output_limit = std::cell::Cell::new(false);
    let mut batch_limit = false;
    let self_killed = std::cell::Cell::new(false);
    let has_client_kill = tx.commands.iter().any(|a| {
        a.first()
            .is_some_and(|name| name.eq_ignore_ascii_case(b"CLIENT"))
            && a.get(1)
                .is_some_and(|name| name.eq_ignore_ascii_case(b"KILL"))
    });
    // Snapshot stats before borrowing the sink for persistence admission.
    let stats = sink.stats();
    let has_pause = tx.commands.iter().any(|command| {
        let args: Vec<_> = command.iter().map(Vec::as_slice).collect();
        super::client_pause::is_control(&args)
    });
    let mut staged_pause = scripts
        .network
        .as_ref()
        .map(|network| network.pause.clone())
        .unwrap_or_default();
    let mut staged_config = scripts
        .network
        .as_ref()
        .map(|network| network.clients.config.clone())
        .unwrap_or_default();
    let mut staged_reset = None;
    let expiration_was_paused = engine.expiration_paused;
    let access_was_suppressed = engine.access_no_touch;
    let prior_info = engine.info.clone();
    let result = engine.transact_with_final_admission(
        |staged, admit| {
            for command in &tx.commands {
                staged.access_no_touch = shadow.no_touch;
                let mut close_after_command = false;
                let a: Vec<_> = command.iter().map(Vec::as_slice).collect();
                if a[0].eq_ignore_ascii_case(b"INFO")
                    || crate::engine::scripting::is_invocation(a[0])
                {
                    if let Some(network) = scripts.network.as_ref() {
                        staged.info = network.info_context(false);
                    }
                    staged.info.reset = staged_reset;
                    staged.info.maxclients = staged_config.max_clients;
                    staged.info.cluster_enabled = cluster.is_some();
                }
                if crate::engine::scripting::is_invocation(a[0]) {
                    scripts.policy = shadow.policy(&a);
                }
                let denied = shadow
                    .acl
                    .as_ref()
                    .and_then(|acl| acl.transaction_error_with_info(&a, || shadow.audit_info(&a)));
                let executed = denied.is_none();
                let reply = if let Some(error) = denied {
                    error
                } else if let Some(error) =
                    shadow.acl.as_ref().and_then(|acl| acl.command_error(&a))
                {
                    error
                } else if a[0].eq_ignore_ascii_case(b"ACL") {
                    shadow
                        .acl
                        .as_ref()
                        .and_then(|acl| acl.mutate(&a))
                        .unwrap_or_else(|| shadow.inspect_acl(&a))
                } else if a[0].eq_ignore_ascii_case(b"AUTH") {
                    shadow.auth(&a, cluster.is_some())
                } else if a[0].eq_ignore_ascii_case(b"HELLO") {
                    shadow.hello(&a, cluster.is_some())
                } else if a[0].eq_ignore_ascii_case(b"ASKING") {
                    if cluster.is_some() {
                        Reply::Simple("OK")
                    } else {
                        Reply::Error("ERR cluster support disabled")
                    }
                } else if a[0].eq_ignore_ascii_case(b"UNWATCH") {
                    shadow.clear_watches();
                    Reply::Simple("OK")
                } else if a[0].eq_ignore_ascii_case(b"CLIENT") {
                    if let Some(reply) = staged_pause.execute(&a, now) {
                        staged.expiration_paused = staged_pause.current(now).is_some();
                        reply
                    } else if super::client_kill::is_kill(&a) {
                        let (reply, close) = super::client_kill::execute(
                            &shadow,
                            &a,
                            scripts.network.as_deref_mut(),
                            now,
                        );
                        close_after_command = close;
                        self_killed.set(self_killed.get() || close);
                        reply
                    } else if super::client_list::is_list(&a) {
                        super::client_list::reply(
                            &mut shadow,
                            &a,
                            staged,
                            scripts
                                .network
                                .as_mut()
                                .map(|network| &mut *network.clients),
                        )
                    } else {
                        shadow.execute(&a)
                    }
                } else if a[0].eq_ignore_ascii_case(b"CONFIG") {
                    let reply = staged_config.execute(&a);
                    if a[1].eq_ignore_ascii_case(b"RESETSTAT") && reply == Reply::Simple("OK") {
                        staged_reset = Some(scripts.network.as_ref().map_or_else(
                            || staged.info.counters.snapshot(),
                            |network| network.clients.counters.snapshot(),
                        ));
                    }
                    reply
                } else if a[0].eq_ignore_ascii_case(b"TIME") {
                    super::client_state::time()
                } else if a[0].eq_ignore_ascii_case(b"COMMAND") {
                    cluster::command(&a)
                } else if a[0].eq_ignore_ascii_case(b"CLUSTER") {
                    cluster.as_ref().map_or(
                        Reply::Error("ERR This instance has cluster support disabled"),
                        |cluster| {
                            cluster
                                .execute_read(&a, staged, now)
                                .unwrap_or(Reply::Error(
                                    "ERR cluster mutation inside transactions is not supported",
                                ))
                        },
                    )
                } else if a[0].eq_ignore_ascii_case(b"PGFLARO.STATS") {
                    shadow.command_counter.completed();
                    if !shadow.close_after_reply {
                        shadow.encode_current(&a, &stats, &mut output);
                    }
                    if output.len() > MAX_OUTPUT {
                        output_limit.set(true);
                        break;
                    }
                    continue;
                } else if a[0].eq_ignore_ascii_case(b"FUNCTION") {
                    catalog_scope
                        .borrow_mut()
                        .as_mut()
                        .unwrap()
                        .manage_functions(&a)
                } else if crate::engine::scripting::is_kill(&a) {
                    if let Some(scope) = catalog_scope.borrow().as_ref() {
                        scope.kill()
                    } else {
                        scripts.session.borrow().kill()
                    }
                } else if crate::engine::scripting::is_invocation(a[0]) {
                    if let Some(scope) = catalog_scope.borrow_mut().as_mut() {
                        scripts.execute_on(
                            scope,
                            staged,
                            &a,
                            cluster.as_ref().map(|cluster| (cluster, asking)),
                            now,
                            &mut *admit,
                        )
                    } else {
                        scripts.execute(
                            staged,
                            &a,
                            cluster.as_ref().map(|cluster| (cluster, asking)),
                            now,
                            &mut *admit,
                        )
                    }
                } else {
                    staged.execute(&a, now, &mut *admit)
                };
                if executed {
                    shadow.command_counter.completed();
                }
                if a[0].eq_ignore_ascii_case(b"SCRIPT") {
                    if let Some(scope) = catalog_scope.borrow_mut().as_mut() {
                        scope.synchronize(staged);
                    } else {
                        scripts.session.borrow_mut().synchronize(staged);
                    }
                }
                if !shadow.close_after_reply {
                    shadow.encode_current(&a, &reply, &mut output);
                }
                shadow.close_after_reply |= close_after_command;
                if shadow
                    .acl
                    .as_mut()
                    .is_some_and(|acl| acl.detach_deleted_identity())
                {
                    shadow.close_after_reply = true;
                }
                if output.len() > MAX_OUTPUT {
                    output_limit.set(true);
                    break;
                }
            }
            if let Some(scope) = acl_scope.borrow_mut().as_mut() {
                scope.connection = shadow.acl.as_ref().unwrap().clone();
            }
            vec![]
        },
        |mutations| {
            batch_limit = mutations.iter().map(|m| m.bytes()).sum::<usize>() > sink.pending_limit();
            if output_limit.get() || batch_limit {
                return false;
            }
            let admit =
                |acl: Option<Vec<u8>>, acl_writer: Option<&mut crate::acl_store::Writer>| {
                    if let Some(scope) = catalog_scope.borrow_mut().take() {
                        scope.commit(|functions, writer| {
                            commit_updates(sink, mutations, functions, writer, acl, acl_writer)
                        })
                    } else {
                        commit_updates(sink, mutations, None, None, acl, acl_writer)
                    }
                };
            let result = if let Some(scope) = acl_scope.borrow_mut().take() {
                scope
                    .commit(admit)
                    .map(|connection| *committed_acl.borrow_mut() = Some(connection))
            } else {
                admit(None, None)
            };
            if let Err(error) = result {
                *commit_error.borrow_mut() = Some(error);
                false
            } else {
                true
            }
        },
    );
    // Drop any uncommitted catalog scope before releasing the session borrow.
    drop(catalog_scope);
    drop(session_owner);
    // Pause requests are published with successful persistence admission.
    // A deferred EXEC must not leak a pause that could block its own retry.
    engine.expiration_paused = expiration_was_paused;
    engine.access_no_touch = access_was_suppressed;
    engine.info = prior_info;
    // A connection termination cannot be undone by persistence rejection.
    state.close_after_reply |= self_killed.get();
    if state
        .acl
        .as_ref()
        .is_some_and(crate::acl::Connection::uncertain)
    {
        session_cell.borrow().request_stop();
    }
    if output_limit.get() {
        state.clear_watches();
        return Outcome::Reply(Reply::Error(
            "ERR transaction response exceeds maximum size",
        ));
    }
    if batch_limit {
        state.clear_watches();
        return Outcome::Reply(Reply::Error(
            "ERR transaction persistence batch exceeds maximum size",
        ));
    }
    if let Err(error) = result {
        let error = commit_error.into_inner().unwrap_or(error);
        // Data is restored, but script RNG/library state cannot be rolled back.
        // Return the admission error instead of invisibly running scripts twice.
        if !has_catalog
            && !has_acl
            && !has_client_kill
            && sink.accepted < i64::MAX as u64
            && !tx
                .commands
                .iter()
                .any(|a| crate::engine::scripting::is_invocation(&a[0]))
        {
            state.transaction = Some(tx);
            return Outcome::Deferred;
        }
        state.clear_watches();
        return Outcome::Reply(error);
    }
    if let Some(connection) = committed_acl.into_inner() {
        shadow.acl = Some(connection);
    }
    shadow.in_exec = false;
    shadow.exec_commands = 0;
    shadow.exec_argument_memory = 0;
    shadow.exec_allocated_memory = 0;
    shadow.finish_reply();
    if has_pause {
        engine.expiration_paused = staged_pause.current(now_ms()).is_some();
        if let Some(network) = scripts.network.as_mut() {
            *network.pause = staged_pause;
        }
    }
    *state = shadow;
    if let Some(network) = scripts.network.as_mut() {
        // The command owner is detached here. Its transport allocation must be
        // included when the outer dispatcher applies the committed settings.
        network.clients.config = staged_config;
        if let Some(snapshot) = staged_reset {
            network.clients.counters.reset_to(snapshot);
        }
    }
    Outcome::Encoded(output)
}

fn commit_updates(
    sink: &mut Sink,
    mutations: crate::engine::Mutations,
    functions: Option<Vec<u8>>,
    function_writer: Option<&mut crate::function_store::Writer>,
    acl: Option<Vec<u8>>,
    acl_writer: Option<&mut crate::acl_store::Writer>,
) -> Result<(), Reply> {
    if let (Some(payload), Some(writer)) = (functions, function_writer) {
        sink.commit_catalogs(mutations, payload, acl, writer)
            .map_err(|error| Reply::OwnedError(format!("MISCONF {error}")))
    } else if let (Some(payload), Some(writer)) = (acl, acl_writer) {
        sink.commit_catalog(mutations, payload, writer)
            .map_err(|error| Reply::OwnedError(format!("MISCONF {error}")))
    } else if mutations.is_empty() || sink.submit(mutations) {
        Ok(())
    } else {
        Err(Reply::Error(
            "MISCONF persistence backlog full or unavailable",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn call(state: &mut State, args: &[&[u8]], engine: &mut Engine, sink: &mut Sink) -> Outcome {
        handle(state, args, engine, sink, &None, false, &Default::default()).unwrap()
    }
    #[test]
    fn exec_rechecks_permissions_and_queued_auth_changes_the_shadow_identity() {
        let mut state = State::new();
        let acl = crate::acl::Connection::testing();
        acl.set_user(
            b"reader",
            &[b"on", b"nopass", b"+get", b"+multi", b"+exec", b"~*"],
        );
        state.acl = Some(acl.clone());
        let mut engine = Engine::new(1024 * 1024);
        let (mut sink, _receiver) = super::super::channel(0);
        call(&mut state, &[b"MULTI"], &mut engine, &mut sink);
        call(
            &mut state,
            &[b"AUTH", b"reader", b""],
            &mut engine,
            &mut sink,
        );
        call(&mut state, &[b"SET", b"key", b"v"], &mut engine, &mut sink);
        call(&mut state, &[b"GET", b"key"], &mut engine, &mut sink);
        let Outcome::Encoded(wire) = call(&mut state, &[b"EXEC"], &mut engine, &mut sink) else {
            panic!("EXEC failed");
        };
        assert!(wire.starts_with(b"*3\r\n+OK\r\n-NOPERM ACLs rules changed"));
        assert!(wire.ends_with(b"$-1\r\n"));
        assert!(engine.snapshot(b"key").is_none());
        assert!(state.authorize(&[b"SET", b"key", b"v"]).is_some());
        call(&mut state, &[b"MULTI"], &mut engine, &mut sink);
        call(&mut state, &[b"GET", b"key"], &mut engine, &mut sink);
        acl.set_user(b"reader", &[b"-get"]);
        let Outcome::Encoded(wire) = call(&mut state, &[b"EXEC"], &mut engine, &mut sink) else {
            panic!("EXEC failed");
        };
        assert!(wire.starts_with(b"*1\r\n-NOPERM ACLs rules changed"));
        call(&mut state, &[b"MULTI"], &mut engine, &mut sink);
        assert!(matches!(
            call(&mut state, &[b"GET", b"key"], &mut engine, &mut sink),
            Outcome::Reply(Reply::BinaryError(_))
        ));
        assert!(matches!(
            call(&mut state, &[b"EXEC"], &mut engine, &mut sink),
            Outcome::Reply(ABORT)
        ));
        call(&mut state, &[b"MULTI"], &mut engine, &mut sink);
        acl.set_user(b"reader", &[b"-exec"]);
        assert!(
            matches!(call(&mut state,&[b"EXEC"],&mut engine,&mut sink),Outcome::Reply(Reply::BinaryError(message)) if message.starts_with(b"EXECABORT"))
        );
        assert!(state.transaction.is_none());
    }
    #[test]
    fn sort_indirect_acl_rejection_is_an_execution_error_without_destination_writes() {
        let mut state = State::new();
        let acl = crate::acl::Connection::testing();
        acl.set_user(
            b"sorter",
            &[
                b"on", b"nopass", b"+sort", b"+multi", b"+exec", b"~source", b"~dest",
            ],
        );
        state.acl = Some(acl);
        assert_eq!(
            state.auth(&[b"AUTH", b"sorter", b""], false),
            Reply::Simple("OK")
        );
        let mut engine = Engine::new(1024 * 1024);
        engine.execute(&[b"RPUSH", b"source", b"1"], 1000, |_| true);
        engine.execute(&[b"SET", b"dest", b"unchanged"], 1000, |_| true);
        let (mut sink, _receiver) = super::super::channel(0);
        call(&mut state, &[b"MULTI"], &mut engine, &mut sink);
        assert!(matches!(
            call(
                &mut state,
                &[b"SORT", b"source", b"GET", b"#", b"STORE", b"dest"],
                &mut engine,
                &mut sink
            ),
            Outcome::Reply(Reply::Simple("QUEUED"))
        ));
        let Outcome::Encoded(wire) = call(&mut state, &[b"EXEC"], &mut engine, &mut sink) else {
            panic!("EXEC failed");
        };
        assert_eq!(
            wire,
            b"*1\r\n-ERR GET option of SORT denied due to insufficient ACL permissions.\r\n"
        );
        assert_eq!(
            engine.execute(&[b"GET", b"dest"], 1000, |_| true),
            Reply::Bulk(Some(b"unchanged".to_vec()))
        );
        assert_eq!(sink.accepted, 0);
    }
    #[test]
    fn no_touch_changes_and_accesses_wait_for_exec_admission() {
        let mut state = State::new();
        let mut engine = Engine::new(1024 * 1024);
        let (mut sink, receiver) = super::super::channel_with_limit(0, false, 800);
        for key in [b"quiet".as_slice(), b"normal", b"explicit"] {
            engine.execute(&[b"SET", key, b"value"], 0, |_| true);
        }
        let original = engine.access_checkpoint(b"quiet");
        engine.execute(&[b"SET", b"occupying", &vec![b'x'; 600]], 0, |m| {
            sink.submit(m)
        });
        call(&mut state, &[b"MULTI"], &mut engine, &mut sink);
        for args in [
            vec![b"CLIENT".as_slice(), b"NO-EVICT", b"ON"],
            vec![b"CLIENT", b"NO-TOUCH", b"ON"],
            vec![b"GET", b"quiet"],
            vec![b"TOUCH", b"explicit"],
            vec![b"CLIENT", b"NO-TOUCH", b"OFF"],
            vec![b"GET", b"normal"],
            vec![b"CLIENT", b"NO-TOUCH", b"ON"],
            vec![b"SET", b"new", b"v"],
        ] {
            call(&mut state, &args, &mut engine, &mut sink);
        }
        assert!(matches!(
            call(&mut state, &[b"EXEC"], &mut engine, &mut sink),
            Outcome::Deferred
        ));
        assert!(!state.no_touch);
        assert!(!state.no_evict);
        assert!(!engine.access_no_touch);
        for key in [b"quiet".as_slice(), b"normal", b"explicit"] {
            assert_eq!(engine.access_checkpoint(key), original);
        }
        sink.flush().unwrap();
        drop(receiver.recv().unwrap());
        assert!(matches!(
            call(&mut state, &[b"EXEC"], &mut engine, &mut sink),
            Outcome::Encoded(_)
        ));
        assert!(state.no_touch);
        assert!(state.no_evict);
        assert!(!engine.access_no_touch);
        assert_eq!(engine.access_checkpoint(b"quiet"), original);
        assert_ne!(engine.access_checkpoint(b"normal"), original);
        assert_ne!(engine.access_checkpoint(b"explicit"), original);
    }

    #[test]
    fn reply_flags_wait_for_transaction_admission() {
        let mut state = State::new();
        let mut engine = Engine::new(1024 * 1024);
        let (mut sink, receiver) = super::super::channel_with_limit(0, false, 800);
        engine.execute(&[b"SET", b"occupying", &vec![b'x'; 600]], 0, |m| {
            sink.submit(m)
        });
        call(&mut state, &[b"MULTI"], &mut engine, &mut sink);
        call(
            &mut state,
            &[b"CLIENT", b"REPLY", b"OFF"],
            &mut engine,
            &mut sink,
        );
        call(&mut state, &[b"SET", b"new", b"v"], &mut engine, &mut sink);
        assert!(matches!(
            call(&mut state, &[b"EXEC"], &mut engine, &mut sink),
            Outcome::Deferred
        ));
        assert!(state.reply_enabled());
        assert!(engine.snapshot(b"new").is_none());
        sink.flush().unwrap();
        drop(receiver.recv().unwrap());
        assert!(
            matches!(call(&mut state, &[b"EXEC"], &mut engine, &mut sink), Outcome::Encoded(bytes) if bytes == b"*2\r\n")
        );
        assert!(!state.reply_enabled());
        assert!(engine.snapshot(b"new").is_some());
    }
    #[test]
    fn client_kill_self_replies_once_and_later_exec_commands_still_run() {
        let mut state = State::new();
        let mut engine = Engine::new(1024 * 1024);
        let (mut sink, _receiver) = super::super::channel_with_limit(0, false, 8192);
        let id = state.id.to_string();
        call(&mut state, &[b"MULTI"], &mut engine, &mut sink);
        call(
            &mut state,
            &[b"CLIENT", b"KILL", b"ID", id.as_bytes(), b"SKIPME", b"no"],
            &mut engine,
            &mut sink,
        );
        call(&mut state, &[b"PING"], &mut engine, &mut sink);
        call(
            &mut state,
            &[b"SET", b"after-kill", b"v"],
            &mut engine,
            &mut sink,
        );
        let Outcome::Encoded(wire) = call(&mut state, &[b"EXEC"], &mut engine, &mut sink) else {
            panic!("EXEC failed")
        };
        assert_eq!(wire, b"*3\r\n:1\r\n");
        assert!(state.close_after_reply);
        assert!(engine.snapshot(b"after-kill").is_some());
    }
    #[test]
    fn client_kill_transaction_is_not_replayed_after_persistence_rejection() {
        let mut state = State::new();
        let mut engine = Engine::new(1024 * 1024);
        let (mut sink, _receiver) = super::super::channel_with_limit(0, false, 800);
        engine.execute(&[b"SET", b"occupying", &vec![b'x'; 600]], 0, |m| {
            sink.submit(m)
        });
        let id = state.id.to_string();
        call(&mut state, &[b"MULTI"], &mut engine, &mut sink);
        call(
            &mut state,
            &[b"CLIENT", b"KILL", b"ID", id.as_bytes(), b"SKIPME", b"no"],
            &mut engine,
            &mut sink,
        );
        call(&mut state, &[b"SET", b"new", b"v"], &mut engine, &mut sink);
        assert!(matches!(
            call(&mut state, &[b"EXEC"], &mut engine, &mut sink),
            Outcome::Reply(Reply::Error(
                "MISCONF persistence backlog full or unavailable"
            ))
        ));
        assert!(state.transaction.is_none());
        assert!(state.close_after_reply);
        assert!(engine.snapshot(b"new").is_none());
    }
    #[test]
    fn rejected_script_transaction_rolls_back_without_implicit_replay() {
        let mut state = State::new();
        let mut engine = Engine::new(1024 * 1024);
        let (mut sink, _receiver) = super::super::channel_with_limit(0, false, 800);
        engine.execute(&[b"SET", b"occupying", &vec![b'x'; 600]], 0, |m| {
            sink.submit(m)
        });
        call(&mut state, &[b"MULTI"], &mut engine, &mut sink);
        call(
            &mut state,
            &[
                b"EVAL",
                b"return redis.call('SET',KEYS[1],'v')",
                b"1",
                b"new",
            ],
            &mut engine,
            &mut sink,
        );
        let outcome = call(&mut state, &[b"EXEC"], &mut engine, &mut sink);
        assert!(matches!(
            outcome,
            Outcome::Reply(Reply::Error(
                "MISCONF persistence backlog full or unavailable"
            ))
        ));
        assert!(state.transaction.is_none());
        assert!(engine.snapshot(b"new").is_none());
    }
    #[test]
    fn backlog_retry_preserves_queue_and_connection_state_until_admission() {
        let mut state = State::new();
        let mut engine = Engine::new(1024 * 1024);
        let (mut sink, receiver) = super::super::channel_with_limit(0, false, 800);
        engine.execute(&[b"SET", b"occupying", &vec![b'x'; 600]], 0, |m| {
            sink.submit(m)
        });
        call(&mut state, &[b"MULTI"], &mut engine, &mut sink);
        call(&mut state, &[b"SET", b"new", b"v"], &mut engine, &mut sink);
        call(
            &mut state,
            &[b"CLIENT", b"SETNAME", b"after"],
            &mut engine,
            &mut sink,
        );
        assert_eq!(state.command_counter.get(), 1);
        assert!(matches!(
            call(&mut state, &[b"EXEC"], &mut engine, &mut sink),
            Outcome::Deferred
        ));
        assert_eq!(state.command_counter.get(), 1);
        assert!(engine.snapshot(b"new").is_none());
        assert_eq!(state.execute(&[b"CLIENT", b"GETNAME"]), Reply::Bulk(None));
        assert_eq!(state.transaction.as_ref().unwrap().commands.len(), 2);
        sink.flush().unwrap();
        drop(receiver.recv().unwrap());
        assert!(matches!(
            call(&mut state, &[b"EXEC"], &mut engine, &mut sink),
            Outcome::Encoded(_)
        ));
        assert_eq!(state.command_counter.get(), 4);
        assert!(state.transaction.is_none());
        assert_eq!(
            state.execute(&[b"CLIENT", b"GETNAME"]),
            Reply::Bulk(Some(b"after".to_vec()))
        );
        assert_eq!(
            engine.execute(&[b"GET", b"new"], 0, |_| true),
            Reply::Bulk(Some(b"v".to_vec()))
        );
    }
    #[test]
    fn unblock_side_effects_wait_for_transaction_admission() {
        let mut state = State::new();
        state.blocked_clients.borrow_mut().insert(999, 1);
        let mut engine = Engine::new(1024 * 1024);
        let (mut sink, receiver) = super::super::channel_with_limit(0, false, 800);
        engine.execute(&[b"SET", b"occupying", &vec![b'x'; 600]], 0, |m| {
            sink.submit(m)
        });
        call(&mut state, &[b"MULTI"], &mut engine, &mut sink);
        call(
            &mut state,
            &[b"CLIENT", b"UNBLOCK", b"999", b"ERROR"],
            &mut engine,
            &mut sink,
        );
        call(
            &mut state,
            &[b"SET", b"new", b"value"],
            &mut engine,
            &mut sink,
        );
        assert!(matches!(
            call(&mut state, &[b"EXEC"], &mut engine, &mut sink),
            Outcome::Deferred
        ));
        assert!(state.unblocks.is_empty());
        assert!(state.blocked_clients.borrow().contains_key(&999));
        sink.flush().unwrap();
        drop(receiver.recv().unwrap());
        assert!(matches!(
            call(&mut state, &[b"EXEC"], &mut engine, &mut sink),
            Outcome::Encoded(_)
        ));
        assert_eq!(state.unblocks.get(&999), Some(&true));
        // The socket loop applies this queue; speculative execution never does.
        assert!(state.blocked_clients.borrow().contains_key(&999));
    }

    #[test]
    fn oversized_response_rejects_all_writes_and_clears_transaction() {
        let mut state = State::new();
        let mut engine = Engine::new(4 * 1024 * 1024);
        let (mut sink, _receiver) = super::super::channel_with_limit(0, false, 4 * 1024 * 1024);
        engine.execute(&[b"SET", b"big", &vec![b'x'; 600000]], 0, |_| true);
        call(&mut state, &[b"MULTI"], &mut engine, &mut sink);
        call(&mut state, &[b"SET", b"new", b"v"], &mut engine, &mut sink);
        for _ in 0..4 {
            call(&mut state, &[b"GET", b"big"], &mut engine, &mut sink);
        }
        assert!(matches!(
            call(&mut state, &[b"EXEC"], &mut engine, &mut sink),
            Outcome::Reply(Reply::Error(
                "ERR transaction response exceeds maximum size"
            ))
        ));
        assert!(engine.snapshot(b"new").is_none());
        assert!(state.transaction.is_none());
        assert_eq!(sink.accepted, 0);
    }
    #[test]
    fn queue_limits_dirty_transaction_without_executing_it() {
        let mut state = State::new();
        let mut engine = Engine::new(1024 * 1024);
        let (mut sink, _receiver) = super::super::channel_with_limit(0, false, 4096);
        call(&mut state, &[b"MULTI"], &mut engine, &mut sink);
        assert!(matches!(
            call(
                &mut state,
                &[b"SET", b"x", &vec![b'x'; MAX_FRAME]],
                &mut engine,
                &mut sink
            ),
            Outcome::Reply(Reply::Error(_))
        ));
        for _ in 0..5000 {
            assert!(matches!(
                call(&mut state, &[b"GET", b"ignored"], &mut engine, &mut sink),
                Outcome::Reply(Reply::Simple("QUEUED"))
            ));
        }
        let queue = state.transaction.as_ref().unwrap();
        assert_eq!(queue.command_count(), 0);
        assert_eq!(queue.argument_memory(), 0);
        assert_eq!(queue.bytes, 0);
        assert!(matches!(
            call(&mut state, &[b"EXEC"], &mut engine, &mut sink),
            Outcome::Reply(Reply::Error(
                "EXECABORT Transaction discarded because of previous errors."
            ))
        ));
        assert!(engine.snapshot(b"x").is_none());
    }
}
