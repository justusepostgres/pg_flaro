//! Busy observations never borrow the running Lua VM or its registry.
use super::Control;
use crate::protocol::Reply;
use std::time::Instant;

pub(super) struct Running {
    pub name: Vec<u8>,
    pub command: Vec<Vec<u8>>,
    pub started: Instant,
    pub counts: (usize, usize),
}
pub(super) struct Observation<'a> {
    control: Option<&'a Control>,
    published: bool,
}
impl<'a> Observation<'a> {
    pub fn new(control: Option<&'a Control>) -> Self {
        Self {
            control,
            published: false,
        }
    }
    pub fn publish(&mut self, snapshot: impl FnOnce() -> Running) {
        if !self.published {
            if let Some(control) = self.control {
                *control.1.lock().unwrap() = Some(snapshot());
                self.published = true;
            }
        }
    }
}
impl Drop for Observation<'_> {
    fn drop(&mut self) {
        if self.published {
            *self.control.unwrap().1.lock().unwrap() = None;
        }
    }
}
pub(super) fn reply(running: Option<&Running>, counts: (usize, usize)) -> Reply {
    fn bulk(value: &[u8]) -> Reply {
        Reply::Bulk(Some(value.to_vec()))
    }
    let running = running.map_or(Reply::Bulk(None), |running| {
        Reply::Map(vec![
            (bulk(b"name"), bulk(&running.name)),
            (
                bulk(b"command"),
                Reply::Array(running.command.iter().map(|arg| bulk(arg)).collect()),
            ),
            (
                bulk(b"duration_ms"),
                Reply::Integer(running.started.elapsed().as_millis().min(i64::MAX as u128) as i64),
            ),
        ])
    });
    Reply::Map(vec![
        (bulk(b"running_script"), running),
        (
            bulk(b"engines"),
            Reply::Map(vec![(
                bulk(b"LUA"),
                Reply::Map(vec![
                    (bulk(b"libraries_count"), Reply::Integer(counts.0 as i64)),
                    (bulk(b"functions_count"), Reply::Integer(counts.1 as i64)),
                ]),
            )]),
        ),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn observation_is_lazy_and_cleans_up_on_unwind() {
        let control = Control::default();
        let _invocation = control.begin_function().unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut observation = Observation::new(Some(&control));
            assert!(control.1.lock().unwrap().is_none());
            observation.publish(|| Running {
                name: b"f".to_vec(),
                command: vec![b"FCALL".to_vec()],
                started: Instant::now(),
                counts: (1, 2),
            });
            observation.publish(|| panic!("snapshot must only be built once"));
            assert!(matches!(control.function_stats(), Reply::Map(_)));
            panic!("test service panic");
        }));
        assert!(result.is_err());
        assert!(control.1.lock().unwrap().is_none());
    }
    #[test]
    fn eval_stats_returns_busy_without_a_function_snapshot() {
        let control = Control::default();
        let _invocation = control.begin().unwrap();
        assert_eq!(
            control.function_stats(),
            Reply::Error(control.busy_message())
        );
    }
}
