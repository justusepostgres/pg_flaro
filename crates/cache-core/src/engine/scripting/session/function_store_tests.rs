use super::*;

#[test]
fn catalog_acknowledgement_gates_publication_and_lost_ack_stops_serving() {
    let source = b"#!lua name=one\nredis.register_function('f',function() return 42 end)";
    let mut session = Session::default();
    let (catalog, receiver) = crate::function_store::channel(None);
    session.restore_functions(catalog).unwrap();
    let persisted = std::thread::scope(|scope| {
        let worker = scope.spawn(move || {
            let request = receiver.recv().unwrap();
            let payload = request.payload;
            request.done.send(()).unwrap();
            payload
        });
        assert_eq!(
            session.manage_functions(&[b"FUNCTION", b"LOAD", source]),
            Reply::Bulk(Some(b"one".to_vec()))
        );
        worker.join().unwrap()
    });
    assert_eq!(session.functions.as_ref().unwrap().dump(), persisted);
    let (catalog, receiver) = crate::function_store::channel(Some(persisted.clone()));
    session.restore_functions(catalog).unwrap();
    drop(receiver);
    assert!(matches!(
        session.manage_functions(&[b"FUNCTION", b"DELETE", b"one"]),
        Reply::OwnedError(_)
    ));
    assert!(!session.stop.load(std::sync::atomic::Ordering::Relaxed));
    assert_eq!(session.functions.as_ref().unwrap().dump(), persisted);
    let (catalog, receiver) = crate::function_store::channel(Some(persisted.clone()));
    session.restore_functions(catalog).unwrap();
    std::thread::scope(|scope| {
        let worker = scope.spawn(move || {
            let request = receiver.recv().unwrap();
            drop(request.done); // Simulate a lost acknowledgement after admission.
        });
        assert!(matches!(
            session.manage_functions(&[b"FUNCTION", b"FLUSH"]),
            Reply::OwnedError(_)
        ));
        worker.join().unwrap();
    });
    assert!(session.stop.load(std::sync::atomic::Ordering::Relaxed));
    assert_eq!(session.functions.as_ref().unwrap().dump(), persisted);
    assert_eq!(
        session.manage_functions(&[b"FUNCTION", b"DUMP"]),
        Reply::Error("MISCONF Function catalog commit uncertain; restart required")
    );
    let mut engine = Engine::new(1024 * 1024);
    assert_eq!(
        session.execute(
            &mut engine,
            &[b"FCALL", b"f", b"0"],
            None,
            1000,
            |_| panic!("uncertain catalog must not execute")
        ),
        Reply::Error("MISCONF Function catalog commit uncertain; restart required")
    );
}

#[test]
fn persisted_catalog_is_compiled_on_owner_thread_and_bad_restore_is_atomic() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../function-dump-fixtures.json")).unwrap();
    let hex = fixture["libraries"][2]["native"].as_str().unwrap();
    let payload: Vec<u8> = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect();
    let (catalog, _receiver) = crate::function_store::channel(Some(payload));
    let mut session = Session::default();
    session.restore_functions(catalog).unwrap();
    let mut engine = Engine::new(1024 * 1024);
    let cancel = AtomicBool::new(false);
    let reply = session
        .functions
        .as_mut()
        .unwrap()
        .execute(
            &mut engine,
            &[b"FCALL", b"a", b"0"],
            1000,
            limits::Limits {
                instructions: Some(100_000),
                deadline: None,
                cancel: &cancel,
                policy: None,
                control: None,
                service: None,
            },
            |_| panic!("read must not submit"),
        )
        .unwrap();
    assert_eq!(reply, Reply::Integer(42));
    let before = session.functions.as_ref().unwrap().dump();
    let (invalid, _receiver) = crate::function_store::channel(Some(vec![0, 255]));
    assert_eq!(
        session.restore_functions(invalid).unwrap_err().kind(),
        std::io::ErrorKind::InvalidData
    );
    assert_eq!(session.functions.as_ref().unwrap().dump(), before);
    let (empty, _receiver) = crate::function_store::channel(None);
    session.restore_functions(empty).unwrap();
    assert!(session.functions.is_none());
}
