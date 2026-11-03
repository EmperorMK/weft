use serde_json::json;
use weft::queue::{Queue, TaskStatus};

fn tmp_db() -> String {
    format!("/tmp/weft-test-{}.db", uuid::Uuid::new_v4())
}

#[test]
fn enqueue_claim_complete_roundtrip() {
    let q = Queue::open(&tmp_db(), 300, 3).unwrap();
    let id = q.enqueue("do the thing").unwrap();
    let task = q.claim_next().unwrap().expect("should claim");
    assert_eq!(task.id, id);
    assert_eq!(task.status, TaskStatus::Running);
    assert_eq!(task.attempts, 1);
    q.complete(&id, json!({ "done": true })).unwrap();
    let after = q.get(&id).unwrap().unwrap();
    assert_eq!(after.status, TaskStatus::Done);
    assert_eq!(after.result.unwrap(), json!({ "done": true }));
}

#[test]
fn two_workers_cannot_claim_the_same_task() {
    let q = Queue::open(&tmp_db(), 300, 3).unwrap();
    q.enqueue("only one job").unwrap();
    let a = q.claim_next().unwrap().expect("first claim");
    let b = q.claim_next().unwrap();
    assert!(b.is_none(), "second claim must not see the running task");
    assert_eq!(a.status, TaskStatus::Running);
}

#[test]
fn failures_retry_until_dead() {
    let q = Queue::open(&tmp_db(), 300, 2).unwrap();
    let id = q.enqueue("flaky").unwrap();
    q.claim_next().unwrap();
    assert_eq!(q.fail(&id).unwrap(), TaskStatus::Pending, "attempt 1 retries");
    q.claim_next().unwrap();
    assert_eq!(q.fail(&id).unwrap(), TaskStatus::Dead, "attempt 2 is the last");
    assert!(q.claim_next().unwrap().is_none(), "dead tasks are never claimed");
}

#[test]
fn stale_leases_are_recovered() {
    let q = Queue::open(&tmp_db(), 0, 3).unwrap(); // zero-second lease
    let id = q.enqueue("dies mid-call").unwrap();
    q.claim_next().unwrap();
    assert_eq!(q.recover_stale().unwrap(), 1);
    let task = q.claim_next().unwrap().expect("recovered task is claimable");
    assert_eq!(task.id, id);
    assert_eq!(task.attempts, 2, "recovery counts as a retry");
}

#[test]
fn healthy_lease_is_not_recovered() {
    let q = Queue::open(&tmp_db(), 3600, 3).unwrap();
    q.enqueue("still working").unwrap();
    q.claim_next().unwrap();
    assert_eq!(q.recover_stale().unwrap(), 0);
}
