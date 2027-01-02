use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};

use dispatch_core::{ActionType, ChatTurnId, DecisionCardId};
use dispatch_server::hosts::TunnelFrame;
use dispatch_server::runtime::{
    CancelApprovalOutcome, ChatApprovalBridge, ChatApprovalDecision, ChatApprovalRequest,
};
use tokio::sync::mpsc;

use super::super::approvals::TunnelChatApprovalBridge;
use super::super::state::{
    CardServerClaimedMap, CardToApprovalMap, PendingApprovalMap, PendingCancelAckMap,
    PendingRegistrationMap,
};

#[tokio::test]
async fn tunnel_approval_bridge_interrupt_with_already_resolved_suppresses_duplicate_cancelled_event()
 {
    let (out_tx, mut out_rx) = mpsc::channel::<TunnelFrame>(16);
    let pending_registrations: PendingRegistrationMap = Arc::new(StdMutex::new(HashMap::new()));
    let pending_approvals: PendingApprovalMap = Arc::new(StdMutex::new(HashMap::new()));
    let pending_cancel_acks: PendingCancelAckMap = Arc::new(StdMutex::new(HashMap::new()));
    let card_to_approval: CardToApprovalMap = Arc::new(StdMutex::new(HashMap::new()));
    let card_server_claimed: CardServerClaimedMap = Arc::new(StdMutex::new(HashMap::new()));
    let turn_cards: Arc<StdMutex<Vec<DecisionCardId>>> = Arc::new(StdMutex::new(Vec::new()));

    let bridge = TunnelChatApprovalBridge {
        turn_id: ChatTurnId::new("cturn_remote_cancel").unwrap(),
        outbound_tx: out_tx,
        pending_registrations: Arc::clone(&pending_registrations),
        pending_approvals: Arc::clone(&pending_approvals),
        pending_cancel_acks: Arc::clone(&pending_cancel_acks),
        card_to_approval: Arc::clone(&card_to_approval),
        card_server_claimed: Arc::clone(&card_server_claimed),
        turn_cards: Arc::clone(&turn_cards),
    };

    // 1. Server responds `AlreadyResolved` to `TurnApprovalCancel` (owner already resolved
    //    concurrently with remote Interrupt): `take_waiter()` MUST return `false` so the
    //    harness emits ZERO duplicate `ApprovalResolved(cancelled)` events!
    let card1 = DecisionCardId::new("card_remote_already").unwrap();
    let card1_srv = card1.clone();
    let regs1 = Arc::clone(&pending_registrations);
    let acks1 = Arc::clone(&pending_cancel_acks);
    let appr1 = Arc::clone(&pending_approvals);
    let srv1 = tokio::spawn(async move {
        let approval_id = match out_rx.recv().await.expect("TurnApprovalRequest") {
            TunnelFrame::TurnApprovalRequest { approval_id, .. } => approval_id,
            other => panic!("expected TurnApprovalRequest, got {other:?}"),
        };
        regs1
            .lock()
            .unwrap()
            .remove(&approval_id)
            .unwrap()
            .send(Some(card1_srv))
            .unwrap();

        match out_rx.recv().await.expect("TurnApprovalCancel") {
            TunnelFrame::TurnApprovalCancel {
                approval_id: cancel_id,
                ..
            } => {
                assert_eq!(cancel_id, approval_id);
                acks1
                    .lock()
                    .unwrap()
                    .remove(&cancel_id)
                    .unwrap()
                    .send(CancelApprovalOutcome::AlreadyResolved)
                    .unwrap();
            }
            other => panic!("expected TurnApprovalCancel, got {other:?}"),
        }

        // Second approval: server responds `Cancelled`.
        let approval_id2 = match out_rx.recv().await.expect("TurnApprovalRequest 2") {
            TunnelFrame::TurnApprovalRequest { approval_id, .. } => approval_id,
            other => panic!("expected TurnApprovalRequest, got {other:?}"),
        };
        regs1
            .lock()
            .unwrap()
            .remove(&approval_id2)
            .unwrap()
            .send(Some(DecisionCardId::new("card_remote_cancelled").unwrap()))
            .unwrap();

        match out_rx.recv().await.expect("TurnApprovalCancel 2") {
            TunnelFrame::TurnApprovalCancel {
                approval_id: cancel_id,
                ..
            } => {
                assert_eq!(cancel_id, approval_id2);
                acks1
                    .lock()
                    .unwrap()
                    .remove(&cancel_id)
                    .unwrap()
                    .send(CancelApprovalOutcome::Cancelled)
                    .unwrap();
            }
            other => panic!("expected TurnApprovalCancel, got {other:?}"),
        }

        // Third approval: `timed_out` + authoritative `AlreadyResolved` ACK (even if host
        // drain exits before reading `TurnApprovalResponse`, `take_waiter()` must return false).
        let approval_id3 = match out_rx.recv().await.expect("TurnApprovalRequest 3") {
            TunnelFrame::TurnApprovalRequest { approval_id, .. } => approval_id,
            other => panic!("expected TurnApprovalRequest, got {other:?}"),
        };
        regs1
            .lock()
            .unwrap()
            .remove(&approval_id3)
            .unwrap()
            .send(Some(DecisionCardId::new("card_remote_to_already").unwrap()))
            .unwrap();

        match out_rx.recv().await.expect("TurnApprovalCancel 3") {
            TunnelFrame::TurnApprovalCancel {
                approval_id: cancel_id,
                resolution,
                ..
            } => {
                assert_eq!(cancel_id, approval_id3);
                assert_eq!(resolution, "timed_out");
                acks1
                    .lock()
                    .unwrap()
                    .remove(&cancel_id)
                    .unwrap()
                    .send(CancelApprovalOutcome::AlreadyResolved)
                    .unwrap();
            }
            other => panic!("expected TurnApprovalCancel, got {other:?}"),
        }

        // Fourth approval: `timed_out` + authoritative `Cancelled` ACK (server drain expired
        // and stole waiter -> host must emit `ApprovalResolved(timed_out)`).
        let approval_id4 = match out_rx.recv().await.expect("TurnApprovalRequest 4") {
            TunnelFrame::TurnApprovalRequest { approval_id, .. } => approval_id,
            other => panic!("expected TurnApprovalRequest, got {other:?}"),
        };
        regs1
            .lock()
            .unwrap()
            .remove(&approval_id4)
            .unwrap()
            .send(Some(
                DecisionCardId::new("card_remote_to_cancelled").unwrap(),
            ))
            .unwrap();

        match out_rx.recv().await.expect("TurnApprovalCancel 4") {
            TunnelFrame::TurnApprovalCancel {
                approval_id: cancel_id,
                resolution,
                ..
            } => {
                assert_eq!(cancel_id, approval_id4);
                assert_eq!(resolution, "timed_out");
                acks1
                    .lock()
                    .unwrap()
                    .remove(&cancel_id)
                    .unwrap()
                    .send(CancelApprovalOutcome::Cancelled)
                    .unwrap();
            }
            other => panic!("expected TurnApprovalCancel, got {other:?}"),
        }

        // Fifth approval: `timed_out` + delivered `TurnApprovalResponse` before `AlreadyResolved` ACK.
        let approval_id5 = match out_rx.recv().await.expect("TurnApprovalRequest 5") {
            TunnelFrame::TurnApprovalRequest { approval_id, .. } => approval_id,
            other => panic!("expected TurnApprovalRequest, got {other:?}"),
        };
        let card5 = DecisionCardId::new("card_remote_to_delivered").unwrap();
        regs1
            .lock()
            .unwrap()
            .remove(&approval_id5)
            .unwrap()
            .send(Some(card5.clone()))
            .unwrap();

        match out_rx.recv().await.expect("TurnApprovalCancel 5") {
            TunnelFrame::TurnApprovalCancel {
                approval_id: cancel_id,
                resolution,
                ..
            } => {
                assert_eq!(cancel_id, approval_id5);
                assert_eq!(resolution, "timed_out");
                // Strict FIFO order: `TurnApprovalResponse` arrives BEFORE `TurnApprovalCancelAck`.
                appr1
                    .lock()
                    .unwrap()
                    .remove(&approval_id5)
                    .unwrap()
                    .send(ChatApprovalDecision::Approved {
                        decision_card_id: card5,
                        resolution: "approved".to_string(),
                    })
                    .unwrap();
                acks1
                    .lock()
                    .unwrap()
                    .remove(&cancel_id)
                    .unwrap()
                    .send(CancelApprovalOutcome::AlreadyResolved)
                    .unwrap();
            }
            other => panic!("expected TurnApprovalCancel, got {other:?}"),
        }
    });

    let mut p1 = bridge
        .request_approval(ChatApprovalRequest {
            action: ActionType::RunTests,
            summary: "Run tests 1".to_string(),
            repository: None,
        })
        .await
        .expect("pending 1");
    assert_eq!(p1.decision_card_id(), &card1);
    let outcome1 = bridge
        .cancel_approval(&card1, "cancelled", "turn interrupted")
        .await;
    assert_eq!(outcome1, CancelApprovalOutcome::AlreadyResolved);
    assert!(
        !p1.take_waiter(),
        "take_waiter must return false when server reported AlreadyResolved"
    );
    drop(p1);

    // 2. Server responds `Cancelled`: `take_waiter()` MUST return `true` so the harness emits
    //    `ApprovalResolved(cancelled)` cleanly!
    let mut p2 = bridge
        .request_approval(ChatApprovalRequest {
            action: ActionType::RunTests,
            summary: "Run tests 2".to_string(),
            repository: None,
        })
        .await
        .expect("pending 2");
    let card2 = p2.decision_card_id().clone();
    let outcome2 = bridge
        .cancel_approval(&card2, "cancelled", "turn interrupted")
        .await;
    assert_eq!(outcome2, CancelApprovalOutcome::Cancelled);
    assert!(
        p2.take_waiter(),
        "take_waiter must return true when server reported Cancelled"
    );
    drop(p2);

    // 3. `timed_out` + authoritative `AlreadyResolved` ACK (even if host drain exits before
    //    reading a response): `take_waiter()` MUST return `false` to prevent duplicate events!
    let mut p3 = bridge
        .request_approval(ChatApprovalRequest {
            action: ActionType::RunTests,
            summary: "Run tests 3".to_string(),
            repository: None,
        })
        .await
        .expect("pending 3");
    let card3 = p3.decision_card_id().clone();
    let outcome3 = bridge
        .cancel_approval(&card3, "timed_out", "approval timed out")
        .await;
    assert_eq!(outcome3, CancelApprovalOutcome::AlreadyResolved);
    assert!(
        !p3.take_waiter(),
        "timed_out + authoritative AlreadyResolved must return false from take_waiter"
    );
    drop(p3);

    // 4. `timed_out` + authoritative `Cancelled` ACK (server drain expired and stole waiter):
    //    `take_waiter()` MUST return `true` so host emits `ApprovalResolved(timed_out)` cleanly!
    let mut p4 = bridge
        .request_approval(ChatApprovalRequest {
            action: ActionType::RunTests,
            summary: "Run tests 4".to_string(),
            repository: None,
        })
        .await
        .expect("pending 4");
    let card4 = p4.decision_card_id().clone();
    let outcome4 = bridge
        .cancel_approval(&card4, "timed_out", "approval timed out")
        .await;
    assert_eq!(outcome4, CancelApprovalOutcome::Cancelled);
    assert!(
        p4.take_waiter(),
        "timed_out + authoritative Cancelled must return true from take_waiter"
    );
    drop(p4);

    // 5. `timed_out` + FIFO `TurnApprovalResponse` followed by `AlreadyResolved` ACK:
    //    receiver delivers decision AND `take_waiter()` returns `false`!
    let mut p5 = bridge
        .request_approval(ChatApprovalRequest {
            action: ActionType::RunTests,
            summary: "Run tests 5".to_string(),
            repository: None,
        })
        .await
        .expect("pending 5");
    let card5 = p5.decision_card_id().clone();
    let outcome5 = bridge
        .cancel_approval(&card5, "timed_out", "approval timed out")
        .await;
    assert_eq!(outcome5, CancelApprovalOutcome::AlreadyResolved);
    let dec5 = p5
        .receiver_mut()
        .await
        .expect("delivered TurnApprovalResponse");
    assert!(dec5.is_approved());
    assert!(
        !p5.take_waiter(),
        "timed_out + delivered TurnApprovalResponse must return false from take_waiter"
    );
    drop(p5);

    srv1.await.unwrap();
    assert!(pending_approvals.lock().unwrap().is_empty());
    assert!(card_to_approval.lock().unwrap().is_empty());
    assert!(card_server_claimed.lock().unwrap().is_empty());
}
