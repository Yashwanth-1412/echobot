---- MODULE Protocol ----
EXTENDS Naturals

CONSTANTS MaxSeq, MaxPendingApprovals

VARIABLES
    sessionStatus,
    turnStatus,
    itemStatus,
    pendingApprovals,
    hasStopReason,
    lastSeq,
    snapshotSeq,
    canSteer

vars == <<sessionStatus, turnStatus, itemStatus, pendingApprovals, hasStopReason, lastSeq, snapshotSeq, canSteer>>

Init ==
    /\ sessionStatus = "Idle"
    /\ turnStatus = "None"
    /\ itemStatus = "None"
    /\ pendingApprovals = 0
    /\ hasStopReason = FALSE
    /\ lastSeq = 0
    /\ snapshotSeq = 0
    /\ canSteer \in {FALSE, TRUE}

CanAdvance == lastSeq < MaxSeq

ActiveSession == sessionStatus \in {"Running", "AwaitingApproval"}

StartTurn ==
    /\ sessionStatus = "Idle"
    /\ CanAdvance
    /\ sessionStatus' = "Running"
    /\ turnStatus' = "Running"
    /\ itemStatus' = "None"
    /\ pendingApprovals' = 0
    /\ hasStopReason' = FALSE
    /\ lastSeq' = lastSeq + 1
    /\ UNCHANGED <<snapshotSeq, canSteer>>

StartItem ==
    /\ ActiveSession
    /\ itemStatus \in {"None", "Completed", "Interrupted", "Failed"}
    /\ CanAdvance
    /\ itemStatus' = "InProgress"
    /\ lastSeq' = lastSeq + 1
    /\ UNCHANGED <<sessionStatus, turnStatus, pendingApprovals, hasStopReason, snapshotSeq, canSteer>>

CompleteItem ==
    /\ ActiveSession
    /\ itemStatus \in {"None", "InProgress"}
    /\ CanAdvance
    /\ itemStatus' = "Completed"
    /\ lastSeq' = lastSeq + 1
    /\ UNCHANGED <<sessionStatus, turnStatus, pendingApprovals, hasStopReason, snapshotSeq, canSteer>>

SteerTurn ==
    /\ sessionStatus = "Running"
    /\ canSteer = TRUE
    /\ CanAdvance
    /\ lastSeq' = lastSeq + 1
    /\ UNCHANGED <<sessionStatus, turnStatus, itemStatus, pendingApprovals, hasStopReason, snapshotSeq, canSteer>>

RequestApproval ==
    /\ ActiveSession
    /\ pendingApprovals < MaxPendingApprovals
    /\ CanAdvance
    /\ sessionStatus' = "AwaitingApproval"
    /\ turnStatus' = "AwaitingApproval"
    /\ pendingApprovals' = pendingApprovals + 1
    /\ lastSeq' = lastSeq + 1
    /\ UNCHANGED <<itemStatus, hasStopReason, snapshotSeq, canSteer>>

ResolveApproval ==
    /\ sessionStatus = "AwaitingApproval"
    /\ pendingApprovals > 0
    /\ CanAdvance
    /\ pendingApprovals' = pendingApprovals - 1
    /\ sessionStatus' = IF pendingApprovals = 1 THEN "Running" ELSE "AwaitingApproval"
    /\ turnStatus' = IF pendingApprovals = 1 THEN "Running" ELSE "AwaitingApproval"
    /\ lastSeq' = lastSeq + 1
    /\ UNCHANGED <<itemStatus, hasStopReason, snapshotSeq, canSteer>>

CompleteTurn ==
    /\ sessionStatus = "Running"
    /\ pendingApprovals = 0
    /\ itemStatus /= "InProgress"
    /\ CanAdvance
    /\ sessionStatus' = "Idle"
    /\ turnStatus' = "Completed"
    /\ hasStopReason' = TRUE
    /\ lastSeq' = lastSeq + 1
    /\ UNCHANGED <<itemStatus, pendingApprovals, snapshotSeq, canSteer>>

InterruptTurn ==
    /\ ActiveSession
    /\ CanAdvance
    /\ sessionStatus' = "Idle"
    /\ turnStatus' = "Interrupted"
    /\ itemStatus' = IF itemStatus = "InProgress" THEN "Interrupted" ELSE itemStatus
    /\ pendingApprovals' = 0
    /\ hasStopReason' = TRUE
    /\ lastSeq' = lastSeq + 1
    /\ UNCHANGED <<snapshotSeq, canSteer>>

FailTurn ==
    /\ ActiveSession
    /\ CanAdvance
    /\ sessionStatus' = "Idle"
    /\ turnStatus' = "Failed"
    /\ itemStatus' = IF itemStatus = "InProgress" THEN "Failed" ELSE itemStatus
    /\ pendingApprovals' = 0
    /\ hasStopReason' = TRUE
    /\ lastSeq' = lastSeq + 1
    /\ UNCHANGED <<snapshotSeq, canSteer>>

TakeSnapshot ==
    /\ snapshotSeq < lastSeq
    /\ snapshotSeq' = lastSeq
    /\ UNCHANGED <<sessionStatus, turnStatus, itemStatus, pendingApprovals, hasStopReason, lastSeq, canSteer>>

DuplicateEvent ==
    /\ lastSeq > 0
    /\ UNCHANGED vars

CloseSession ==
    /\ sessionStatus = "Idle"
    /\ CanAdvance
    /\ sessionStatus' = "Closed"
    /\ lastSeq' = lastSeq + 1
    /\ UNCHANGED <<turnStatus, itemStatus, pendingApprovals, hasStopReason, snapshotSeq, canSteer>>

Done ==
    /\ (sessionStatus = "Closed" \/ ~CanAdvance)
    /\ UNCHANGED vars

Next ==
    \/ StartTurn
    \/ StartItem
    \/ CompleteItem
    \/ SteerTurn
    \/ RequestApproval
    \/ ResolveApproval
    \/ CompleteTurn
    \/ InterruptTurn
    \/ FailTurn
    \/ TakeSnapshot
    \/ DuplicateEvent
    \/ CloseSession
    \/ Done

SessionTurnCoherence ==
    /\ (sessionStatus = "Running" <=> turnStatus = "Running")
    /\ (sessionStatus = "AwaitingApproval" <=> turnStatus = "AwaitingApproval")
    /\ (sessionStatus \in {"Idle", "Closed"} => turnStatus \notin {"Running", "AwaitingApproval"})

ApprovalCoherence ==
    /\ (sessionStatus = "AwaitingApproval" <=> pendingApprovals > 0)
    /\ (sessionStatus \in {"Idle", "Closed"} => pendingApprovals = 0)

ItemCoherence ==
    (sessionStatus \in {"Idle", "Closed"}) => (itemStatus /= "InProgress")

TerminalTurnHasStopReason ==
    (turnStatus \in {"Completed", "Interrupted", "Failed"}) => hasStopReason

ActiveTurnNoStopReason ==
    (turnStatus \in {"Running", "AwaitingApproval"}) => ~hasStopReason

SnapshotNeverExceedsSeq ==
    snapshotSeq <= lastSeq

SeqWithinBound ==
    lastSeq <= MaxSeq

====
