------------------- MODULE ZeroCdcReadOnlySession -------------------
EXTENDS Naturals
CONSTANT Mutation
\* One failed attempt leaves a transaction open. A retry can observe
\* a changed primary role, and a failed rollback forces disconnection.
\* The two routes can independently have outstanding repair work.
\* No other event changes that work during the attempted read.
VARIABLES attempt, phase, pinned, admitted, previous, signalled, before, repair
v == <<attempt,phase,pinned,admitted,previous,signalled,before,repair>>
Init ==
 /\ before \in SUBSET {1,2} /\ repair = before
 /\ signalled = FALSE
 /\ attempt = 0 /\ phase = "ready" /\ pinned = FALSE /\ admitted = FALSE /\ previous = FALSE
Begin ==
 /\ phase = "ready" /\ attempt < 2
 /\ previous' = pinned /\ pinned' = TRUE
 /\ attempt' = attempt+1 /\ phase' = "open" /\ UNCHANGED <<admitted,signalled,before,repair>>
Validate ==
 /\ phase = "open"
 /\ IF attempt = 1
    THEN /\ phase' = "failed" /\ admitted' = (Mutation = "absence")
    ELSE /\ phase' = "done" /\ admitted' = TRUE
 /\ pinned' = (attempt = 1)
 /\ UNCHANGED <<attempt,previous,signalled,before,repair>>
Close ==
 /\ phase = "failed"
 /\ \E success \in BOOLEAN :
     /\ pinned' = (~success \/ Mutation = "lazy")
     /\ phase' = IF success \/ Mutation = "dirty" THEN "ready" ELSE "discard"
 /\ repair' = CASE Mutation = "resendAll" -> {1,2}
                   [] Mutation = "dropWork" -> {}
                   [] OTHER -> repair
 /\ UNCHANGED <<attempt,admitted,previous,signalled,before>>
Reconnect ==
 /\ phase = "discard" /\ phase' = "ready" /\ pinned' = FALSE
 /\ UNCHANGED <<attempt,admitted,previous,signalled,before,repair>>
Reject ==
 /\ phase = "open" /\ phase' = "notified"
 /\ signalled' = TRUE /\ UNCHANGED <<attempt,admitted,pinned,previous,before,repair>>
Retire ==
 /\ phase = "notified"
 /\ \E deadline \in BOOLEAN :
    phase' = IF deadline /\ Mutation = "maskRejection" THEN "discard" ELSE "held"
 /\ pinned' = FALSE
 /\ UNCHANGED <<attempt,admitted,previous,signalled,before,repair>>
Next == Begin \/ Validate \/ Close \/ Reconnect \/ Reject \/ Retire
Spec == Init /\ [][Next]_v
Rejection == signalled => phase \in {"notified", "held"}
PreserveRepair == ~signalled => repair = before
Released == ~previous
NoEvidence == ~admitted \/ (attempt = 2 /\ phase = "done")
=====================================================================
