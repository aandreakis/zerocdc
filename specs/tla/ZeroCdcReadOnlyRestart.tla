-------------------- MODULE ZeroCdcReadOnlyRestart --------------------
EXTENDS Naturals
CONSTANT Mutation

\* One old mixed request. One reader completed under the old contract.
\* The second reader must drain its immutable attempt before reacquiring.
\* A separate ordinary queue can fail, reconnect and remain ineligible.
VARIABLES format, recovery, historical, visible, job, attempted, retry,
          blocked, other, issued, choice, restarted
vars == <<format, recovery, historical, visible, job, attempted, retry,
          blocked, other, issued, choice, restarted>>
Init ==
    /\ format = 1 /\ recovery = "none" /\ historical = FALSE /\ visible = FALSE
    /\ job \in {"prefix", "drain"} /\ attempted \in BOOLEAN
    /\ retry = "none" /\ blocked = FALSE /\ other = "active"
    /\ issued = 1 /\ choice = "pending" /\ restarted = FALSE
Upgrade ==
    /\ format = 1 /\ format' = 2
    /\ recovery' = IF Mutation = "missUpgrade" THEN "none" ELSE "pending"
    /\ historical' = (Mutation # "oldCert")
    /\ job' = "open"
    /\ retry' = IF attempted THEN "send" ELSE "none"
    /\ UNCHANGED <<attempted, visible, blocked, other, issued, choice, restarted>>
Crash ==
    /\ ~restarted /\ restarted' = TRUE
    /\ UNCHANGED <<format, recovery, historical, visible, job, attempted, retry,
                   blocked, other, issued, choice>>
Attach ==
    /\ format = 2 /\ attempted /\ retry = "send"
    /\ retry' = IF Mutation = "retryAttach" THEN "none" ELSE retry
    /\ UNCHANGED <<format, recovery, historical, visible, job, attempted,
                   blocked, other, issued, choice, restarted>>
\* A lost response or overlap is a stutter. Only a receipt retires the attempt.
Receipt ==
    /\ format = 2 /\ attempted /\ ~blocked
    /\ attempted' = FALSE /\ retry' = "none"
    /\ UNCHANGED <<format, recovery, historical, visible, job, blocked, other,
                   issued, choice, restarted>>
Reacquire ==
    /\ format = 2 /\ job = "open" /\ ~attempted /\ ~blocked
    /\ job' = "fresh"
    /\ UNCHANGED <<format, recovery, historical, visible, attempted, retry,
                   blocked, other, issued, choice, restarted>>
Finish ==
    /\ job = "fresh" /\ ~blocked
    /\ job' = "done" /\ visible' = ~historical
    /\ UNCHANGED <<format, recovery, historical, attempted, retry,
                   blocked, other, issued, choice, restarted>>
Recover ==
    /\ job = "done" /\ ~blocked /\ recovery \in {"pending","walking"}
    /\ recovery' = IF recovery = "pending" THEN "walking" ELSE "fresh"
    /\ UNCHANGED <<format, historical, visible, job, attempted, retry,
                   blocked, other, issued, choice, restarted>>
BadReader ==
    /\ format = 2 /\ ~blocked /\ blocked' = TRUE
    /\ other' = IF Mutation = "readerLeak" THEN "held" ELSE other
    /\ UNCHANGED <<format, recovery, historical, visible, job, attempted, retry,
                   issued, choice, restarted>>
Page ==
    /\ format = 2 /\ choice = "pending" /\ other = "active"
    /\ choice' \in {"replace","exclude"}
    /\ issued' = IF choice' = "exclude" /\ Mutation # "payExclude"
                 THEN issued ELSE issued+1
    /\ UNCHANGED <<format, recovery, historical, visible, job, attempted,
                   retry, blocked, other, restarted>>
Next == Upgrade \/ Crash \/ Attach \/ Receipt \/ Reacquire \/ Finish
        \/ Recover \/ BadReader \/ Page
Spec == Init /\ [][Next]_vars

Debt == format = 2 => recovery # "none" /\ job \notin {"prefix","drain"}
                       /\ (recovery = "fresh" => job = "done")
Legacy == ~visible /\ (format = 2 /\ job = "done" => historical)
Retry == format = 2 => (attempted <=> retry = "send")
Scoped == other = "active"
Issued == issued = IF choice = "replace" THEN 2 ELSE 1
=====================================================================
