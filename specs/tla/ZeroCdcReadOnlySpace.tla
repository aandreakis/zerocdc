-------------------- MODULE ZeroCdcReadOnlySpace --------------------
EXTENDS Naturals
CONSTANT Mutation
\* One free payload slot. Ordinary work can refill it forever. A second
\* page fits by itself. A membership page needs another witness after a
\* rejected transaction. A transient failed send or attach enters backoff
\* without freeing space, and only retiring a batch clears wait.
VARIABLES slot, cursor, sent, wait, restart, stopped, priority, member,
          witness, retried, backoff
v == <<slot,cursor,sent,wait,restart,stopped,priority,member,
       witness,retried,backoff>>
Init == /\ slot = 1 /\ cursor = 0 /\ sent = {} /\ wait = FALSE
        /\ restart = FALSE /\ stopped = FALSE /\ priority = FALSE
        /\ member \in BOOLEAN /\ witness = FALSE
        /\ retried = FALSE /\ backoff = FALSE
Membership ==
 /\ member /\ ~witness /\ ~wait /\ cursor = 0 /\ ~stopped
 /\ witness' = TRUE
 /\ priority' = (priority /\ Mutation # "earlyRelease")
 /\ UNCHANGED <<slot,cursor,sent,wait,restart,stopped,member,retried,backoff>>
Read ==
 /\ ~wait /\ cursor = 0 /\ ~stopped /\ (~member \/ witness)
 /\ witness' = FALSE
 /\ IF slot = 0
    THEN /\ slot' = 2 /\ cursor' = 1 /\ priority' = FALSE
         /\ UNCHANGED <<wait,stopped>>
    ELSE /\ wait' = TRUE /\ cursor' = IF Mutation = "skipProtected" THEN 1 ELSE 0
         /\ stopped' = (Mutation = "abortProtected")
         /\ priority' = (Mutation # "refillBeforeRetry") /\ UNCHANGED slot
 /\ UNCHANGED <<sent,restart,member,retried,backoff>>
Ordinary ==
 /\ slot = 0 /\ ~priority /\ ~stopped /\ ~wait /\ cursor = 0
 /\ slot' = 1
 /\ UNCHANGED <<cursor,sent,wait,restart,stopped,priority,member,witness,retried,backoff>>
FailedSend ==
 /\ slot # 0 /\ ~retried /\ ~backoff /\ ~stopped
 /\ retried' = TRUE /\ backoff' = TRUE
 /\ wait' = IF Mutation = "clearOnFail" THEN FALSE ELSE wait
 /\ UNCHANGED <<slot,cursor,sent,restart,stopped,priority,member,witness>>
Backoff ==
 /\ backoff /\ ~stopped
 /\ IF wait /\ Mutation = "abortOnBackoff"
    THEN /\ stopped' = TRUE /\ UNCHANGED backoff
    ELSE /\ backoff' = FALSE /\ UNCHANGED stopped
 /\ UNCHANGED <<slot,cursor,sent,wait,restart,priority,member,witness,retried>>
Publish ==
 /\ slot # 0 /\ ~backoff /\ ~stopped
 /\ sent' = sent \cup {slot} /\ slot' = 0 /\ wait' = FALSE
 /\ UNCHANGED <<cursor,restart,stopped,priority,member,witness,retried,backoff>>
Crash ==
 /\ ~restart /\ restart' = TRUE /\ wait' = FALSE /\ backoff' = FALSE
 /\ witness' = FALSE /\ priority' = FALSE
 /\ UNCHANGED <<slot,cursor,sent,stopped,member,retried>>
Step == Read \/ Publish \/ FailedSend \/ Backoff \/ Crash \/ Ordinary \/ Membership
Spec == Init /\ [][Step]_v /\ WF_v(Read) /\ WF_v(Membership)
             /\ WF_v(Backoff) /\ WF_v(Publish)
Checkpoint == cursor = 0 \/ slot = 2 \/ 2 \in sent
ReclaimRetires == ~(priority /\ slot # 0 /\ ~wait)
Returns == <>(sent = {1,2})
====================================================================
