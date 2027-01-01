--------------------- MODULE ZeroCdcReadOnlyDrain ---------------------
EXTENDS Naturals
CONSTANT Mutation
\* One protected slot, ordinary burst overflows across keys 1 and 3 (cap 1),
\* scoped ambiguous timeouts on keys 1 and 3 (key 4 stays unexposed),
\* pass-completion recovery dedup, a timer and retry, and a held exact job.
KeySet == 1..4
NoneObl == [tier |-> "none", lo |-> 0, hi |-> 0]
KeyObl(k) == [tier |-> "keys", lo |-> k, hi |-> k]
AllObl == [tier |-> "all", lo |-> 1, hi |-> 4]
Min(a, b) == IF a <= b THEN a ELSE b
Max(a, b) == IF a >= b THEN a ELSE b
Covers(obl, k) ==
 CASE obl.tier = "none" -> FALSE
   [] obl.tier = "keys" -> k = obl.lo
   [] obl.tier = "range" -> obl.lo <= k /\ k <= obl.hi
   [] OTHER -> k \in KeySet
MergeKey(obl, k, dropEdge) ==
 CASE obl.tier = "none" -> KeyObl(k)
   [] obl.tier = "keys" ->
        IF obl.lo = k THEN obl
        ELSE LET lo == Min(obl.lo, k)
                 hi == IF dropEdge /\ Max(obl.lo, k) > lo
                       THEN Max(obl.lo, k) - 1
                       ELSE Max(obl.lo, k)
             IN IF lo = 1 /\ hi = 4 THEN AllObl
                ELSE [tier |-> "range", lo |-> lo, hi |-> hi]
   [] obl.tier = "range" ->
        LET lo == Min(obl.lo, k)
            hi == IF dropEdge /\ k > obl.hi THEN k - 1 ELSE Max(obl.hi, k)
        IN IF lo = 1 /\ hi = 4 THEN AllObl
           ELSE [tier |-> "range", lo |-> lo, hi |-> hi]
   [] OTHER -> AllObl
MergeObl(a, b) ==
 CASE b.tier = "none" -> a
   [] a.tier = "none" -> b
   [] a.tier = "all" \/ b.tier = "all" -> AllObl
   [] a.tier = "keys" /\ b.tier = "keys" /\ a.lo = b.lo -> a
   [] OTHER ->
        LET lo == Min(a.lo, b.lo)
            hi == Max(a.hi, b.hi)
        IN IF lo = 1 /\ hi = 4 THEN AllObl
           ELSE [tier |-> "range", lo |-> lo, hi |-> hi]
CoveredSet(obl) == {k \in KeySet : Covers(obl, k)}

VARIABLES queued, burst, fresh, recObl, uncObl, missed, repaired, exposed,
          recOpen, passDone, dupQueued, due, job, grant, touched, done
v == <<queued,burst,fresh,recObl,uncObl,missed,repaired,exposed,
       recOpen,passDone,dupQueued,due,job,grant,touched,done>>
Init ==
 /\ queued \in {0,1} /\ burst = 0 /\ fresh = FALSE
 /\ recObl = NoneObl /\ uncObl = NoneObl
 /\ missed = {} /\ repaired = {} /\ exposed = {}
 /\ recOpen = FALSE /\ passDone = FALSE /\ dupQueued = FALSE
 /\ due \in SUBSET {"timer","retry"} /\ job = "held" /\ grant = FALSE /\ touched = {}
 /\ done = FALSE
Admit ==
 /\ burst < 2
 /\ LET k == IF burst = 0 THEN 1 ELSE 3
    IN /\ burst' = burst + 1
       /\ IF queued # 0
          THEN /\ missed' = missed \cup {k}
               /\ recObl' = IF Mutation = "pressure"
                            THEN recObl
                            ELSE MergeKey(recObl, k, Mutation = "dropRangeEdge")
               /\ UNCHANGED queued
          ELSE /\ queued' = 2 /\ UNCHANGED <<missed, recObl>>
 /\ UNCHANGED <<fresh,uncObl,repaired,exposed,recOpen,passDone,dupQueued,
                due,job,grant,touched,done>>
AmbiguousSend ==
 /\ queued # 0 /\ exposed # {1,3}
 /\ LET k == IF 1 \notin exposed THEN 1 ELSE 3
    IN /\ exposed' = exposed \cup {k}
       /\ uncObl' = MergeKey(uncObl, k, FALSE)
       /\ recObl' = MergeKey(recObl, k, FALSE)
 /\ UNCHANGED <<queued,burst,fresh,missed,repaired,recOpen,passDone,dupQueued,
                due,job,grant,touched,done>>
Publish ==
 /\ queued # 0 /\ queued' = 0
 /\ fresh' = (fresh \/ queued = 2)
 /\ recOpen' = FALSE
 /\ uncObl' = IF Mutation = "shrinkUncertain" /\ uncObl.tier # "none"
              THEN NoneObl ELSE uncObl
 /\ UNCHANGED <<burst,recObl,missed,repaired,exposed,passDone,dupQueued,
                due,job,grant,touched,done>>
Reread ==
 /\ recObl.tier # "none" /\ queued = 0
 /\ queued' = 2 /\ recObl' = NoneObl /\ recOpen' = TRUE
 /\ repaired' = repaired \cup CoveredSet(recObl)
 /\ UNCHANGED <<burst,fresh,uncObl,missed,exposed,passDone,dupQueued,
                due,job,grant,touched,done>>
CompleteFollow ==
 /\ ~passDone /\ uncObl.tier # "none"
 /\ passDone' = TRUE
 /\ IF recOpen
    THEN IF Mutation = "dupRecovery"
         THEN /\ recObl' = MergeObl(recObl, uncObl) /\ dupQueued' = TRUE
         ELSE UNCHANGED <<recObl, dupQueued>>
    ELSE /\ recObl' = MergeObl(recObl, uncObl) /\ UNCHANGED dupQueued
 /\ UNCHANGED <<queued,burst,fresh,uncObl,missed,repaired,exposed,recOpen,
                due,job,grant,touched,done>>
Renew ==
 /\ job = "held" /\ grant' = TRUE
 /\ job' = IF Mutation = "forget" THEN "closed" ELSE "pending"
 /\ UNCHANGED <<queued,burst,fresh,recObl,uncObl,missed,repaired,exposed,
                recOpen,passDone,dupQueued,due,touched,done>>
Reacquire ==
 /\ grant /\ job = "pending"
 /\ touched' = IF Mutation = "widen" THEN {1,2} ELSE {1}
 /\ job' = "closed"
 /\ UNCHANGED <<queued,burst,fresh,recObl,uncObl,missed,repaired,exposed,
                recOpen,passDone,dupQueued,due,grant,done>>
Timer ==
 /\ \E kind \in due:
     LET again == (kind = "timer" /\ Mutation = "rearm")
               \/ (kind = "retry" /\ Mutation = "retryLoop")
     IN due' = IF again THEN due ELSE due \ {kind}
 /\ UNCHANGED <<queued,burst,fresh,recObl,uncObl,missed,repaired,exposed,
                recOpen,passDone,dupQueued,job,grant,touched,done>>
Finish ==
 /\ burst = 2 /\ queued = 0 /\ recObl.tier = "none"
 /\ (uncObl.tier = "none" \/ passDone)
 /\ job = "closed" /\ due = {}
 /\ done' = TRUE
 /\ UNCHANGED <<queued,burst,fresh,recObl,uncObl,missed,repaired,exposed,
                recOpen,passDone,dupQueued,due,job,grant,touched>>
Step == ~done /\ (Admit \/ AmbiguousSend \/ Publish \/ Reread \/ CompleteFollow \/
                  Renew \/ Reacquire \/ Timer \/ Finish)
Spec == Init /\ [][Step]_v /\ WF_v(Step)
Conserved == burst = 0 \/ fresh \/ queued = 2 \/ recObl.tier # "none"
Exact == touched \subseteq {1}
Preserved == job # "closed" \/ 1 \in touched
ObligationCovers == \A k \in missed : k \in repaired \/ Covers(recObl, k)
UncertainScoped == (\A k \in exposed : Covers(uncObl, k)) /\ ~Covers(uncObl, 4)
DedupRecovery == ~dupQueued
Returns == <>done
=======================================================================
