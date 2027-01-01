------------------- MODULE ZeroCdcV2CoreConvergence -------------------
EXTENDS Integers, FiniteSets
CONSTANT Mutation
\* Composed ZeroCDC v2 core convergence, overflow and empty-guard model:
\* - Two keys K = {1, 2}, two routes {"preserve", "mirror"}
\* - WaitCap("preserve") = 1, WaitCap("mirror") = 2, no artificial dirtyCap
\*   and no needFollow alternation.
\* - On WaitCap (pending_keys) overflow, Follow and Recover mark base[r][k] = -1
\*   (digest IS NULL) directly in SQLite so Follow's indexed K-way baseline scan
\*   naturally visits every dirty key in exact primary-key order with zero
\*   convex-span coarsening and zero recovery livelock.
\* - Fresh preserve and mirror startup recovery both start with pendingRec = {1, 2}
\*   and seedDone = FALSE. Initial bootstrap completion never clears overflow/recovery
\*   obligations accumulated during that pass, and spill during bootstrap never
\*   installs a clean digest (cleanOnBootstrapSpill).
\* - RecoverRouteStep marks differing live observations dirty (-1) instead of
\*   installing clean baselines directly.
\* - NoSharedClobber compares base["mirror"] structurally against mirrorBaseSnap
\*   across every single-route transition instead of relying on a mutation-only flag.
\* - Strong symmetry-free temporal liveness Converges uses <>[] requiring both
\*   value agreement and empty recovery queues once settled nonempty.

Keys == {1, 2}
Routes == {"preserve", "mirror"}

VARIABLES src, settled,
          base, wait, view,
          activeRec, pendingRec, seedDone,
          emptyHold, held,
          absConfirmed1, badEmptyDel, mirrorBaseSnap

v == <<src, settled, base, wait, view,
       activeRec, pendingRec, seedDone, emptyHold, held,
       absConfirmed1, badEmptyDel, mirrorBaseSnap>>

WaitCount(r) == Cardinality({k \in Keys : wait[r][k] # -2})
WaitCap(r) == IF r = "preserve" THEN 1 ELSE 2
AnyLive == \E k \in Keys : src[k] # 0

\* Apply one key k to one route r during FollowPass (ascending PK order 1 then 2).
FollowRouteStep(r, k, b, w, p, a, seeded) ==
  LET covered == (k \in a \/ k \in p)
      suppressOk ==
        IF Mutation = "suppressDuringPendingRecover"
        THEN b[k] = src[k]
        ELSE b[k] = src[k] /\ ~covered
      needSend ==
        IF src[k] = 0
        THEN r = "mirror" /\ (b[k] # 0 \/ covered)
        ELSE ~suppressOk
      wc == Cardinality({j \in Keys : w[j] # -2})
      fits == wc < WaitCap(r) \/ w[k] # -2
  IN
  IF src[k] = 0 /\ r = "preserve"
  THEN [b |-> [b EXCEPT ![k] = 0],
        w |-> IF Mutation = "keepWaitingOnPreserveAbsence" THEN w ELSE [w EXCEPT ![k] = -2],
        p |-> p,
        a |-> a]
  ELSE IF needSend /\ fits
       THEN [b |-> [b EXCEPT ![k] = src[k]],
             w |-> [w EXCEPT ![k] = src[k]],
             p |-> p,
             a |-> a]
       ELSE IF needSend /\ ~fits
            THEN [b |-> IF seeded
                        THEN [b EXCEPT ![k] = -1]
                        ELSE IF Mutation = "cleanOnBootstrapSpill"
                             THEN [b EXCEPT ![k] = src[k]]
                             ELSE [b EXCEPT ![k] = -1],
                  w |-> w,
                  p |-> p,
                  a |-> a]
            ELSE [b |-> b,
                  w |-> w,
                  p |-> IF Mutation = "suppressDuringPendingRecover" /\ src[k] # 0 /\ b[k] = src[k]
                        THEN p \ {k} ELSE p,
                  a |-> IF Mutation = "suppressDuringPendingRecover" /\ src[k] # 0 /\ b[k] = src[k]
                        THEN a \ {k} ELSE a]

Init ==
 /\ src = [k \in Keys |-> 2]
 /\ settled = FALSE
 /\ base = [r \in Routes |-> [k \in Keys |-> 1]]
 /\ wait = [r \in Routes |-> [k \in Keys |-> -2]]
 /\ view = [r \in Routes |-> [k \in Keys |-> IF r = "mirror" /\ k = 2 THEN 2 ELSE 1]]
 /\ activeRec = [r \in Routes |-> {}]
 /\ pendingRec = [r \in Routes |-> Keys]
 /\ seedDone = [r \in Routes |-> FALSE]
 /\ emptyHold = FALSE
 /\ held = [r \in Routes |-> FALSE]
 /\ absConfirmed1 = FALSE
 /\ badEmptyDel = FALSE
 /\ mirrorBaseSnap = [k \in Keys |-> 1]

\* Monotonic source transitions: key 1 can delete (2->0); key 2 can revert (2->1) or delete (2->0).
SourceDelete1 ==
 /\ ~settled /\ src[1] = 2
 /\ src' = [src EXCEPT ![1] = 0]
 /\ absConfirmed1' = FALSE
 /\ UNCHANGED <<settled, base, wait, view, activeRec, pendingRec, seedDone,
                emptyHold, held, badEmptyDel, mirrorBaseSnap>>

SourceRevert2 ==
 /\ ~settled /\ src[2] = 2
 /\ src' = [src EXCEPT ![2] = 1]
 /\ UNCHANGED <<settled, base, wait, view, activeRec, pendingRec, seedDone,
                emptyHold, held, absConfirmed1, badEmptyDel, mirrorBaseSnap>>

SourceDelete2 ==
 /\ ~settled /\ src[2] # 0
 /\ src' = [src EXCEPT ![2] = 0]
 /\ UNCHANGED <<settled, base, wait, view, activeRec, pendingRec, seedDone,
                emptyHold, held, absConfirmed1, badEmptyDel, mirrorBaseSnap>>

SourceSettle ==
 /\ ~settled
 /\ settled' = TRUE
 /\ UNCHANGED <<src, base, wait, view, activeRec, pendingRec, seedDone,
                emptyHold, held, absConfirmed1, badEmptyDel, mirrorBaseSnap>>

\* Whole-table empty observation commits emptyHold atomically and holds mirror.
ObserveEmpty ==
 /\ ~AnyLive /\ ~emptyHold
 /\ emptyHold' = TRUE
 /\ held' = [held EXCEPT !["mirror"] = TRUE]
 /\ UNCHANGED <<src, settled, base, wait, view, activeRec, pendingRec, seedDone,
                absConfirmed1, badEmptyDel, mirrorBaseSnap>>

\* Operator runs ordinary recover while table is still emptyHold.
RecoverClearHold ==
 /\ held["mirror"] /\ emptyHold
 /\ held' = [held EXCEPT !["mirror"] = FALSE]
 /\ UNCHANGED <<src, settled, base, wait, view, activeRec, pendingRec, seedDone,
                emptyHold, absConfirmed1, badEmptyDel, mirrorBaseSnap>>

\* Single-route forced Refresh on preserve for a changed live key k (marks base dirty directly).
ForcedRefresh(k) ==
 /\ ~settled /\ AnyLive /\ ~emptyHold /\ src[k] = 2
 /\ base["preserve"][k] = 1 /\ ~(k \in activeRec["preserve"])
 /\ wait["preserve"][k] # 2 /\ view["preserve"][k] # 2
 /\ LET r == "preserve" IN
    IF WaitCount(r) < 1
    THEN /\ wait' = [wait EXCEPT ![r][k] = 2]
         /\ IF Mutation = "sharedBaselineClobber"
            THEN base' = [rr \in Routes |-> [base[rr] EXCEPT ![k] = 2]]
            ELSE base' = [base EXCEPT ![r][k] = -1]
    ELSE /\ base' = [base EXCEPT ![r][k] = -1]
         /\ UNCHANGED wait
 /\ UNCHANGED <<src, settled, view, activeRec, pendingRec, seedDone, emptyHold, held,
                absConfirmed1, badEmptyDel, mirrorBaseSnap>>

\* Ordinary shared Follow pass scanning keys 1 then 2 across both routes.
FollowPass ==
 /\ AnyLive /\ ~emptyHold
 /\ LET res == [r \in Routes |->
          LET s1 == FollowRouteStep(r, 1, base[r], wait[r], pendingRec[r], activeRec[r], seedDone[r]) IN
          FollowRouteStep(r, 2, s1.b, s1.w, s1.p, s1.a, seedDone[r])]
    IN
    /\ base' = [r \in Routes |-> res[r].b]
    /\ wait' = [r \in Routes |-> res[r].w]
    /\ pendingRec' = [r \in Routes |->
         IF Mutation = "cleanOnBootstrapSpill" /\ ~seedDone[r]
         THEN {}
         ELSE res[r].p]
    /\ activeRec' = [r \in Routes |->
         IF Mutation = "cleanOnBootstrapSpill" /\ ~seedDone[r]
         THEN {}
         ELSE res[r].a]
    /\ seedDone' = [r \in Routes |-> TRUE]
    /\ mirrorBaseSnap' = res["mirror"].b
    /\ absConfirmed1' = (src[1] = 0)
 /\ UNCHANGED <<src, settled, view, emptyHold, held, badEmptyDel>>

\* Start recovery generation: move pendingRec -> activeRec atomically (no needFollow gate).
StartRecover(r) ==
 /\ activeRec[r] = {} /\ pendingRec[r] # {}
 /\ activeRec' = [activeRec EXCEPT ![r] = pendingRec[r]]
 /\ pendingRec' = [pendingRec EXCEPT ![r] = {}]
 /\ UNCHANGED <<src, settled, base, wait, view, seedDone, emptyHold, held,
                absConfirmed1, badEmptyDel, mirrorBaseSnap>>

\* Apply one key k to one route r during RecoverPass (ascending PK order 1 then 2).
\* Differing live observations and WaitCap overflows mark dirty (-1) directly (no dirtyCap spill).
RecoverRouteStep(r, k, b, w, p, a) ==
  IF k \notin a
  THEN [b |-> b, w |-> w, p |-> p, a |-> a]
  ELSE LET nextA == a \ {k}
           wc == Cardinality({j \in Keys : w[j] # -2})
           fits == wc < WaitCap(r) \/ w[k] # -2
       IN
       IF fits
       THEN IF src[k] = 0 /\ r = "preserve"
            THEN [b |-> [b EXCEPT ![k] = 0],
                  w |-> [w EXCEPT ![k] = -2],
                  p |-> p,
                  a |-> nextA]
            ELSE IF b[k] = src[k] \/ b[k] = -1
                 THEN [b |-> b,
                       w |-> [w EXCEPT ![k] = src[k]],
                       p |-> p,
                       a |-> nextA]
                 ELSE [b |-> [b EXCEPT ![k] = -1],
                       w |-> [w EXCEPT ![k] = src[k]],
                       p |-> p,
                       a |-> nextA]
       ELSE [b |-> [b EXCEPT ![k] = -1],
             w |-> w,
             p |-> p,
             a |-> nextA]

\* Process one active recovery generation page (keys 1 then 2 in ascending PK order, page_rows = 2).
RecoverPass(r) ==
 /\ AnyLive /\ ~emptyHold /\ activeRec[r] # {}
 /\ LET s1 == RecoverRouteStep(r, 1, base[r], wait[r], pendingRec[r], activeRec[r])
        s2 == RecoverRouteStep(r, 2, s1.b, s1.w, s1.p, s1.a)
    IN
    /\ base' = [base EXCEPT ![r] = s2.b]
    /\ wait' = [wait EXCEPT ![r] = s2.w]
    /\ pendingRec' = [pendingRec EXCEPT ![r] = s2.p]
    /\ activeRec' = [activeRec EXCEPT ![r] = s2.a]
    /\ mirrorBaseSnap' = IF r = "mirror" THEN s2.b ELSE mirrorBaseSnap
 /\ UNCHANGED <<src, settled, view, seedDone, emptyHold, held, absConfirmed1, badEmptyDel>>

\* Mutation: completing an active recovery clears pendingRec unconditionally.
FinishRecover(r) ==
 /\ activeRec[r] = {} /\ pendingRec[r] # {}
 /\ Mutation = "clearPendingOnRecover"
 /\ pendingRec' = [pendingRec EXCEPT ![r] = {}]
 /\ UNCHANGED <<src, settled, base, wait, view, activeRec, seedDone, emptyHold, held,
                absConfirmed1, badEmptyDel, mirrorBaseSnap>>

\* Deliver ready waiting items for route r.
Deliver(r) ==
 /\ ~held[r]
 /\ \E k \in Keys : wait[r][k] # -2
 /\ LET canDel == IF Mutation = "dispatchDeleteWhileEmptyHeld"
                  THEN TRUE
                  ELSE ~emptyHold
        ready(k) == wait[r][k] # -2 /\ (wait[r][k] = 0 => r = "mirror" /\ canDel)
    IN
    /\ \E k \in Keys : ready(k)
    /\ view' = [view EXCEPT ![r] = [k \in Keys |-> IF ready(k) THEN wait[r][k] ELSE view[r][k]]]
    /\ wait' = [wait EXCEPT ![r] = [k \in Keys |-> IF ready(k) THEN -2 ELSE wait[r][k]]]
    /\ badEmptyDel' = (badEmptyDel \/ (\E k \in Keys : ready(k) /\ wait[r][k] = 0 /\ emptyHold))
 /\ UNCHANGED <<src, settled, base, activeRec, pendingRec, seedDone, emptyHold, held,
                absConfirmed1, mirrorBaseSnap>>

ProgressStep ==
 \/ SourceSettle
 \/ FollowPass
 \/ (\E r \in Routes : StartRecover(r))
 \/ (\E r \in Routes : RecoverPass(r))
 \/ (\E r \in Routes : Deliver(r))

Step ==
 \/ SourceDelete1
 \/ SourceRevert2
 \/ SourceDelete2
 \/ ObserveEmpty
 \/ RecoverClearHold
 \/ (\E k \in Keys : ForcedRefresh(k))
 \/ (\E r \in Routes : FinishRecover(r))
 \/ ProgressStep

Fairness ==
 /\ WF_v(SourceSettle)
 /\ WF_v(FollowPass)
 /\ (\A r \in Routes : WF_v(StartRecover(r)))
 /\ (\A r \in Routes : WF_v(RecoverPass(r)))
 /\ (\A r \in Routes : WF_v(Deliver(r)))

Spec == Init /\ [][Step]_v /\ Fairness

\* Real structural invariants:
SuppressionJustified ==
 \A r \in Routes, k \in Keys :
   (src[k] # 0 /\ base[r][k] = src[k] /\ view[r][k] # src[k])
     => (wait[r][k] = src[k] \/ k \in activeRec[r] \/ k \in pendingRec[r])

PreserveAbsenceClean == absConfirmed1 => wait["preserve"][1] = -2

EmptyGuardHolds == ~badEmptyDel

NoSharedClobber == base["mirror"] = mirrorBaseSnap

\* Strong symmetry-free temporal liveness: once source settles nonempty, both routes
\* permanently agree with src AND all recovery obligations drain permanently.
Converges ==
 <>[]( (settled /\ AnyLive) =>
       ( (\A k \in Keys :
            (src[k] # 0 => view["preserve"][k] = src[k] /\ view["mirror"][k] = src[k])
            /\ (src[k] = 0 => view["mirror"][k] = 0))
         /\ activeRec["preserve"] = {} /\ pendingRec["preserve"] = {}
         /\ activeRec["mirror"] = {} /\ pendingRec["mirror"] = {} ) )
=======================================================================
