------------------- MODULE ZeroCdcReadOnlyFastForward -------------------
EXTENDS Naturals
CONSTANT Mutation
\* Option 3 Coexist UPDATE-only fast-forward path plus force_verify hint:
\* (a) NoPhantomOnPreserve: rolled-back INSERT never creates a sink row.
\* (b) HealsRollback: rolled-back UPDATE against unchanged inventory heals
\*     when force_verify arms revisit before shared().
\* (c) NoSelfDispute: fast-forward skips routes with worker in flight or
\*     non-empty backlog.
VARIABLES sinkIns,
          phase, srcUpd, invUpd, sinkUpd, revisit,
          workerBusy, depthPos, ffWhileBusy
v == <<sinkIns,phase,srcUpd,invUpd,sinkUpd,revisit,workerBusy,depthPos,ffWhileBusy>>

Init ==
 /\ sinkIns = "absent"
 /\ phase = "idle" /\ srcUpd = "A" /\ invUpd = "A" /\ sinkUpd = "A" /\ revisit = FALSE
 /\ workerBusy = FALSE /\ depthPos = FALSE /\ ffWhileBusy = FALSE

FfRolledBackInsert ==
 /\ sinkIns = "absent"
 /\ IF Mutation = "allowInsert"
    THEN sinkIns' = "phantom"
    ELSE sinkIns' = "absent"
 /\ UNCHANGED <<phase,srcUpd,invUpd,sinkUpd,revisit,workerBusy,depthPos,ffWhileBusy>>

FastForwardUpdate ==
 /\ phase = "idle"
 /\ IF Mutation = "ignoreBusy" THEN TRUE ELSE (~workerBusy /\ ~depthPos)
 /\ phase' = "ff_sent"
 /\ sinkUpd' = "B"
 /\ ffWhileBusy' = (ffWhileBusy \/ workerBusy \/ depthPos)
 /\ UNCHANGED <<sinkIns,srcUpd,invUpd,revisit,workerBusy,depthPos>>

ArmForceVerify ==
 /\ phase = "ff_sent"
 /\ phase' = "hint_armed"
 /\ revisit' = (Mutation # "dropVerifyRevisit")
 /\ UNCHANGED <<sinkIns,srcUpd,invUpd,sinkUpd,workerBusy,depthPos,ffWhileBusy>>

SharedHintRead ==
 /\ phase = "hint_armed"
 /\ phase' = "done"
 /\ IF revisit \/ srcUpd # invUpd
    THEN /\ sinkUpd' = srcUpd /\ revisit' = FALSE
    ELSE /\ UNCHANGED <<sinkUpd,revisit>>
 /\ UNCHANGED <<sinkIns,srcUpd,invUpd,workerBusy,depthPos,ffWhileBusy>>

ToggleBusy ==
 /\ \E b, d \in BOOLEAN : workerBusy' = b /\ depthPos' = d
 /\ UNCHANGED <<sinkIns,phase,srcUpd,invUpd,sinkUpd,revisit,ffWhileBusy>>

Step ==
 \/ FfRolledBackInsert
 \/ FastForwardUpdate
 \/ ArmForceVerify
 \/ SharedHintRead
 \/ ToggleBusy
Spec == Init /\ [][Step]_v

NoPhantomOnPreserve == sinkIns = "absent"
HealsRollback == phase = "done" => sinkUpd = srcUpd
NoSelfDispute == ~ffWhileBusy
=======================================================================
