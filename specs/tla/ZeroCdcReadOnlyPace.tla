-------------------- MODULE ZeroCdcReadOnlyPace --------------------
EXTENDS Naturals
CONSTANT Mutation
\* Two paced routes with per-route caps (route 1 cap 1, route 2 cap 2),
\* plus a sub-sampled route (follow_every = 2) that skips odd pass 1 while
\* accumulating revisit for pass 2.
VARIABLES state, depth, page, blocked, waste, pressure, paused, retired,
          restart, subRevisit, subQueued
v == <<state,depth,page,blocked,waste,pressure,paused,retired,
       restart,subRevisit,subQueued>>
Readers == {1,2}
Cap(r) == IF r = 1 THEN 1 ELSE 2
Limit(r) == IF Mutation = "sharedCap" THEN 2 ELSE Cap(r)
Init ==
 /\ state \in [Readers -> {"ok","failed","busy"}]
 /\ depth \in [Readers -> 0..2]
 /\ \A r \in Readers :
      /\ depth[r] <= Cap(r)
      /\ (state[r] = "failed" => depth[r] = 1)
      /\ (state[r] = "busy" => depth[r] = 0)
 /\ page = 0 /\ blocked = "none" /\ waste = FALSE
 /\ pressure \in BOOLEAN /\ paused = FALSE /\ retired = FALSE /\ restart = FALSE
 /\ subRevisit = FALSE /\ subQueued = FALSE
Eligible == {r \in Readers : state[r] = "ok"}
Queued == {r \in Eligible : depth[r] > 0}
Full == {r \in Eligible : depth[r] >= Limit(r)}
Wait == Full # {} /\ Queued = Eligible
Stop == CASE Mutation = "eager" -> Eligible # {} /\ Full = Eligible
          [] Mutation = "anyFull" -> Full # {}
          [] Mutation = "waitHeld" -> Wait \/ Eligible = {}
          [] OTHER -> Wait
\* Independent, reclaimable local allocation beside the ordinary queues.
Short == pressure /\ ~retired
Visit ==
 /\ page < 2 /\ ~paused /\ ~Stop
 /\ waste' = (waste \/ Wait)
 /\ page' = IF Short /\ Mutation # "skipPage" THEN page ELSE page+1
 /\ paused' = (Short /\ Mutation # "spin")
 /\ blocked' = IF Short /\ Mutation = "skipPage" THEN "lost" ELSE blocked
 /\ IF Short
    THEN UNCHANGED <<state,depth,subRevisit,subQueued>>
    ELSE /\ state' = [r \in Readers |-> IF r \in Full THEN "busy" ELSE state[r]]
         /\ depth' = [r \in Readers |->
                        IF r \in Full THEN 0
                        ELSE IF state[r] = "ok" THEN depth[r] + 1
                        ELSE depth[r]]
         /\ subRevisit' = IF page = 0 THEN Mutation # "dropSkipped" ELSE FALSE
         /\ subQueued' = IF page = 1 THEN subRevisit ELSE subQueued
 /\ UNCHANGED <<retired,pressure,restart>>
Release(r) ==
 /\ r \in Queued \/ state[r] = "retry"
 /\ \E fail \in BOOLEAN :
      IF fail
      THEN /\ state' = [state EXCEPT ![r] = "failed"]
           /\ UNCHANGED depth
      ELSE /\ state' = [state EXCEPT ![r] = "ok"]
           /\ depth' = [depth EXCEPT ![r] = depth[r] - 1]
 /\ UNCHANGED <<page,blocked,waste,pressure,paused,retired,restart,subRevisit,subQueued>>
Attach(r) ==
 /\ state[r] = "failed"
 /\ state' = [state EXCEPT ![r] =
      IF Mutation = "rejoin" /\ depth[r] >= Limit(r) THEN "ok" ELSE "retry"]
 /\ UNCHANGED <<depth,page,blocked,waste,pressure,paused,retired,restart,subRevisit,subQueued>>
Reclaim ==
 /\ paused /\ retired' = TRUE /\ paused' = FALSE
 /\ UNCHANGED <<state,depth,page,blocked,waste,pressure,restart,subRevisit,subQueued>>
Crash ==
 /\ ~restart /\ restart' = TRUE /\ paused' = FALSE
 /\ UNCHANGED <<state,depth,page,blocked,waste,pressure,retired,subRevisit,subQueued>>
Defer ==
 /\ page < 2 /\ ~paused /\ Stop /\ ~Wait
 /\ blocked' = "unnecessary"
 /\ UNCHANGED <<state,depth,page,waste,pressure,paused,retired,restart,subRevisit,subQueued>>
Next == Visit \/ Reclaim \/ Crash \/ Defer \/ (\E r \in Readers : Release(r) \/ Attach(r))
Spec == Init /\ [][Next]_v /\ WF_v(Visit) /\ WF_v(Reclaim)
             /\ (\A r \in Readers : WF_v(Release(r)))
Paced == ~waste
Independent == blocked # "unnecessary"
Atomic == blocked # "lost"
PerRouteCap == \A r \in Readers : depth[r] <= Cap(r)
SkippedNotLost == (page = 1 => subRevisit) /\ (page = 2 => subQueued)
Returns == <>(page = 2)
====================================================================
