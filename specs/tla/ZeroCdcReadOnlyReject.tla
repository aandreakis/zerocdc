-------------------- MODULE ZeroCdcReadOnlyReject --------------------
EXTENDS Naturals
CONSTANT Mutation
\* Both enrolled routes refer to the rejected table. A third route
\* belongs to a different table. Old values and outstanding attempts
\* remain quarantined until each route is explicitly recovered.
VARIABLES atStart, phase, held, old, attempts, sent, recovery, issued, jobs, crash
v == <<atStart,phase,held,old,attempts,sent,recovery,issued,jobs,crash>>
Affected == {1,2}
Init ==
 /\ atStart \in BOOLEAN /\ phase = "open" /\ held = {}
 /\ old = Affected /\ attempts \in SUBSET Affected /\ sent = {}
 /\ recovery = {} /\ issued = 4 /\ jobs = {2} /\ crash = FALSE
Signal ==
 /\ phase = "open" /\ phase' = "rejected"
 /\ held' = CASE Mutation = "startup" /\ atStart -> {}
              [] Mutation = "running" /\ ~atStart -> {}
              [] Mutation = "broadcast" -> Affected \cup {3}
              [] Mutation = "firstOnly" -> {1}
              [] OTHER -> Affected
 /\ issued' = IF Mutation = "lower" THEN 0 ELSE issued
 /\ UNCHANGED <<atStart,old,attempts,sent,recovery,jobs,crash>>
Restart ==
 /\ phase # "open" /\ ~crash /\ crash' = TRUE
 /\ held' = IF Mutation = "transient" THEN {} ELSE held
 /\ UNCHANGED <<atStart,phase,old,attempts,sent,recovery,issued,jobs>>
Resume(r) ==
 /\ r \in held /\ r \in Affected
 /\ (r \notin attempts \/ Mutation = "unsafeResume")
 /\ held' = held \ {r}
 /\ old' = IF Mutation = "retain" THEN old ELSE old \ {r}
 /\ recovery' = IF Mutation = "noRepair" THEN recovery ELSE recovery \cup {r}
 /\ jobs' = IF Mutation = "erase" THEN {} ELSE jobs
 /\ UNCHANGED <<atStart,phase,attempts,sent,issued,crash>>
Isolate ==
 /\ attempts # {} /\ attempts' = {}
 /\ UNCHANGED <<atStart,phase,held,old,sent,recovery,issued,jobs,crash>>
Send(r) ==
 /\ phase = "rejected" /\ r \in old /\ (r \notin held \/ Mutation = "override")
 /\ sent' = sent \cup {r}
 /\ UNCHANGED <<atStart,phase,held,old,attempts,recovery,issued,jobs,crash>>
Next == Signal \/ Restart \/ Isolate \/ (\E r \in Affected: Resume(r) \/ Send(r))
Spec == Init /\ [][Next]_v
Quarantine == phase = "rejected" => (old \subseteq held /\ sent = {})
Isolated == phase = "rejected" => attempts \subseteq held
Scope == 3 \notin held
Coverage == phase = "rejected" => Affected = (held \cap Affected) \cup recovery
Preserved == issued = 4 /\ jobs = {2}
====================================================================
