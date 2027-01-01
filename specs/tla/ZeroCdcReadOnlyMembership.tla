---------------- MODULE ZeroCdcReadOnlyMembership ----------------
EXTENDS Naturals
CONSTANT Mutation
\* Membership sets only. Present keys may change content on each pass.
K == {1,2}
VARIABLES initial, first, stable, stage, target, extra, removed, replaced
v == <<initial,first,stable,stage,target,extra,removed,replaced>>

Init ==
 /\ initial \in SUBSET K /\ first \in SUBSET K /\ stable \in SUBSET K
 /\ stage = "seed" /\ target = initial
 /\ extra = {} /\ removed = {} /\ replaced = {}
Seed ==
 /\ stage = "seed" /\ stage' = "members"
 /\ target' = target \cup first
 /\ UNCHANGED <<initial,first,stable,extra,removed,replaced>>
Members ==
 /\ stage = "members" /\ stage' = "follow"
 /\ extra' = IF Mutation = "repeatLive" THEN target \cap stable ELSE {}
 /\ removed' = CASE Mutation = "dropPresent" -> target
                 [] Mutation = "missAbsent" -> {}
                 [] OTHER -> target \ stable
 /\ target' = target \ removed'
 /\ UNCHANGED <<initial,first,stable,replaced>>
Follow ==
 /\ stage = "follow" /\ stage' = "refresh"
 /\ target' = IF Mutation = "omitNext" THEN target ELSE target \cup stable
 /\ UNCHANGED <<initial,first,stable,extra,removed,replaced>>
Refresh ==
 /\ stage = "refresh" /\ stage' = "done"
 /\ replaced' = IF Mutation = "skipForced" THEN stable \ target ELSE stable
 /\ target' = (target \ (target \ stable)) \cup replaced'
 /\ UNCHANGED <<initial,first,stable,extra,removed>>
Spec == Init /\ [][Seed \/ Members \/ Follow \/ Refresh]_v
Once == first = stable => extra \cap first = {}
NoLoss == removed \cap stable = {}
Checked == stage = "follow" => (initial \cup first) \ stable \subseteq removed
Settles == stage = "refresh" => target = stable
Forced == stage = "done" => replaced = stable /\ target = stable
====================================================================
