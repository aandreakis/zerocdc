------------------- MODULE ZeroCdcReadOnlyMerge -------------------
EXTENDS Naturals, FiniteSets
CONSTANT Mutation
Keys == 1..4
VARIABLES source, members, cap, back, opened, cursor, written, removed, rechecked, twice
v == <<source,members,cap,back,opened,cursor,written,removed,rechecked,twice>>
Top(S) == IF S = {} THEN 0 ELSE CHOOSE k \in S : \A i \in S : i <= k
Prefix(S) == {k \in S : Cardinality({i \in S : i < k}) < cap}
Domain == source \cup members
End == CASE Mutation = "tailS" -> Top(source)
         [] Mutation = "tailM" -> Top(members)
         [] OTHER -> Top(Domain)
Remaining == {k \in Domain : cursor < k /\ k <= End}
Init ==
 /\ source \in SUBSET Keys /\ members \in SUBSET Keys /\ cap \in 1..2
 \* A missing candidate can reappear at the later primary lookup.
 /\ back \in (members \ source) \cup {0}
 /\ opened = FALSE /\ cursor = 0 /\ written = {} /\ removed = {} /\ rechecked = {} /\ twice = FALSE
Open == /\ ~opened /\ opened' = TRUE
        /\ UNCHANGED <<source,members,cap,back,cursor,written,removed,rechecked,twice>>
Page ==
 LET live == Prefix(Remaining \cap source)
     remote == Prefix(Remaining \cap members)
     take == Prefix(live \cup remote)
     probes == IF Mutation = "trust" THEN {} ELSE take \ live
     proposals == IF Mutation = "repeat" THEN live \cup remote ELSE take
     puts == (proposals \cap source) \cup (IF Mutation = "ignoreReturn" THEN {} ELSE probes \cap {back})
 IN /\ opened /\ Remaining # {}
    /\ written' = written \cup puts
    /\ removed' = removed \cup (proposals \ puts)
    /\ rechecked' = rechecked \cup probes
    /\ twice' = (twice \/ (proposals \cap (written \cup removed) # {}))
    /\ cursor' = IF Mutation = "skip" THEN Top(live \cup remote) ELSE Top(take)
    /\ UNCHANGED <<source,members,cap,back,opened>>
Spec == Init /\ [][Open \/ Page]_v
Complete == ~opened \/ Remaining # {} \/ written \cup removed = Domain
Correct == /\ written \subseteq source \cup {back}
           /\ removed \subseteq (members \ (source \cup {back}))
Checked == removed \subseteq rechecked
Unique == ~twice
===================================================================
