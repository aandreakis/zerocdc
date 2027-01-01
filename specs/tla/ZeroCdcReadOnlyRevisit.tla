-------------------- MODULE ZeroCdcReadOnlyRevisit --------------------
EXTENDS Naturals
CONSTANT Mutation
\* Only search is selected. No removal rights. Both readers have A.
\* Search observes absence, possibly followed by a second forced visit
\* that again sees A. Neither observation discharges an ordinary revisit.
VARIABLES stage, revisit, crash, extra, delivered, removed
v == <<stage,revisit,crash,extra,delivered,removed>>
Init ==
 /\ stage = 0 /\ revisit = {} /\ crash = FALSE /\ extra = FALSE
 /\ delivered = {} /\ removed = FALSE
Exclude ==
 /\ stage = 0 /\ stage' = 1
 /\ removed' = (Mutation = "eraseRow")
 /\ revisit' = CASE Mutation = "noVisit" -> {}
                 [] Mutation = "both" -> {"search","report"}
                 [] OTHER -> {"search"}
 /\ UNCHANGED <<extra,crash,delivered>>
Again ==
 /\ stage = 1 /\ ~extra /\ extra' = TRUE
 /\ revisit' = IF Mutation = "clearEqual" THEN {} ELSE revisit
 /\ UNCHANGED <<stage,crash,delivered,removed>>
Restart ==
 /\ ~crash /\ crash' = TRUE
 /\ revisit' = IF Mutation = "missReopen" THEN {} ELSE revisit
 /\ UNCHANGED <<stage,extra,delivered,removed>>
Follow ==
 /\ stage = 1 /\ stage' = 2
 /\ delivered' = revisit /\ revisit' = {}
 /\ UNCHANGED <<crash,extra,removed>>
Spec == Init /\ [][Exclude \/ Again \/ Restart \/ Follow]_v
Preserve == ~removed
Renew == (stage = 2) => (delivered = {"search"} /\ revisit = {})
====================================================================
