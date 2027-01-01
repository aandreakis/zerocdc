-------------------- MODULE ZeroCdcReadOnlyEmpty -------------------
EXTENDS Naturals
CONSTANT Mutation
\* A delete was authorized by a point miss while another row existed.
\* One route disallows an empty source. The other expressly allows it.
VARIABLES evidence, phase, held, permitted, restarted, sent
v == <<evidence,phase,held,permitted,restarted,sent>>
Full == {"end","lookup","sibling","page","laterLive"}
Init ==
 /\ evidence \in Full \cup {"range"}
 /\ phase = "queued" /\ held = FALSE /\ permitted = TRUE
 /\ restarted = FALSE /\ sent = FALSE
Observe ==
 /\ phase = "queued" /\ phase' = "observed"
 /\ held' = ((evidence \in Full \/ Mutation = "rangeEmpty")
         /\ ~(Mutation = "missPage" /\ evidence = "page")
         /\ ~(Mutation = "rescind" /\ evidence = "laterLive")
         /\ ~(Mutation = "missEnd" /\ evidence = "end")
         /\ ~(Mutation = "onlySelf" /\ evidence = "sibling"))
 /\ permitted' = (Mutation # "allHeld")
 /\ UNCHANGED <<evidence,restarted,sent>>
Restart ==
 /\ phase # "done" /\ ~restarted /\ restarted' = TRUE
 /\ held' = (held /\ Mutation # "volatile")
 /\ UNCHANGED <<evidence,phase,permitted,sent>>
Process ==
 /\ phase = "observed" /\ phase' = "done"
 /\ sent' = (~held \/ Mutation = "oldSlot")
 /\ UNCHANGED <<evidence,held,permitted,restarted>>
Next == Observe \/ Restart \/ Process
Spec == Init /\ [][Next]_v
Protected == (phase # "queued" /\ evidence \in Full) => (held /\ ~sent)
Scoped == permitted /\ (evidence = "range" => ~held)
====================================================================
