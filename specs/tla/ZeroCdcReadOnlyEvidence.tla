---------------------- MODULE ZeroCdcReadOnlyEvidence ----------------------
EXTENDS Naturals
CONSTANT Mutation
\* Independent counterexample families. A forced recovery has two pages.
\* The second key has a reused revision and a colliding fingerprint.
VARIABLES scenario, cursor, fresh, resident, pending, restarted, result,
          applied, published, lost, held, request, grant
v == <<scenario,cursor,fresh,resident,pending,restarted,result,
       applied,published,lost,held,request,grant>>
Init ==
 /\ scenario \in {"reset","mirror","authority","publication","replay"}
 /\ cursor = 0 /\ fresh = {} /\ resident = {1,2} /\ pending = {1,2}
 /\ restarted = FALSE /\ result = {} /\ applied = 0 /\ published = 0
 /\ lost = FALSE /\ held = FALSE /\ request = FALSE /\ grant = TRUE
Crash ==
 /\ scenario = "reset" /\ cursor = 1 /\ ~restarted /\ restarted' = TRUE
 /\ pending' = IF Mutation = "partial" THEN {} ELSE pending
 /\ UNCHANGED <<scenario,cursor,fresh,resident,result,applied,published,lost,held,request,grant>>
Recover ==
 LET k == cursor+1 IN
 /\ scenario = "reset" /\ cursor < 2
 /\ fresh' = IF k \in pending THEN fresh \cup {k} ELSE fresh
 /\ result' = IF k \in pending /\ Mutation # "digest" THEN result \cup {k} ELSE result
 /\ pending' = pending \ {k} /\ cursor' = k
 /\ UNCHANGED <<scenario,resident,restarted,applied,published,lost,held,request,grant>>
\* An undisclosed insert can publish between a walk and a later revisit.
Walk ==
 /\ scenario = "mirror" /\ cursor < 4
 /\ cursor' = cursor+1
 /\ applied' = IF cursor = 0 THEN 1 ELSE IF cursor = 3 /\ pending # {} THEN 0 ELSE applied
 /\ published' = IF cursor = 2 THEN applied ELSE IF cursor = 3 THEN applied' ELSE published
 /\ pending' = IF cursor = 1 /\ Mutation = "invisible" /\ published = 0 THEN {} ELSE pending
 /\ UNCHANGED <<scenario,fresh,resident,restarted,result,lost,held,request,grant>>
\* Unrelated rows, standby, hidden scope, empty source, and preserve.
Guard ==
 /\ scenario = "authority" /\ cursor = 0
 /\ \E fact \in {"valid","alias","standby","empty","preserve","hint","filtered"} :
     /\ grant' = (fact = "valid")
     /\ request' = (grant' \/ Mutation = fact)
 /\ cursor' = 1
 /\ UNCHANGED <<scenario,fresh,resident,pending,restarted,result,applied,published,lost,held>>
Order ==
 /\ scenario = "publication" /\ cursor < 3
 /\ applied' = IF cursor < 2 THEN cursor+1 ELSE applied
 /\ published' = IF cursor = 2 /\ Mutation = "regress" THEN 1 ELSE applied'
 /\ cursor' = cursor+1
 /\ UNCHANGED <<scenario,fresh,resident,pending,restarted,result,lost,held,request,grant>>
\* A clickhouse-style insert at version 1 can conflict with a stored
\* version 1. A receipt for different content cannot resolve the attempt.
Replay ==
 /\ scenario = "replay" /\ cursor < 2
 /\ applied' = 1 /\ cursor' = cursor+1 /\ lost' = (cursor = 0)
 /\ IF cursor = 0 THEN /\ grant' \in BOOLEAN /\ held' = FALSE /\ request' = FALSE
    ELSE /\ grant' = grant /\ held' = (~grant /\ Mutation # "tie") /\ request' = ~held'
 /\ UNCHANGED <<scenario,fresh,resident,pending,restarted,result,published>>
Next == Crash \/ Recover \/ Walk \/ Guard \/ Order \/ Replay
Spec == Init /\ [][Next]_v
Payload == scenario # "reset" \/ cursor < 2 \/ (fresh = resident /\ result = resident)
Membership == scenario # "mirror" \/ cursor < 4 \/ published = 0
Authorized == scenario # "authority" \/ ~request \/ grant
Ordered == scenario # "publication" \/ cursor < 3 \/ published = 2
Matched == scenario # "replay" \/ cursor < 2 \/ (request = grant /\ held = ~grant)
=============================================================================
