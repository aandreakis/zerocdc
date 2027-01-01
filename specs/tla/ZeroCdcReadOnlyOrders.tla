------------------- MODULE ZeroCdcReadOnlyOrders --------------------
EXTENDS Naturals
CONSTANT Mutation
\* One route imports a high winner, its sibling starts empty.
\* A shared page changes both readers. A forced page belongs to route 1.
Max == 3
Routes == 1..2
VARIABLES issued, history, held, cursor, requested, admitted, steps, restart, covered
v == <<issued,history,held,cursor,requested,admitted,steps,restart,covered>>
Base == [r \in Routes |-> IF r = 1 THEN Max-1 ELSE 0]
Init ==
 /\ issued = Base
 /\ history = Base /\ held = FALSE /\ cursor = 0 /\ requested = 0
 /\ covered = 0 /\ admitted = 0 /\ steps = 0 /\ restart = FALSE

Page(shared, commit) ==
 /\ steps < 3
 /\ steps' = steps + 1
 /\ UNCHANGED restart
 /\ IF commit
    THEN LET full == issued[1] = Max
             stop == full /\ Mutation # "wrap"
             send == shared /\ ~(Mutation = "stall" /\ stop) /\ issued[2] < Max
         IN /\ issued' = [r \in Routes |->
                  IF r = 2 THEN IF send THEN (IF Mutation = "couple" THEN issued[1]+1 ELSE issued[r]+1) ELSE issued[r]
                  ELSE IF stop THEN issued[r] ELSE IF full THEN 1 ELSE issued[r]+1]
            /\ history' = [r \in Routes |->
                  IF (r=1 /\ ~stop) \/ (r=2 /\ send) THEN history[r]+1 ELSE history[r]]
            /\ held' = (full /\ Mutation # "forgetHold")
            /\ requested' = IF shared THEN requested ELSE requested+1
            /\ cursor' = IF shared \/ (stop /\ Mutation # "credit") THEN cursor ELSE cursor+1
            /\ covered' = IF ~shared /\ history[1] < Max THEN covered+1 ELSE covered
            /\ admitted' = IF shared THEN admitted+1 ELSE admitted
    ELSE /\ UNCHANGED <<history,held,cursor,requested,admitted,covered>>
         /\ issued' = IF Mutation = "leak" THEN [issued EXCEPT ![1]=Max] ELSE issued

Restart ==
 /\ ~restart /\ restart' = TRUE
 /\ issued' = IF Mutation = "reuse" THEN Base ELSE issued
 /\ UNCHANGED <<history,held,cursor,requested,admitted,steps,covered>>

Next == (\E s,c \in BOOLEAN : Page(s,c)) \/ Restart
Spec == Init /\ [][Next]_v
Independent == issued[2] = admitted
Durable == issued[1] = history[1] /\ issued[1] <= Max
NoSkip == cursor = covered /\ cursor <= requested
Held == admitted+requested <= 1 \/ held
======================================================================
