--------------------- MODULE ZeroCdcReadOnlyAttach ---------------------
EXTENDS Naturals
CONSTANT Mutation
\* One pending delete, one independent sibling, and an asynchronous
\* attachment check. Local admission can reserve during the check.
Max == 3
VARIABLES phase, peak, managed, issued, resident, sibling, spent, pending, held, used
v == <<phase,peak,managed,issued,resident,sibling,spent,pending,held,used>>
Init ==
 /\ phase = "opening" /\ peak \in 0..Max /\ managed \in BOOLEAN
 /\ issued = 1 /\ resident = 1 /\ sibling = 1 /\ spent = 0
 /\ pending = TRUE /\ held = FALSE /\ used = FALSE
Admit ==
 /\ phase = "opening" /\ resident = 1
 /\ resident' = 2 /\ issued' = 2
 /\ UNCHANGED <<phase,peak,managed,sibling,spent,pending,held,used>>
Conflict == managed /\ peak > 1
Join == IF peak > resident THEN peak ELSE resident
Finish ==
 /\ phase = "opening" /\ phase' = "ready"
 /\ held' = IF Conflict THEN Mutation # "foreignOrder"
            ELSE peak = Max /\ Mutation # "missMax"
 /\ issued' = IF Conflict \/ Mutation = "losePeak" THEN issued
              ELSE IF Mutation = "overwrite" THEN peak ELSE Join
 /\ sibling' = IF Mutation = "crossRoute" THEN Join ELSE sibling
 /\ spent' = IF Mutation = "chargeAttach" THEN 1 ELSE spent
 /\ pending' = (Mutation # "ackAttach")
 /\ UNCHANGED <<peak,managed,resident,used>>
Use ==
 /\ ~held /\ ~used /\ (phase = "ready" \/ Mutation = "earlyUse")
 /\ used' = TRUE
 /\ UNCHANGED <<phase,peak,managed,issued,resident,sibling,spent,pending,held>>
Next == Admit \/ Finish \/ Use
Spec == Init /\ [][Next]_v
Imported == phase = "ready" => issued = (IF Conflict THEN resident ELSE Join)
Stopped == phase = "ready" => held = (Conflict \/ peak = Max)
Independent == sibling = 1
Untouched == spent = 0 /\ pending
Attached == used => phase = "ready" /\ ~held
=========================================================================
