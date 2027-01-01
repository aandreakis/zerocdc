----------------------- MODULE ZeroCdcReadOnlyGuards -----------------------
EXTENDS Naturals, FiniteSets
CONSTANT Mutation
\* Independent finite experiments. pc is a program counter within a history.
VARIABLES test, pc, active, next, protected, cap, spent, keys, floor, held,
          accepted, acquired, visible, grant, sent, tried, uncertain
v == <<test,pc,active,next,protected,cap,spent,keys,floor,held,
       accepted,acquired,visible,grant,sent,tried,uncertain>>
Init ==
 /\ test \in {"overflow","tail","read","rights","conflict","version","limit",
              "unknown","preEffect","wireRetry"}
 /\ pc = 0 /\ active = FALSE /\ next = FALSE /\ protected = FALSE
 /\ cap = 1 /\ spent = 0 /\ keys = {} /\ floor = 0 /\ held = FALSE
 /\ accepted = FALSE /\ acquired = 0 /\ visible = 0 /\ grant = TRUE /\ sent = FALSE
 /\ tried = 0 /\ uncertain = FALSE
Overflow ==
 /\ test = "overflow" /\ pc < 4
 /\ active' = (pc < 3)
 /\ protected' = (pc < 3 /\ (pc = 0 \/ (protected /\ Mutation # "evict")))
 /\ next' = (pc = 2 \/ (next /\ Mutation # "successor"))
 /\ sent' = (pc = 3 /\ protected)
 /\ UNCHANGED <<cap,spent,keys,floor,held,accepted,acquired,visible,grant,tried,uncertain>>
\* Pages with old low and high inventory keys. Source is empty in the last.
Tail ==
 /\ test = "tail" /\ pc < 3
 /\ keys' = (IF Mutation = "tail" /\ pc = 2 THEN keys ELSE keys \cup {pc})
 /\ UNCHANGED <<active,next,protected,cap,spent,floor,held,accepted,acquired,visible,grant,sent,tried,uncertain>>
Fresh ==
 /\ test = "read" /\ pc < 4
 /\ accepted' = (pc >= 1)
 /\ acquired' = (IF pc = 0 THEN 1 ELSE IF pc = 2 /\ Mutation # "stale" THEN 3 ELSE acquired)
 /\ sent' = (pc = 3)
 /\ UNCHANGED <<active,next,protected,cap,spent,keys,floor,held,visible,grant,tried,uncertain>>
Rights ==
 /\ test = "rights" /\ pc < 3
 /\ accepted' = TRUE /\ grant' = (pc = 0)
 /\ sent' = (pc = 2 /\ (grant \/ Mutation = "revoke"))
 /\ UNCHANGED <<active,next,protected,cap,spent,keys,floor,held,acquired,visible,tried,uncertain>>
Warehouse ==
 /\ test \in {"version","conflict"} /\ pc < 3
 /\ visible' = (IF pc = 0 THEN 1 ELSE IF pc = 2 THEN 3 ELSE visible)
 /\ floor' = (IF pc = 1 THEN visible+1 ELSE floor)
 /\ held' = (IF test = "version" THEN Mutation # "reset" ELSE Mutation # "success")
 /\ sent' = (pc = 2 /\ (test = "conflict" \/ ~held))
 /\ accepted' = (pc = 2 /\ ~held)
 /\ UNCHANGED <<active,next,protected,cap,spent,keys,acquired,grant,tried,uncertain>>
Remove ==
 /\ test \in {"limit","unknown"} /\ pc < 3
 /\ sent' = (pc # 1 /\ spent < cap /\ (test = "limit" \/ Mutation = "unknown"))
 /\ spent' = (IF sent' THEN spent+1 ELSE IF Mutation = "spend" THEN 0 ELSE spent)
 /\ keys' = (IF sent' THEN keys \cup {pc} ELSE keys)
 /\ UNCHANGED <<active,next,protected,cap,floor,held,accepted,acquired,visible,grant,tried,uncertain>>
PreEffect ==
 /\ test = "preEffect" /\ pc < 3
 /\ tried' = (IF pc = 1 THEN 0 ELSE 1)
 /\ spent' = (IF pc = 0 THEN spent+1
              ELSE IF pc = 1 THEN IF spent > 0 THEN spent-1 ELSE 0
              ELSE spent+1)
 /\ uncertain' = (IF pc = 1 /\ Mutation = "preEffectPollutes" THEN TRUE ELSE uncertain)
 /\ sent' = (pc = 2)
 /\ UNCHANGED <<active,next,protected,cap,keys,floor,held,accepted,acquired,visible,grant>>
WireRetry ==
 /\ test = "wireRetry" /\ pc < 4
 /\ tried' = (IF pc = 0 THEN 1 ELSE IF pc < 3 THEN 2 ELSE 0)
 /\ spent' = (CASE pc = 0 -> spent+1
                [] pc = 1 -> IF Mutation = "refundWire" THEN 0 ELSE spent
                [] pc = 2 -> IF Mutation = "doubleCharge" THEN spent+1
                             ELSE IF Mutation = "refundWire" THEN 0 ELSE spent
                [] OTHER -> spent)
 /\ uncertain' = (IF pc >= 1 THEN TRUE ELSE uncertain)
 /\ sent' = (pc = 3)
 /\ UNCHANGED <<active,next,protected,cap,keys,floor,held,accepted,acquired,visible,grant>>
Step == /\ pc' = pc+1 /\ UNCHANGED test
        /\ (Overflow \/ Tail \/ Fresh \/ Rights \/ Warehouse \/ Remove \/ PreEffect \/ WireRetry)
Spec == Init /\ [][Step]_v
Protected == test # "overflow" \/ pc < 4 \/ sent
Successor == test # "overflow" \/ pc < 4 \/ next
AllTails == test # "tail" \/ pc < 3 \/ keys = 0..2
FreshRequest == test # "read" \/ ~sent \/ acquired > 2
Revocation == test # "rights" \/ ~sent \/ grant
Reentry == test # "version" \/ ~sent \/ floor > visible
Winning == test # "conflict" \/ ~accepted \/ floor >= visible
Allowance == test # "limit" \/ Cardinality(keys) <= cap
Known == test # "unknown" \/ ~sent
NoRefundAfterWire == test # "wireRetry" \/ pc < 2 \/ spent >= 1
NoDoubleCharge == test \notin {"preEffect","wireRetry"} \/ spent <= 1
PreEffectNoUncertain == test # "preEffect" \/ ~uncertain
=============================================================================
