-------------------- MODULE ZeroCdcReadOnlySelection --------------------
EXTENDS Naturals
CONSTANT Mutation
VARIABLES depth, trailing, phase, unsafe, early
v == <<depth, trailing, phase, unsafe, early>>
\* One eligible task waiting behind preexisting ordinary work or an
\* already-draining predecessor (depth holds ord <= until, trailing holds
\* ord > until admitted during drain). Pre-drain selection sets limit = 0.
Init ==
 /\ \/ /\ phase = "pending" /\ depth \in 0..2 /\ trailing = 0
    \/ /\ phase = "drain" /\ depth \in 0..1 /\ trailing \in 0..(2-depth)
 /\ unsafe = FALSE /\ early = FALSE
DrainDone(d, t) == d = 0 /\ (Mutation # "waitTrailing" \/ t = 0)
Turn ==
 /\ phase # "open"
 /\ IF phase = "drain"
    THEN IF DrainDone(depth, trailing)
         THEN /\ depth' = trailing /\ trailing' = 0
              /\ phase' = IF trailing = 0 THEN "open" ELSE "pending"
              /\ UNCHANGED <<unsafe, early>>
         ELSE /\ trailing' = IF depth + trailing < 2 THEN trailing + 1 ELSE trailing
              /\ UNCHANGED <<depth, phase, unsafe, early>>
    ELSE LET add == depth < 2 /\ (phase = "pending" \/ Mutation = "refill")
             n == IF add THEN depth + 1 ELSE depth
             choose == depth = 0 \/ Mutation = "busyFreeze"
             freeze == phase = "frozen" \/ choose
             start == freeze /\ (n = 0 \/ Mutation = "premature")
         IN /\ depth' = n /\ trailing' = 0
            /\ phase' = IF start THEN "open" ELSE IF freeze THEN "frozen" ELSE "pending"
            /\ unsafe' = (start /\ n > 0)
            /\ early' = (early \/ (phase = "pending" /\ depth > 0 /\ choose))
Receipt ==
 /\ depth + trailing > 0
 /\ IF phase = "drain"
    THEN LET d1 == IF depth > 0 THEN depth - 1 ELSE 0
             t1 == IF depth > 0 THEN trailing ELSE trailing - 1
         IN IF DrainDone(d1, t1)
            THEN /\ depth' = t1 /\ trailing' = 0
                 /\ phase' = IF Mutation # "tableOnly" THEN "frozen" ELSE "pending"
            ELSE /\ depth' = d1 /\ trailing' = t1 /\ phase' = "drain"
    ELSE /\ depth' = depth - 1 /\ trailing' = 0
         /\ phase' = IF phase = "pending" /\ Mutation # "tableOnly" THEN "frozen" ELSE phase
 /\ UNCHANGED <<unsafe, early>>
Next == Turn \/ Receipt
Spec == Init /\ [][Next]_v /\ WF_v(Turn) /\ WF_v(Receipt)
Drained == ~unsafe
Ready == ~early
Starts == <>(phase = "open")
=======================================================================
