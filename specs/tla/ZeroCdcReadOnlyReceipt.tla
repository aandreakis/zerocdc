-------------------- MODULE ZeroCdcReadOnlyReceipt --------------------
EXTENDS Naturals
CONSTANT Mutation
\* A Coexist point request for key 1 waits for a preexisting live row,
\* possibly also key 1. During drain (ord <= until in slot), ordinary
\* batches (ord > until in trailing) may queue and cancel independently,
\* and a post-commit readback dispute arms revisit without certifying.
VARIABLES stage, slot, trailing, origin, excluded, expected, restarted,
          disputed, revisit, visible, coverage, trailingExcluded
v == <<stage,slot,trailing,origin,excluded,expected,restarted,
       disputed,revisit,visible,coverage,trailingExcluded>>
Init ==
 /\ stage = "open" /\ slot \in {0,1,2} /\ trailing = 0 /\ origin = "ordinary"
 /\ excluded = FALSE /\ expected = FALSE /\ restarted = FALSE
 /\ disputed = FALSE /\ revisit = FALSE /\ visible = FALSE /\ coverage = FALSE
 /\ trailingExcluded = FALSE
Send ==
 /\ slot # 0 /\ slot' = 0
 /\ UNCHANGED <<stage,trailing,origin,excluded,expected,restarted,
                disputed,revisit,visible,coverage,trailingExcluded>>
Dispute ==
 /\ stage = "drain" /\ slot # 0 /\ slot' = 0
 /\ disputed' = TRUE
 /\ revisit' = (Mutation # "dropDisputeRevisit")
 /\ UNCHANGED <<stage,trailing,origin,excluded,expected,restarted,
                visible,coverage,trailingExcluded>>
Cancel ==
 /\ slot # 0 /\ slot' = 0
 /\ expected' = (expected \/ origin = "request")
 /\ excluded' = (excluded \/
       CASE Mutation = "any" -> TRUE
         [] Mutation = "key" -> slot = 1
         [] Mutation = "ignore" -> FALSE
         [] OTHER -> stage # "open")
 /\ UNCHANGED <<stage,trailing,origin,restarted,
                disputed,revisit,visible,coverage,trailingExcluded>>
Acquire ==
 /\ stage = "open" /\ slot = 0 /\ stage' = "drain"
 /\ slot' \in {0,1} /\ origin' = IF Mutation = "wrongOwner" THEN "ordinary" ELSE "request"
 /\ excluded' = (excluded \/ slot' = 0)
 /\ expected' = (expected \/ slot' = 0)
 /\ UNCHANGED <<trailing,restarted,disputed,revisit,visible,coverage,trailingExcluded>>
EnqueueTrailing ==
 /\ stage = "drain" /\ trailing = 0
 /\ trailing' \in {1,2}
 /\ UNCHANGED <<stage,slot,origin,excluded,expected,restarted,
                disputed,revisit,visible,coverage,trailingExcluded>>
SendTrailing ==
 /\ slot = 0 /\ trailing # 0 /\ trailing' = 0
 /\ UNCHANGED <<stage,slot,origin,excluded,expected,restarted,
                disputed,revisit,visible,coverage,trailingExcluded>>
CancelTrailing ==
 /\ trailing # 0 /\ trailing' = 0
 /\ LET bad == Mutation = "trailingExclude"
    IN /\ excluded' = (excluded \/ bad)
       /\ trailingExcluded' = (trailingExcluded \/ bad)
 /\ UNCHANGED <<stage,slot,origin,expected,restarted,
                disputed,revisit,visible,coverage>>
Restart ==
 /\ ~restarted /\ restarted' = TRUE
 /\ excluded' = IF Mutation = "lost" THEN FALSE ELSE excluded
 /\ UNCHANGED <<stage,slot,trailing,origin,expected,
                disputed,revisit,visible,coverage,trailingExcluded>>
Close ==
 /\ stage = "drain" /\ slot = 0 /\ stage' = "closed"
 /\ visible' = (~excluded /\ (~disputed \/ Mutation = "certOnDispute"))
 /\ coverage' = (~disputed \/ Mutation = "certOnDispute")
 /\ UNCHANGED <<slot,trailing,origin,expected,excluded,restarted,
                disputed,revisit,trailingExcluded>>
Step == stage # "closed" /\
        (Send \/ Dispute \/ Cancel \/ Acquire \/ EnqueueTrailing \/
         SendTrailing \/ CancelTrailing \/ Restart \/ Close)
Spec == Init /\ [][Step]_v
Owned == slot = 0 \/ (origin = "request" <=> stage = "drain")
Accurate == stage # "closed" \/ excluded = expected
DisputeNoCert == ~disputed \/ (~visible /\ ~coverage /\ revisit)
TrailingNoExclude == ~trailingExcluded
=======================================================================
