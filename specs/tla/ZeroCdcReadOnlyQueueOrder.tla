------------------- MODULE ZeroCdcReadOnlyQueueOrder -------------------
EXTENDS Naturals, Sequences
CONSTANT Mutation
\* Three regression checks for Astra Round 2 findings:
\* (a) Finding 1.1: BeforeEffect reset of slot 11 while waiting slot 12
\*     exists, followed by a newer observation C (rank 3).
\* (b) Finding 1.7: Exact-set task {1, 4} over 1..4 leaving key 2 untouched.
\* (c) Finding 1.3: 2 -> 1 -> 2 projection-group toggle while a: 1 -> 2 -> 1.
VARIABLES q11Val, q11Tried, q12Val, q12Present, q11Present, admittedC, lastSent, orderedOk,
          exactRetired, coveredAll,
          profPhase, srcA, baseSingle, baseP, pView, pSuppressed
v == <<q11Val,q11Tried,q12Val,q12Present,q11Present,admittedC,lastSent,orderedOk,
       exactRetired,coveredAll,
       profPhase,srcA,baseSingle,baseP,pView,pSuppressed>>

Init ==
 /\ q11Val = 1 /\ q11Tried = 1 /\ q11Present = TRUE
 /\ q12Val = 2 /\ q12Present = TRUE
 /\ admittedC = FALSE /\ lastSent = 0 /\ orderedOk = TRUE
 /\ exactRetired = FALSE /\ coveredAll = FALSE
 /\ profPhase = 0 /\ srcA = 1 /\ baseSingle = 0 /\ baseP = 1 /\ pView = 1 /\ pSuppressed = FALSE

PreEffectReset ==
 /\ q11Present /\ q11Tried = 1
 /\ q11Tried' = 0
 /\ UNCHANGED <<q11Val,q12Val,q12Present,q11Present,admittedC,lastSent,orderedOk,
                exactRetired,coveredAll,profPhase,srcA,baseSingle,baseP,pView,pSuppressed>>

AdmitC ==
 /\ ~admittedC /\ q11Present /\ q11Tried = 0 /\ q12Present
 /\ admittedC' = TRUE
 /\ IF Mutation = "replaceFirstWaiting"
    THEN /\ q11Val' = 3 /\ q12Val' = q12Val
    ELSE /\ q11Val' = q11Val /\ q12Val' = 3
 /\ UNCHANGED <<q11Tried,q12Present,q11Present,lastSent,orderedOk,
                exactRetired,coveredAll,profPhase,srcA,baseSingle,baseP,pView,pSuppressed>>

SendHead ==
 /\ q11Present \/ q12Present
 /\ IF q11Present
    THEN /\ q11Present' = FALSE /\ q11Tried' = 0
         /\ lastSent' = q11Val
         /\ orderedOk' = (orderedOk /\ q11Val >= lastSent)
         /\ UNCHANGED q12Present
    ELSE /\ q12Present' = FALSE /\ q11Tried' = 0
         /\ lastSent' = q12Val
         /\ orderedOk' = (orderedOk /\ q12Val >= lastSent)
         /\ UNCHANGED q11Present
 /\ UNCHANGED <<q11Val,q12Val,admittedC,exactRetired,coveredAll,
                profPhase,srcA,baseSingle,baseP,pView,pSuppressed>>

RetireExact ==
 /\ ~exactRetired
 /\ exactRetired' = TRUE
 /\ coveredAll' = (Mutation = "boundingBoxCoverage")
 /\ UNCHANGED <<q11Val,q11Tried,q12Val,q12Present,q11Present,admittedC,lastSent,orderedOk,
                profPhase,srcA,baseSingle,baseP,pView,pSuppressed>>

ToggleTo1 ==
 /\ profPhase = 0
 /\ profPhase' = 1
 /\ baseSingle' = 1
 /\ baseP' = IF Mutation = "staleInactiveProfile" THEN baseP ELSE 0
 /\ UNCHANGED <<q11Val,q11Tried,q12Val,q12Present,q11Present,admittedC,lastSent,orderedOk,
                exactRetired,coveredAll,srcA,pView,pSuppressed>>

ObserveB ==
 /\ profPhase = 1
 /\ profPhase' = 2 /\ srcA' = 2 /\ baseSingle' = 2 /\ pView' = 2
 /\ UNCHANGED <<q11Val,q11Tried,q12Val,q12Present,q11Present,admittedC,lastSent,orderedOk,
                exactRetired,coveredAll,baseP,pSuppressed>>

ToggleTo2 ==
 /\ profPhase = 2
 /\ profPhase' = 3
 /\ baseP' = IF Mutation = "staleInactiveProfile" /\ baseP # 0 THEN baseP ELSE baseSingle
 /\ UNCHANGED <<q11Val,q11Tried,q12Val,q12Present,q11Present,admittedC,lastSent,orderedOk,
                exactRetired,coveredAll,srcA,baseSingle,pView,pSuppressed>>

RevertToA ==
 /\ profPhase = 3
 /\ profPhase' = 4 /\ srcA' = 1
 /\ IF baseP = 1
    THEN /\ pView' = pView /\ pSuppressed' = TRUE
    ELSE /\ pView' = 1 /\ pSuppressed' = FALSE
 /\ UNCHANGED <<q11Val,q11Tried,q12Val,q12Present,q11Present,admittedC,lastSent,orderedOk,
                exactRetired,coveredAll,baseSingle,baseP>>

Step ==
 \/ PreEffectReset
 \/ AdmitC
 \/ SendHead
 \/ RetireExact
 \/ ToggleTo1
 \/ ObserveB
 \/ ToggleTo2
 \/ RevertToA
Spec == Init /\ [][Step]_v

OrderedDelivery == orderedOk
ExactSetNoFullCoverage == ~coveredAll
NoStaleProfile == ~pSuppressed /\ (profPhase = 4 => pView = srcA)
=======================================================================
