------------------- MODULE ZeroCdcReadOnlyProfiles -------------------
EXTENDS Naturals
CONSTANT Mutation
\* Two projection profiles on one table: narrow projects {a} and wide
\* projects {a,b}. Also check Storage::Image retained-row forwarding:
\* allowed only post-enrollment for ordinary catch-up when the route's
\* per-profile change stamp exceeds its last admitted observation, never
\* for Refresh, Seed, or churn strictly outside the route's projection.
Routes == {"narrow","wide"}
VARIABLES srcA, srcB, seq, baseA, baseAB, cacheA, cacheB, cacheSeq,
          narrowChangedSeq, wideChangedSeq,
          enrolled, admittedSeq, narrowView, wideView, spuriousNarrow,
          forwarded, fwdEnrolled, fwdPurpose, fwdObsSeq, fwdPrevSeq
v == <<srcA,srcB,seq,baseA,baseAB,cacheA,cacheB,cacheSeq,
       narrowChangedSeq,wideChangedSeq,
       enrolled,admittedSeq,narrowView,wideView,spuriousNarrow,
       forwarded,fwdEnrolled,fwdPurpose,fwdObsSeq,fwdPrevSeq>>
Init ==
 /\ srcA = 1 /\ srcB = 1 /\ seq = 1
 /\ baseA = 1 /\ baseAB = <<1,1>>
 /\ cacheA = 1 /\ cacheB = 1 /\ cacheSeq = 1
 /\ narrowChangedSeq = 1 /\ wideChangedSeq = 1
 /\ \E narrowSeeded \in BOOLEAN :
      /\ enrolled = [r \in Routes |-> IF r = "wide" THEN TRUE ELSE narrowSeeded]
      /\ admittedSeq = [r \in Routes |-> IF r = "wide" \/ narrowSeeded THEN 1 ELSE 0]
      /\ narrowView = IF narrowSeeded THEN 1 ELSE 0
 /\ wideView = <<1,1>> /\ spuriousNarrow = FALSE
 /\ forwarded = FALSE /\ fwdEnrolled = TRUE /\ fwdPurpose = "catchup"
 /\ fwdObsSeq = 1 /\ fwdPrevSeq = 0

EffSeq(r) ==
 IF Mutation = "catchupUnionSeq" THEN cacheSeq
 ELSE IF r = "narrow" THEN narrowChangedSeq ELSE wideChangedSeq

\* Non-projected column b changes while column a stays 1.
ChurnB ==
 /\ seq < 3 /\ srcB = 1
 /\ LET nextSeq == seq + 1
        nextB == 2
        narrowChanged == IF Mutation = "wrongProfile"
                         THEN <<srcA, nextB>> # baseAB
                         ELSE srcA # baseA
        wideChanged == IF Mutation = "wrongProfile"
                       THEN srcA # baseA
                       ELSE <<srcA, nextB>> # baseAB
    IN /\ srcB' = nextB /\ seq' = nextSeq
       /\ baseA' = srcA /\ baseAB' = <<srcA, nextB>>
       /\ cacheA' = srcA /\ cacheB' = nextB /\ cacheSeq' = nextSeq
       /\ narrowChangedSeq' = IF narrowChanged THEN nextSeq ELSE narrowChangedSeq
       /\ wideChangedSeq' = IF wideChanged THEN nextSeq ELSE wideChangedSeq
       /\ narrowView' = IF enrolled["narrow"] /\ narrowChanged THEN srcA ELSE narrowView
       /\ wideView' = IF enrolled["wide"] /\ wideChanged THEN <<srcA, nextB>> ELSE wideView
       /\ admittedSeq' = [r \in Routes |->
            IF r = "narrow" /\ enrolled["narrow"] /\ narrowChanged THEN nextSeq
            ELSE IF r = "wide" /\ enrolled["wide"] /\ wideChanged THEN nextSeq
            ELSE admittedSeq[r]]
       /\ spuriousNarrow' = (spuriousNarrow \/ (enrolled["narrow"] /\ narrowChanged))
 /\ UNCHANGED <<srcA,enrolled,forwarded,fwdEnrolled,fwdPurpose,fwdObsSeq,fwdPrevSeq>>

\* Projected column a changes, and wide may lag behind cacheSeq for catch-up.
ChurnA ==
 /\ seq < 3 /\ srcA = 1
 /\ \E wideBusy \in BOOLEAN :
      LET nextSeq == seq + 1
          nextA == 2
      IN /\ srcA' = nextA /\ seq' = nextSeq
         /\ baseA' = nextA /\ baseAB' = <<nextA, srcB>>
         /\ cacheA' = nextA /\ cacheB' = srcB /\ cacheSeq' = nextSeq
         /\ narrowChangedSeq' = nextSeq
         /\ wideChangedSeq' = nextSeq
         /\ narrowView' = IF enrolled["narrow"] THEN nextA ELSE narrowView
         /\ wideView' = IF enrolled["wide"] /\ ~wideBusy THEN <<nextA, srcB>> ELSE wideView
         /\ admittedSeq' = [r \in Routes |->
              IF r = "narrow" /\ enrolled["narrow"] THEN nextSeq
              ELSE IF r = "wide" /\ enrolled["wide"] /\ ~wideBusy THEN nextSeq
              ELSE admittedSeq[r]]
 /\ UNCHANGED <<srcB,enrolled,spuriousNarrow,forwarded,fwdEnrolled,fwdPurpose,fwdObsSeq,fwdPrevSeq>>

\* Authoritative post-enrollment primary scan seeds an unenrolled route.
AuthoritativeSeed ==
 /\ ~enrolled["narrow"] /\ seq < 4
 /\ LET nextSeq == seq + 1
    IN /\ seq' = nextSeq
       /\ cacheA' = srcA /\ cacheB' = srcB /\ cacheSeq' = nextSeq
       /\ baseA' = srcA /\ baseAB' = <<srcA, srcB>>
       /\ enrolled' = [enrolled EXCEPT !["narrow"] = TRUE]
       /\ admittedSeq' = [admittedSeq EXCEPT !["narrow"] = nextSeq]
       /\ narrowView' = srcA
 /\ UNCHANGED <<srcA,srcB,narrowChangedSeq,wideChangedSeq,wideView,spuriousNarrow,forwarded,fwdEnrolled,fwdPurpose,fwdObsSeq,fwdPrevSeq>>

\* Local Storage::Image forward from retained cache without a primary read.
CanForward(r, purpose) ==
 /\ IF enrolled[r] THEN TRUE ELSE Mutation = "forwardSeed"
 /\ CASE purpose = "catchup" ->
           EffSeq(r) > admittedSeq[r] \/ (Mutation = "forwardStale" /\ EffSeq(r) = admittedSeq[r])
      [] purpose = "refresh" -> Mutation = "forwardStale"
      [] OTHER -> Mutation = "forwardSeed" /\ ~enrolled[r]

Forward(r, purpose) ==
 /\ ~forwarded
 /\ CanForward(r, purpose)
 /\ forwarded' = TRUE
 /\ fwdEnrolled' = enrolled[r]
 /\ fwdPurpose' = purpose
 /\ fwdObsSeq' = EffSeq(r)
 /\ fwdPrevSeq' = admittedSeq[r]
 /\ enrolled' = [enrolled EXCEPT ![r] = TRUE]
 /\ admittedSeq' = [admittedSeq EXCEPT ![r] =
      IF EffSeq(r) > admittedSeq[r] THEN EffSeq(r) ELSE admittedSeq[r]]
 /\ narrowView' = IF r = "narrow" THEN cacheA ELSE narrowView
 /\ wideView' = IF r = "wide" THEN <<cacheA, cacheB>> ELSE wideView
 /\ spuriousNarrow' = (spuriousNarrow \/
      (r = "narrow" /\ purpose = "catchup" /\ enrolled["narrow"]
       /\ narrowChangedSeq < cacheSeq
       /\ narrowChangedSeq <= admittedSeq["narrow"]
       /\ EffSeq("narrow") > admittedSeq["narrow"]))
 /\ UNCHANGED <<srcA,srcB,seq,baseA,baseAB,cacheA,cacheB,cacheSeq,narrowChangedSeq,wideChangedSeq>>

Step ==
 \/ ChurnB
 \/ ChurnA
 \/ AuthoritativeSeed
 \/ (\E r \in Routes, p \in {"catchup","refresh","seed"} : Forward(r, p))
Spec == Init /\ [][Step]_v

ProfileSound ==
 /\ ~spuriousNarrow
 /\ (enrolled["narrow"] /\ admittedSeq["narrow"] = seq => narrowView = srcA)
 /\ (enrolled["wide"] /\ admittedSeq["wide"] = seq => wideView = <<srcA, srcB>>)

ForwardFresh ==
 ~forwarded \/ (fwdEnrolled /\ fwdPurpose = "catchup" /\ fwdObsSeq > fwdPrevSeq)
=======================================================================
