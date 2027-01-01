------------------- MODULE ZeroCdcV2OutboxDelivery -------------------
EXTENDS Naturals, FiniteSets
CONSTANT Mutation
\* Composed ZeroCDC v2 unified keyed outbox delivery model:
\* - Single delivery model across all sinks (no managed_route epoch/sequence gate).
\* - Separates PrepareBatch (local flight, transmitted = FALSE, NOT on wire)
\*   from TransmitFlight (puts packet on wire, transmitted = TRUE),
\*   BeforeEffectFail (only when ~transmitted) and MaybeAppliedFail (when transmitted).
\* - Distinct lifetime SpendLimit (2) vs per-pass PassDeleteCap (1) with genuine
\*   two-deletion workload (AdmitSecondDelete) in the same observation pass
\*   (waitAdmitGen = 1), plus RollPass proving pass rollover preserves admitGen.
\*   bypassPassDeleteCap genuinely disables only the passDeleted guard inside
\*   PrepareBatch while SpendLimit = 2 stays active.
\* - Checks OutboxOrdered, NoLostFlight, SpendBounded, NoRefundedPacketOnWire
\*   (keyed by batchGen), AppliedRemovalCharged (keyed by batchGen) and PassCapBounded.
\* - Non-vacuous RetryUncertain: DropWirePacket removes an unconfirmed wire packet
\*   and RetryUncertain flips retransmitPending FALSE and bumps flightAttempt.
\* - Strong symmetry-free temporal liveness OutboxDelivers.

SpendLimit == 2
PassDeleteCap == 1
PassGens == {1, 2}

VARIABLES bindingGen, nextBatchGen, nextOrd, passGen, secondDelLeft,
          waitPresent, waitOrd, waitVal, waitIsDel, waitBindGen, waitAdmitGen,
          flightPresent, flightOrd, flightVal, flightIsDel,
          flightBindGen, flightBatchGen, flightAdmitGen,
          flightTransmitted, flightUncertain, flightAttempt, retransmitPending,
          tentativeSpent, committedSpent, passDeleted, chargedPkts, refundedPkts, appliedDels,
          appliedBatches, sinkVal,
          wire, retiredBatches,
          preFailsLeft, ambFailsLeft, dropsLeft,
          lostFlight, spendViolation,
          targetVal

v == <<bindingGen, nextBatchGen, nextOrd, passGen, secondDelLeft,
       waitPresent, waitOrd, waitVal, waitIsDel, waitBindGen, waitAdmitGen,
       flightPresent, flightOrd, flightVal, flightIsDel,
       flightBindGen, flightBatchGen, flightAdmitGen,
       flightTransmitted, flightUncertain, flightAttempt, retransmitPending,
       tentativeSpent, committedSpent, passDeleted, chargedPkts, refundedPkts, appliedDels,
       appliedBatches, sinkVal,
       wire, retiredBatches,
       preFailsLeft, ambFailsLeft, dropsLeft,
       lostFlight, spendViolation, targetVal>>

Init ==
 /\ bindingGen = 1 /\ nextBatchGen = 1 /\ nextOrd = 1
 /\ passGen = 1 /\ secondDelLeft = 1
 /\ waitPresent = TRUE /\ waitOrd = 1 /\ waitVal = 1 /\ waitIsDel = TRUE
 /\ waitBindGen = 1 /\ waitAdmitGen = 1
 /\ flightPresent = FALSE /\ flightOrd = 0 /\ flightVal = 0 /\ flightIsDel = FALSE
 /\ flightBindGen = 0 /\ flightBatchGen = 0 /\ flightAdmitGen = 0
 /\ flightTransmitted = FALSE /\ flightUncertain = FALSE
 /\ flightAttempt = 0 /\ retransmitPending = FALSE
 /\ tentativeSpent = 0 /\ committedSpent = 0
 /\ passDeleted = [g \in PassGens |-> 0]
 /\ chargedPkts = {} /\ refundedPkts = {} /\ appliedDels = {}
 /\ appliedBatches = {} /\ sinkVal = 0
 /\ wire = {} /\ retiredBatches = {}
 /\ preFailsLeft = 1 /\ ambFailsLeft = 1 /\ dropsLeft = 1
 /\ lostFlight = FALSE /\ spendViolation = FALSE
 /\ targetVal = 1

\* Admit a newer live value (2) while an earlier value (1) is waiting or in flight.
AdmitNewer ==
 /\ targetVal = 1
 /\ nextOrd' = nextOrd + 1
 /\ waitPresent' = TRUE /\ waitOrd' = nextOrd + 1 /\ waitVal' = 2
 /\ waitIsDel' = FALSE /\ waitBindGen' = bindingGen /\ waitAdmitGen' = passGen
 /\ targetVal' = 2
 /\ UNCHANGED <<bindingGen, nextBatchGen, passGen, secondDelLeft,
                flightPresent, flightOrd, flightVal, flightIsDel,
                flightBindGen, flightBatchGen, flightAdmitGen,
                flightTransmitted, flightUncertain, flightAttempt, retransmitPending,
                tentativeSpent, committedSpent, passDeleted, chargedPkts, refundedPkts, appliedDels,
                appliedBatches, sinkVal, wire, retiredBatches,
                preFailsLeft, ambFailsLeft, dropsLeft,
                lostFlight, spendViolation>>

\* Admit a genuine second deletion obligation from the same observation pass (admitGen = 1).
AdmitSecondDelete ==
 /\ ~flightPresent /\ ~waitPresent
 /\ sinkVal = 1 /\ secondDelLeft > 0 /\ targetVal = 1
 /\ secondDelLeft' = 0
 /\ nextOrd' = nextOrd + 1
 /\ waitPresent' = TRUE /\ waitOrd' = nextOrd + 1 /\ waitVal' = 3
 /\ waitIsDel' = TRUE /\ waitBindGen' = bindingGen /\ waitAdmitGen' = 1
 /\ targetVal' = 3
 /\ UNCHANGED <<bindingGen, nextBatchGen, passGen,
                flightPresent, flightOrd, flightVal, flightIsDel,
                flightBindGen, flightBatchGen, flightAdmitGen,
                flightTransmitted, flightUncertain, flightAttempt, retransmitPending,
                tentativeSpent, committedSpent, passDeleted, chargedPkts, refundedPkts, appliedDels,
                appliedBatches, sinkVal, wire, retiredBatches,
                preFailsLeft, ambFailsLeft, dropsLeft,
                lostFlight, spendViolation>>

\* Advance observation pass generation without clearing prior pass delete counters.
RollPass ==
 /\ passGen = 1 /\ sinkVal = 1
 /\ passGen' = 2
 /\ UNCHANGED <<bindingGen, nextBatchGen, nextOrd, secondDelLeft,
                waitPresent, waitOrd, waitVal, waitIsDel, waitBindGen, waitAdmitGen,
                flightPresent, flightOrd, flightVal, flightIsDel,
                flightBindGen, flightBatchGen, flightAdmitGen,
                flightTransmitted, flightUncertain, flightAttempt, retransmitPending,
                tentativeSpent, committedSpent, passDeleted, chargedPkts, refundedPkts, appliedDels,
                appliedBatches, sinkVal, wire, retiredBatches,
                preFailsLeft, ambFailsLeft, dropsLeft,
                lostFlight, spendViolation, targetVal>>

\* Phase 1: Prepare flight locally (NOT on wire yet!).
\* Enforces both cumulative SpendLimit (2) and per-pass PassDeleteCap (1) BeforeEffect.
PrepareBatch ==
 /\ ~flightPresent /\ waitPresent
 /\ nextBatchGen <= 6
 /\ (waitIsDel =>
      (committedSpent + tentativeSpent < SpendLimit
       /\ (Mutation = "bypassPassDeleteCap"
           \/ passDeleted[waitAdmitGen] < PassDeleteCap)))
 /\ flightPresent' = TRUE
 /\ flightOrd' = waitOrd /\ flightVal' = waitVal /\ flightIsDel' = waitIsDel
 /\ flightBindGen' = waitBindGen /\ flightBatchGen' = nextBatchGen
 /\ flightAdmitGen' = waitAdmitGen
 /\ flightTransmitted' = FALSE /\ flightUncertain' = FALSE
 /\ flightAttempt' = 0 /\ retransmitPending' = FALSE
 /\ waitPresent' = FALSE
 /\ nextBatchGen' = nextBatchGen + 1
 /\ tentativeSpent' = IF waitIsDel THEN tentativeSpent + 1 ELSE tentativeSpent
 /\ passDeleted' =
      IF waitIsDel
      THEN [passDeleted EXCEPT ![waitAdmitGen] = @ + 1]
      ELSE passDeleted
 /\ chargedPkts' =
      IF waitIsDel /\ Mutation # "omitRemovalCharge"
      THEN chargedPkts \cup {nextBatchGen}
      ELSE chargedPkts
 /\ UNCHANGED <<bindingGen, nextOrd, passGen, secondDelLeft,
                waitOrd, waitVal, waitIsDel, waitBindGen, waitAdmitGen,
                committedSpent, refundedPkts, appliedDels,
                appliedBatches, sinkVal, wire, retiredBatches,
                preFailsLeft, ambFailsLeft, dropsLeft,
                lostFlight, spendViolation, targetVal>>

\* Phase 2: Transmit prepared flight onto wire.
TransmitFlight ==
 /\ flightPresent /\ ~flightTransmitted
 /\ LET pkt == [bg |-> flightBatchGen, val |-> flightVal, isDel |-> flightIsDel]
    IN
    /\ flightTransmitted' = TRUE
    /\ flightAttempt' = 1
    /\ wire' = wire \cup {pkt}
 /\ UNCHANGED <<bindingGen, nextBatchGen, nextOrd, passGen, secondDelLeft,
                waitPresent, waitOrd, waitVal, waitIsDel, waitBindGen, waitAdmitGen,
                flightPresent, flightOrd, flightVal, flightIsDel,
                flightBindGen, flightBatchGen, flightAdmitGen,
                flightUncertain, retransmitPending,
                tentativeSpent, committedSpent, passDeleted, chargedPkts, refundedPkts, appliedDels,
                appliedBatches, sinkVal, retiredBatches,
                preFailsLeft, ambFailsLeft, dropsLeft,
                lostFlight, spendViolation, targetVal>>

\* Network/wire drops an unconfirmed packet so RetryUncertain must actively retransmit it.
DropWirePacket(pkt) ==
 /\ dropsLeft > 0 /\ pkt \in wire
 /\ flightPresent /\ flightTransmitted /\ ~retransmitPending
 /\ pkt.bg = flightBatchGen
 /\ pkt.bg \notin appliedBatches
 /\ dropsLeft' = dropsLeft - 1
 /\ wire' = wire \ {pkt}
 /\ retransmitPending' = TRUE
 /\ UNCHANGED <<bindingGen, nextBatchGen, nextOrd, passGen, secondDelLeft,
                waitPresent, waitOrd, waitVal, waitIsDel, waitBindGen, waitAdmitGen,
                flightPresent, flightOrd, flightVal, flightIsDel,
                flightBindGen, flightBatchGen, flightAdmitGen,
                flightTransmitted, flightUncertain, flightAttempt,
                tentativeSpent, committedSpent, passDeleted, chargedPkts, refundedPkts, appliedDels,
                appliedBatches, sinkVal, retiredBatches,
                preFailsLeft, ambFailsLeft,
                lostFlight, spendViolation, targetVal>>

\* Idempotently apply a packet currently on the wire to the sink.
RemoteApply(pkt) ==
 /\ pkt \in wire
 /\ pkt.bg \notin appliedBatches
 /\ sinkVal' = pkt.val
 /\ appliedBatches' = appliedBatches \cup {pkt.bg}
 /\ appliedDels' = IF pkt.isDel THEN appliedDels \cup {pkt.bg} ELSE appliedDels
 /\ UNCHANGED <<bindingGen, nextBatchGen, nextOrd, passGen, secondDelLeft,
                waitPresent, waitOrd, waitVal, waitIsDel, waitBindGen, waitAdmitGen,
                flightPresent, flightOrd, flightVal, flightIsDel,
                flightBindGen, flightBatchGen, flightAdmitGen,
                flightTransmitted, flightUncertain, flightAttempt, retransmitPending,
                tentativeSpent, committedSpent, passDeleted, chargedPkts, refundedPkts,
                wire, retiredBatches,
                preFailsLeft, ambFailsLeft, dropsLeft,
                lostFlight, spendViolation, targetVal>>

\* Confirm receipt for the matching in-flight batch once applied remotely.
ConfirmFlight ==
 /\ flightPresent /\ flightTransmitted
 /\ flightBatchGen \in appliedBatches
 /\ flightPresent' = FALSE /\ flightTransmitted' = FALSE
 /\ flightUncertain' = FALSE /\ retransmitPending' = FALSE
 /\ wire' = {pkt \in wire : pkt.bg # flightBatchGen}
 /\ committedSpent' = IF flightIsDel /\ ~flightUncertain THEN committedSpent + 1 ELSE committedSpent
 /\ tentativeSpent' = IF flightIsDel /\ ~flightUncertain THEN tentativeSpent - 1 ELSE tentativeSpent
 /\ UNCHANGED <<bindingGen, nextBatchGen, nextOrd, passGen, secondDelLeft,
                waitPresent, waitOrd, waitVal, waitIsDel, waitBindGen, waitAdmitGen,
                flightOrd, flightVal, flightIsDel, flightBindGen, flightBatchGen, flightAdmitGen,
                flightAttempt, passDeleted, chargedPkts, refundedPkts, appliedDels,
                appliedBatches, sinkVal, retiredBatches,
                preFailsLeft, ambFailsLeft, dropsLeft,
                lostFlight, spendViolation, targetVal>>

\* Stale receipt from a previously retired worker arrives while a newer flight is active.
StaleWorkerReceipt(bg) ==
 /\ bg \in retiredBatches /\ flightPresent /\ bg # flightBatchGen
 /\ IF Mutation = "staleWorkerDeletesNewFlight"
    THEN /\ flightPresent' = FALSE /\ lostFlight' = TRUE
    ELSE UNCHANGED <<flightPresent, lostFlight>>
 /\ UNCHANGED <<bindingGen, nextBatchGen, nextOrd, passGen, secondDelLeft,
                waitPresent, waitOrd, waitVal, waitIsDel, waitBindGen, waitAdmitGen,
                flightOrd, flightVal, flightIsDel, flightBindGen, flightBatchGen, flightAdmitGen,
                flightTransmitted, flightUncertain, flightAttempt, retransmitPending,
                tentativeSpent, committedSpent, passDeleted, chargedPkts, refundedPkts, appliedDels,
                appliedBatches, sinkVal, wire, retiredBatches,
                preFailsLeft, ambFailsLeft, dropsLeft,
                spendViolation, targetVal>>

\* BeforeEffect failure: strictly before transmission (unless mutated).
BeforeEffectFail ==
 /\ preFailsLeft > 0 /\ flightPresent
 /\ ( (~flightTransmitted /\ ~flightUncertain)
      \/ (Mutation = "refundAfterTransmit" /\ flightTransmitted /\ ~flightUncertain)
      \/ (Mutation = "refundAfterUncertain" /\ flightUncertain) )
 /\ preFailsLeft' = preFailsLeft - 1
 /\ IF waitPresent /\ waitOrd > flightOrd
    THEN IF Mutation = "reverseOutboxOrder"
         THEN /\ waitOrd' = flightOrd /\ waitVal' = flightVal /\ waitIsDel' = flightIsDel
              /\ waitBindGen' = flightBindGen /\ waitAdmitGen' = flightAdmitGen
              /\ UNCHANGED waitPresent
         ELSE UNCHANGED <<waitPresent, waitOrd, waitVal, waitIsDel, waitBindGen, waitAdmitGen>>
    ELSE /\ waitPresent' = TRUE /\ waitOrd' = flightOrd /\ waitVal' = flightVal
         /\ waitIsDel' = flightIsDel /\ waitBindGen' = flightBindGen
         /\ waitAdmitGen' = flightAdmitGen
 /\ flightPresent' = FALSE /\ flightTransmitted' = FALSE /\ retransmitPending' = FALSE
 /\ IF flightIsDel
    THEN IF ~flightUncertain
         THEN /\ tentativeSpent' = tentativeSpent - 1
              /\ passDeleted' = [passDeleted EXCEPT ![flightAdmitGen] = IF @ > 0 THEN @ - 1 ELSE 0]
              /\ chargedPkts' = chargedPkts \ {flightBatchGen}
              /\ refundedPkts' = refundedPkts \cup {flightBatchGen}
              /\ UNCHANGED <<committedSpent, spendViolation>>
         ELSE /\ committedSpent' = IF committedSpent > 0 THEN committedSpent - 1 ELSE 0
              /\ chargedPkts' = chargedPkts \ {flightBatchGen}
              /\ refundedPkts' = refundedPkts \cup {flightBatchGen}
              /\ spendViolation' = TRUE /\ UNCHANGED <<tentativeSpent, passDeleted>>
    ELSE UNCHANGED <<tentativeSpent, committedSpent, passDeleted, chargedPkts, refundedPkts, spendViolation>>
 /\ retiredBatches' = retiredBatches \cup {flightBatchGen}
 /\ UNCHANGED <<bindingGen, nextBatchGen, nextOrd, passGen, secondDelLeft,
                flightOrd, flightVal, flightIsDel, flightBindGen, flightBatchGen, flightAdmitGen,
                flightUncertain, flightAttempt, appliedDels,
                appliedBatches, sinkVal, wire,
                ambFailsLeft, dropsLeft, lostFlight, targetVal>>

\* MaybeApplied failure (timeout/crash after transmission): freezes flight, commits spend.
MaybeAppliedFail ==
 /\ ambFailsLeft > 0 /\ flightPresent /\ flightTransmitted /\ ~flightUncertain
 /\ ambFailsLeft' = ambFailsLeft - 1
 /\ IF Mutation = "dropAmbiguousInFlight"
    THEN /\ flightPresent' = FALSE /\ flightTransmitted' = FALSE
         /\ flightUncertain' = FALSE /\ retransmitPending' = FALSE /\ lostFlight' = TRUE
         /\ UNCHANGED <<tentativeSpent, committedSpent>>
    ELSE /\ flightPresent' = TRUE /\ flightUncertain' = TRUE /\ retransmitPending' = TRUE
         /\ UNCHANGED <<flightTransmitted, lostFlight>>
         /\ committedSpent' = IF flightIsDel THEN committedSpent + 1 ELSE committedSpent
         /\ tentativeSpent' = IF flightIsDel THEN tentativeSpent - 1 ELSE tentativeSpent
 /\ UNCHANGED <<bindingGen, nextBatchGen, nextOrd, passGen, secondDelLeft,
                waitPresent, waitOrd, waitVal, waitIsDel, waitBindGen, waitAdmitGen,
                flightOrd, flightVal, flightIsDel, flightBindGen, flightBatchGen, flightAdmitGen,
                flightAttempt, passDeleted, chargedPkts, refundedPkts, appliedDels,
                appliedBatches, sinkVal, wire, retiredBatches,
                preFailsLeft, dropsLeft, spendViolation, targetVal>>

\* Non-vacuous retry of an immutable flight (transitions retransmitPending TRUE -> FALSE).
RetryUncertain ==
 /\ flightPresent /\ flightTransmitted /\ retransmitPending
 /\ Mutation # "dropRetryOnLoss"
 /\ LET pkt == [bg |-> flightBatchGen, val |-> flightVal, isDel |-> flightIsDel]
    IN
    /\ wire' = wire \cup {pkt}
    /\ retransmitPending' = FALSE
    /\ flightAttempt' = flightAttempt + 1
 /\ UNCHANGED <<bindingGen, nextBatchGen, nextOrd, passGen, secondDelLeft,
                waitPresent, waitOrd, waitVal, waitIsDel, waitBindGen, waitAdmitGen,
                flightPresent, flightOrd, flightVal, flightIsDel,
                flightBindGen, flightBatchGen, flightAdmitGen,
                flightTransmitted, flightUncertain,
                tentativeSpent, committedSpent, passDeleted, chargedPkts, refundedPkts, appliedDels,
                appliedBatches, sinkVal, retiredBatches,
                preFailsLeft, ambFailsLeft, dropsLeft,
                lostFlight, spendViolation, targetVal>>

ProgressStep ==
 \/ PrepareBatch
 \/ TransmitFlight
 \/ (\E pkt \in wire : RemoteApply(pkt))
 \/ ConfirmFlight
 \/ RetryUncertain

Step ==
 \/ AdmitNewer
 \/ AdmitSecondDelete
 \/ RollPass
 \/ (\E pkt \in wire : DropWirePacket(pkt))
 \/ BeforeEffectFail
 \/ MaybeAppliedFail
 \/ (\E bg \in retiredBatches : StaleWorkerReceipt(bg))
 \/ ProgressStep

DeliverCurrentFlight ==
 \E pkt \in wire :
   flightPresent /\ flightTransmitted
   /\ pkt.bg = flightBatchGen /\ pkt.val = flightVal
   /\ RemoteApply(pkt)

Fairness ==
 /\ WF_v(PrepareBatch)
 /\ WF_v(TransmitFlight)
 /\ WF_v(ConfirmFlight)
 /\ WF_v(RetryUncertain)
 /\ WF_v(DeliverCurrentFlight)

Spec == Init /\ [][Step]_v /\ Fairness

OutboxOrdered ==
 /\ ~(waitPresent /\ flightPresent /\ waitOrd < flightOrd)
 /\ (waitPresent => waitOrd >= nextOrd)
NoLostFlight == ~lostFlight
SpendBounded == ~spendViolation /\ (committedSpent + tentativeSpent <= SpendLimit)
NoRefundedPacketOnWire ==
 \A pkt \in wire : pkt.bg \notin refundedPkts
AppliedRemovalCharged ==
 \A bg \in appliedDels : bg \in chargedPkts
PassCapBounded == \A g \in PassGens : passDeleted[g] <= PassDeleteCap
PassHeldAtCap ==
 waitPresent /\ waitIsDel /\ passDeleted[waitAdmitGen] >= PassDeleteCap
 /\ ~flightPresent
OutboxDelivers ==
 <>[]( (sinkVal = targetVal /\ ~flightPresent /\ ~waitPresent)
       \/ PassHeldAtCap )
=======================================================================
