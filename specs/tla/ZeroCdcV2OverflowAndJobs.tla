------------------- MODULE ZeroCdcV2OverflowAndJobs -------------------
EXTENDS Integers, Sequences, FiniteSets
CONSTANT Mutation
\* Composed ZeroCDC v2 bounded outbox + 4-stage Refresh jobs + coalescing drain_ord + idempotent submit:
\* - Three keys K = {1, 2, 3}, WaitCap = 2 (enables mixed 2-key delivery batches),
\*   ScanAdmitCap = 1 (forces backpressure / multi-chunk scanning on exact_keys).
\* - Exact-key request starts unsorted <<3, 1, 2>>: clean JobStartScan canonicalizes
\*   to <<1, 2, 3>> before persistence and backpressure resumption (C7).
\* - Compare-before-write Refresh: actualSink starts [1 |-> 1, 2 |-> 0, 3 |-> 0]
\*   and an unprotected pre-job stale write waits on key 1 (ord = 0). StartCBWProbe
\*   snapshots route issued (modeled via probeStale) before Target::lookup. Clean
\*   ScanSkipCleanCBW skips enqueueing k only when ~probeStale, probeSink = 1 AND
\*   ~waitPresent[k], marking base[k] = -1 (dirty) if base[k] # 1.
\*   Mutations cbwSkipDirtySink, cbwSkipWhileWaiting and cbwSyncViolation violate
\*   CertifiedMeansDelivered.
\* - PreserveCancel cancels a protected waiting row and re-evaluates drained job
\*   completion in the same atomic step via evalNeeded (H8).
\* - DeliverBatchDispute delivers two waiting keys in one batch with only the second
\*   key disputed, attributing per-item using (ord, drainOrd) rather than whole-batch
\*   [minDrainOrd, maxOrd] (H9).
\* - SubmitSameIdAttaches and SubmitConflictIdRejected model single-step idempotent
\*   refresh --id <ID> create-or-attach (JobScopeImmutable).
\* - Weak-fairness temporal liveness JobEventuallyCompletes (ordinary writes
\*   outside starveJobWithOrdinary are bounded by nextOrd <= 4).

Keys == {1, 2, 3}
KnownReqIds == {"job-1"}
SubmitReqId == "job-1"
OriginalScope == "scope-A"
ConflictScope == "scope-B"

VARIABLES nextOrd, jobStage, jobStartOrd, jobDrainUntil,
          remExact, admittedKeys, deliveredFresh, excludedKeys,
          cbwSkipped, actualSink, base,
          probeKey, probeSink, probeStale,
          jobDisputed, jobExcluded, hadJobDispute, hadTrailingDispute,
          evalNeeded, cancelsLeft,
          waitPresent, waitOrd, waitDrainOrd, waitProt,
          jobScopes, jobCount

v == <<nextOrd, jobStage, jobStartOrd, jobDrainUntil,
       remExact, admittedKeys, deliveredFresh, excludedKeys,
       cbwSkipped, actualSink, base, probeKey, probeSink, probeStale,
       jobDisputed, jobExcluded, hadJobDispute, hadTrailingDispute,
       evalNeeded, cancelsLeft,
       waitPresent, waitOrd, waitDrainOrd, waitProt, jobScopes, jobCount>>

WaitCount == Cardinality({k \in Keys : waitPresent[k]})
Min(a, b) == IF a <= b THEN a ELSE b
Max(a, b) == IF a >= b THEN a ELSE b

Contains(seq, x) == \E i \in 1..Len(seq) : seq[i] = x
MinElem(seq) == CHOOSE x \in Keys : Contains(seq, x) /\ \A y \in Keys : Contains(seq, y) => x <= y
RemoveElem(seq, x) == SelectSeq(seq, LAMBDA e : e # x)
IndexOf(seq, x) == CHOOSE i \in 1..Len(seq) : seq[i] = x

RECURSIVE SortSeq(_)
SortSeq(seq) ==
  IF Len(seq) = 0 THEN <<>>
  ELSE LET m == MinElem(seq) IN <<m>> \o SortSeq(RemoveElem(seq, m))

Init ==
 /\ nextOrd = 1
 /\ jobStage = "Pending"
 /\ jobStartOrd = 0 /\ jobDrainUntil = 0
 /\ remExact = <<3, 1, 2>>
 /\ admittedKeys = {} /\ deliveredFresh = {} /\ excludedKeys = {}
 /\ cbwSkipped = {}
 /\ actualSink = [k \in Keys |-> IF k = 1 THEN 1 ELSE 0]
 /\ base = [k \in Keys |-> 0]
 /\ probeKey = 0 /\ probeSink = 0 /\ probeStale = FALSE
 /\ jobDisputed = FALSE /\ jobExcluded = FALSE
 /\ hadJobDispute = FALSE /\ hadTrailingDispute = FALSE
 /\ evalNeeded = FALSE /\ cancelsLeft = 1
 /\ waitPresent = [k \in Keys |-> k = 1]
 /\ waitOrd = [k \in Keys |-> 0]
 /\ waitDrainOrd = [k \in Keys |-> 0]
 /\ waitProt = [k \in Keys |-> FALSE]
 /\ jobScopes = [id \in KnownReqIds |-> OriginalScope]
 /\ jobCount = 1

\* Start scanning the durable Refresh job; clean model canonicalizes exact_keys.
JobStartScan ==
 /\ jobStage = "Pending"
 /\ jobStage' = "Scanning"
 /\ jobStartOrd' = nextOrd
 /\ remExact' = IF Mutation = "unsortedExactResume" THEN remExact ELSE SortSeq(remExact)
 /\ UNCHANGED <<nextOrd, jobDrainUntil, admittedKeys, deliveredFresh, excludedKeys,
                cbwSkipped, actualSink, base, probeKey, probeSink, probeStale,
                jobDisputed, jobExcluded, hadJobDispute, hadTrailingDispute,
                evalNeeded, cancelsLeft,
                waitPresent, waitOrd, waitDrainOrd, waitProt, jobScopes, jobCount>>

\* Snapshot route issued before Target::lookup during compare-before-write Refresh (H3).
StartCBWProbe ==
 /\ jobStage = "Scanning" /\ Len(remExact) > 0 /\ probeKey = 0
 /\ LET k1 == SortSeq(remExact)[1] IN
    /\ actualSink[k1] = 1 \/ Mutation = "cbwSkipDirtySink"
    /\ probeKey' = k1
    /\ probeSink' = actualSink[k1]
    /\ probeStale' = FALSE
 /\ UNCHANGED <<nextOrd, jobStage, jobStartOrd, jobDrainUntil, remExact, admittedKeys,
                deliveredFresh, excludedKeys, cbwSkipped, actualSink, base,
                jobDisputed, jobExcluded, hadJobDispute, hadTrailingDispute,
                evalNeeded, cancelsLeft,
                waitPresent, waitOrd, waitDrainOrd, waitProt, jobScopes, jobCount>>

\* Compare-before-write Refresh skip: skips enqueueing the next sorted key k1 when
\* the issued snapshot is still current (~probeStale), probeSink = 1 and no waiting
\* row exists for k1, marking base[k1] = -1 (dirty) whenever base[k1] # 1.
ScanSkipCleanCBW ==
 /\ jobStage = "Scanning" /\ Len(remExact) > 0
 /\ LET sorted == SortSeq(remExact)
        k1 == sorted[1]
        sinkOk == (probeSink = 1) \/ (Mutation = "cbwSkipDirtySink")
        syncOk == (~probeStale) \/ (Mutation = "cbwSyncViolation")
        waitOk == (~waitPresent[k1]) \/ (Mutation = "cbwSkipWhileWaiting")
    IN
    /\ probeKey = k1 /\ sinkOk /\ syncOk /\ waitOk
    /\ cbwSkipped' = cbwSkipped \cup {k1}
    /\ base' = [base EXCEPT ![k1] = IF base[k1] = 1 THEN 1 ELSE -1]
    /\ remExact' = IF Len(sorted) = 1 THEN <<>> ELSE SubSeq(sorted, 2, Len(sorted))
    /\ probeKey' = 0 /\ probeSink' = 0 /\ probeStale' = FALSE
 /\ UNCHANGED <<nextOrd, jobStage, jobStartOrd, jobDrainUntil, admittedKeys,
                deliveredFresh, excludedKeys, actualSink,
                jobDisputed, jobExcluded, hadJobDispute, hadTrailingDispute,
                evalNeeded, cancelsLeft,
                waitPresent, waitOrd, waitDrainOrd, waitProt, jobScopes, jobCount>>

\* Scan chunk in sorted key order with chunk admission cap = 1 (forces backpressure spill).
JobScanChunk ==
 /\ jobStage = "Scanning" /\ Len(remExact) > 0
 /\ LET sorted == SortSeq(remExact)
        k1 == sorted[1]
    IN
    IF Len(sorted) = 1
    THEN IF WaitCount < 2 \/ waitPresent[k1]
         THEN /\ waitPresent' = [waitPresent EXCEPT ![k1] = TRUE]
              /\ waitOrd' = [waitOrd EXCEPT ![k1] = nextOrd]
              /\ waitDrainOrd' = [waitDrainOrd EXCEPT ![k1] =
                   IF waitPresent[k1] /\ waitProt[k1] THEN Min(waitDrainOrd[k1], nextOrd) ELSE nextOrd]
              /\ waitProt' = [waitProt EXCEPT ![k1] = TRUE]
              /\ remExact' = <<>>
              /\ admittedKeys' = admittedKeys \cup {k1}
              /\ jobDrainUntil' = Max(jobDrainUntil, nextOrd)
              /\ nextOrd' = nextOrd + 1
         ELSE IF Mutation = "skipSpilledKeyOnRefresh"
              THEN /\ remExact' = <<>>
                   /\ UNCHANGED <<nextOrd, jobDrainUntil, admittedKeys, waitPresent, waitOrd, waitDrainOrd, waitProt>>
              ELSE /\ FALSE
    ELSE LET k2 == sorted[2] IN
         IF WaitCount < 2 \/ waitPresent[k1]
         THEN /\ waitPresent' = [waitPresent EXCEPT ![k1] = TRUE]
              /\ waitOrd' = [waitOrd EXCEPT ![k1] = nextOrd]
              /\ waitDrainOrd' = [waitDrainOrd EXCEPT ![k1] =
                   IF waitPresent[k1] /\ waitProt[k1] THEN Min(waitDrainOrd[k1], nextOrd) ELSE nextOrd]
              /\ waitProt' = [waitProt EXCEPT ![k1] = TRUE]
              /\ admittedKeys' = admittedKeys \cup {k1}
              /\ jobDrainUntil' = Max(jobDrainUntil, nextOrd)
              /\ nextOrd' = nextOrd + 1
              /\ remExact' =
                   IF Mutation = "unsortedExactResume"
                   THEN SubSeq(remExact, IndexOf(remExact, k2), Len(remExact))
                   ELSE SubSeq(sorted, 2, Len(sorted))
         ELSE IF Mutation = "skipSpilledKeyOnRefresh"
              THEN /\ remExact' = SubSeq(sorted, 2, Len(sorted))
                   /\ UNCHANGED <<nextOrd, jobDrainUntil, admittedKeys, waitPresent, waitOrd, waitDrainOrd, waitProt>>
              ELSE /\ FALSE
 /\ probeKey' = 0 /\ probeSink' = 0 /\ probeStale' = FALSE
 /\ UNCHANGED <<jobStage, jobStartOrd, deliveredFresh, excludedKeys,
                cbwSkipped, actualSink, base,
                jobDisputed, jobExcluded, hadJobDispute, hadTrailingDispute,
                evalNeeded, cancelsLeft, jobScopes, jobCount>>

\* Transition Scanning -> AwaitingDelivery once remExact is empty.
JobFinishScan ==
 /\ jobStage = "Scanning" /\ Len(remExact) = 0
 /\ jobStage' = "AwaitingDelivery"
 /\ evalNeeded' = \A k \in Keys : ~(waitPresent[k] /\ waitDrainOrd[k] <= jobDrainUntil)
 /\ UNCHANGED <<nextOrd, jobStartOrd, jobDrainUntil, remExact, admittedKeys,
                deliveredFresh, excludedKeys, cbwSkipped, actualSink, base,
                probeKey, probeSink, probeStale,
                jobDisputed, jobExcluded, hadJobDispute, hadTrailingDispute,
                cancelsLeft, waitPresent, waitOrd, waitDrainOrd, waitProt, jobScopes, jobCount>>

\* Ordinary Follow coalesces on waiting key k, or appends a trailing ordinary write behind drainUntil.
OrdinaryWrite(k) ==
 /\ nextOrd <= 4
 /\ IF waitPresent[k]
    THEN /\ waitOrd' = [waitOrd EXCEPT ![k] = nextOrd]
         /\ waitDrainOrd' = [waitDrainOrd EXCEPT ![k] =
              IF waitProt[k] /\ Mutation # "bumpProtectedDrainOrd"
              THEN Min(waitDrainOrd[k], nextOrd)
              ELSE nextOrd]
         /\ nextOrd' = nextOrd + 1
         /\ UNCHANGED <<waitPresent, waitProt, jobDrainUntil>>
    ELSE /\ jobStage = "AwaitingDelivery" /\ WaitCount < 2
         /\ waitPresent' = [waitPresent EXCEPT ![k] = TRUE]
         /\ waitOrd' = [waitOrd EXCEPT ![k] = nextOrd]
         /\ waitDrainOrd' = [waitDrainOrd EXCEPT ![k] = nextOrd]
         /\ waitProt' = [waitProt EXCEPT ![k] = FALSE]
         /\ jobDrainUntil' = IF Mutation = "starveJobWithOrdinary" THEN nextOrd ELSE jobDrainUntil
         /\ nextOrd' = nextOrd + 1
 /\ probeStale' = (probeKey # 0)
 /\ UNCHANGED <<jobStage, jobStartOrd, remExact, admittedKeys,
                deliveredFresh, excludedKeys, cbwSkipped, actualSink, base,
                probeKey, probeSink,
                jobDisputed, jobExcluded, hadJobDispute, hadTrailingDispute,
                evalNeeded, cancelsLeft, jobScopes, jobCount>>

\* Confirmed preserve absence cancels a protected waiting row and (cleanly) evaluates completion (H8).
PreserveCancel(k) ==
 /\ cancelsLeft > 0 /\ waitPresent[k] /\ waitProt[k]
 /\ jobStage \in {"Scanning", "AwaitingDelivery"}
 /\ cancelsLeft' = cancelsLeft - 1
 /\ LET nextWaitP == [waitPresent EXCEPT ![k] = FALSE]
        nextWaitD == [waitDrainOrd EXCEPT ![k] = 0]
        drained == jobStage = "AwaitingDelivery"
                   /\ \A j \in Keys : ~(nextWaitP[j] /\ nextWaitD[j] <= jobDrainUntil)
    IN
    /\ waitPresent' = nextWaitP
    /\ waitOrd' = [waitOrd EXCEPT ![k] = 0]
    /\ waitDrainOrd' = nextWaitD
    /\ waitProt' = [waitProt EXCEPT ![k] = FALSE]
    /\ excludedKeys' = excludedKeys \cup {k}
    /\ jobExcluded' = TRUE
    /\ evalNeeded' = IF Mutation = "cancelWithoutEvaluate" THEN evalNeeded ELSE (evalNeeded \/ drained)
 /\ probeStale' = (probeKey # 0)
 /\ UNCHANGED <<nextOrd, jobStage, jobStartOrd, jobDrainUntil, remExact, admittedKeys,
                deliveredFresh, cbwSkipped, actualSink, base,
                probeKey, probeSink,
                jobDisputed, hadJobDispute, hadTrailingDispute, jobScopes, jobCount>>

\* Deliver a single waiting key k cleanly. Pre-job stale writes (ord = 0) set actualSink[k] = 0;
\* fresh post-start writes set actualSink[k] = 1.
DeliverConfirm(k) ==
 /\ waitPresent[k]
 /\ LET isFresh == jobStage \in {"Scanning", "AwaitingDelivery"} /\ waitOrd[k] >= jobStartOrd
        nextWaitP == [waitPresent EXCEPT ![k] = FALSE]
        nextWaitD == [waitDrainOrd EXCEPT ![k] = 0]
        drained == jobStage = "AwaitingDelivery"
                   /\ \A j \in Keys : ~(nextWaitP[j] /\ nextWaitD[j] <= jobDrainUntil)
    IN
    /\ waitPresent' = nextWaitP
    /\ waitOrd' = [waitOrd EXCEPT ![k] = 0]
    /\ waitDrainOrd' = nextWaitD
    /\ waitProt' = [waitProt EXCEPT ![k] = FALSE]
    /\ deliveredFresh' = IF isFresh THEN deliveredFresh \cup {k} ELSE deliveredFresh
    /\ actualSink' = [actualSink EXCEPT ![k] = IF waitOrd[k] = 0 THEN 0 ELSE 1]
    /\ evalNeeded' = drained
 /\ probeStale' = (probeKey # 0)
 /\ UNCHANGED <<nextOrd, jobStage, jobStartOrd, jobDrainUntil, remExact, admittedKeys,
                excludedKeys, cbwSkipped, base, probeKey, probeSink,
                jobDisputed, jobExcluded, hadJobDispute, hadTrailingDispute,
                cancelsLeft, jobScopes, jobCount>>

\* Deliver a single waiting key k and receive a shared readback dispute.
DeliverDispute(k) ==
 /\ waitPresent[k]
 /\ LET inJob ==
          jobStage \in {"Scanning", "AwaitingDelivery"}
          /\ waitOrd[k] >= jobStartOrd
          /\ (jobStage = "Scanning" \/ waitDrainOrd[k] <= jobDrainUntil)
        isTrailing ==
          jobStage = "AwaitingDelivery" /\ waitDrainOrd[k] > jobDrainUntil
        chargeJob ==
          IF Mutation = "dropScanningDispute"
          THEN jobStage = "AwaitingDelivery" /\ waitDrainOrd[k] <= jobDrainUntil
          ELSE IF Mutation = "taintFromTrailingDispute"
               THEN jobStage \in {"Scanning", "AwaitingDelivery"}
               ELSE inJob
        nextWaitP == [waitPresent EXCEPT ![k] = FALSE]
        nextWaitD == [waitDrainOrd EXCEPT ![k] = 0]
        drained == jobStage = "AwaitingDelivery"
                   /\ \A j \in Keys : ~(nextWaitP[j] /\ nextWaitD[j] <= jobDrainUntil)
    IN
    /\ waitPresent' = nextWaitP
    /\ waitOrd' = [waitOrd EXCEPT ![k] = 0]
    /\ waitDrainOrd' = nextWaitD
    /\ waitProt' = [waitProt EXCEPT ![k] = FALSE]
    /\ jobDisputed' = (jobDisputed \/ chargeJob)
    /\ hadJobDispute' = (hadJobDispute \/ inJob)
    /\ hadTrailingDispute' = (hadTrailingDispute \/ isTrailing)
    /\ evalNeeded' = drained
 /\ probeStale' = (probeKey # 0)
 /\ UNCHANGED <<nextOrd, jobStage, jobStartOrd, jobDrainUntil, remExact, admittedKeys,
                deliveredFresh, excludedKeys, cbwSkipped, actualSink, base,
                probeKey, probeSink,
                jobExcluded, cancelsLeft, jobScopes, jobCount>>

\* Mixed 2-key batch delivery where kOk succeeds and kBad is disputed (H9).
DeliverBatchDispute(kOk, kBad) ==
 /\ kOk # kBad /\ waitPresent[kOk] /\ waitPresent[kBad]
 /\ LET okFresh == jobStage \in {"Scanning", "AwaitingDelivery"} /\ waitOrd[kOk] >= jobStartOrd
        badInJob ==
          jobStage \in {"Scanning", "AwaitingDelivery"}
          /\ waitOrd[kBad] >= jobStartOrd
          /\ (jobStage = "Scanning" \/ waitDrainOrd[kBad] <= jobDrainUntil)
        badTrailing ==
          jobStage = "AwaitingDelivery" /\ waitDrainOrd[kBad] > jobDrainUntil
        minDrain == Min(waitDrainOrd[kOk], waitDrainOrd[kBad])
        maxOrd == Max(waitOrd[kOk], waitOrd[kBad])
        batchCovers ==
          jobStage \in {"Scanning", "AwaitingDelivery"}
          /\ maxOrd >= jobStartOrd
          /\ (jobStage = "Scanning" \/ minDrain <= jobDrainUntil)
        chargeJob ==
          IF Mutation = "batchWideDisputeTaint"
          THEN batchCovers
          ELSE IF Mutation = "dropScanningDispute"
               THEN jobStage = "AwaitingDelivery" /\ waitDrainOrd[kBad] <= jobDrainUntil
               ELSE IF Mutation = "taintFromTrailingDispute"
                    THEN jobStage \in {"Scanning", "AwaitingDelivery"}
                    ELSE badInJob
        nextWaitP == [waitPresent EXCEPT ![kOk] = FALSE, ![kBad] = FALSE]
        nextWaitD == [waitDrainOrd EXCEPT ![kOk] = 0, ![kBad] = 0]
        drained == jobStage = "AwaitingDelivery"
                   /\ \A j \in Keys : ~(nextWaitP[j] /\ nextWaitD[j] <= jobDrainUntil)
    IN
    /\ waitPresent' = nextWaitP
    /\ waitOrd' = [waitOrd EXCEPT ![kOk] = 0, ![kBad] = 0]
    /\ waitDrainOrd' = nextWaitD
    /\ waitProt' = [waitProt EXCEPT ![kOk] = FALSE, ![kBad] = FALSE]
    /\ deliveredFresh' = IF okFresh THEN deliveredFresh \cup {kOk} ELSE deliveredFresh
    /\ actualSink' = [actualSink EXCEPT ![kOk] = IF waitOrd[kOk] = 0 THEN 0 ELSE 1]
    /\ jobDisputed' = (jobDisputed \/ chargeJob)
    /\ hadJobDispute' = (hadJobDispute \/ badInJob)
    /\ hadTrailingDispute' = (hadTrailingDispute \/ badTrailing)
    /\ evalNeeded' = drained
 /\ probeStale' = (probeKey # 0)
 /\ UNCHANGED <<nextOrd, jobStage, jobStartOrd, jobDrainUntil, remExact, admittedKeys,
                excludedKeys, cbwSkipped, base, probeKey, probeSink,
                jobExcluded, cancelsLeft, jobScopes, jobCount>>

\* Event-driven completion evaluation: triggered only when evalNeeded = TRUE.
JobComplete ==
 /\ jobStage = "AwaitingDelivery" /\ evalNeeded
 /\ \A k \in Keys : ~(waitPresent[k] /\ waitDrainOrd[k] <= jobDrainUntil)
 /\ jobStage' = "Complete"
 /\ evalNeeded' = FALSE
 /\ UNCHANGED <<nextOrd, jobStartOrd, jobDrainUntil, remExact, admittedKeys,
                deliveredFresh, excludedKeys, cbwSkipped, actualSink, base,
                probeKey, probeSink, probeStale,
                jobDisputed, jobExcluded, hadJobDispute, hadTrailingDispute,
                cancelsLeft, waitPresent, waitOrd, waitDrainOrd, waitProt, jobScopes, jobCount>>

\* Single-step idempotent refresh --id <ID> create-or-attach:
\* matching (table, routes, scope) attaches without duplicating work.
SubmitSameIdAttaches ==
 /\ SubmitReqId \in DOMAIN jobScopes
 /\ jobScopes[SubmitReqId] = OriginalScope
 /\ UNCHANGED v

\* Conflicting parameters on an existing <ID> are rejected without mutating the job.
SubmitConflictIdRejected ==
 /\ SubmitReqId \in DOMAIN jobScopes
 /\ jobScopes[SubmitReqId] # ConflictScope
 /\ IF Mutation = "overwriteConflictingJobId"
    THEN jobScopes' = [jobScopes EXCEPT ![SubmitReqId] = ConflictScope]
    ELSE UNCHANGED jobScopes
 /\ UNCHANGED <<nextOrd, jobStage, jobStartOrd, jobDrainUntil, remExact, admittedKeys,
                deliveredFresh, excludedKeys, cbwSkipped, actualSink, base,
                probeKey, probeSink, probeStale,
                jobDisputed, jobExcluded, hadJobDispute, hadTrailingDispute,
                evalNeeded, cancelsLeft, waitPresent, waitOrd, waitDrainOrd, waitProt, jobCount>>

\* In starveJobWithOrdinary, let trailing ordinary writes repeat at ord = 5 forever.
StarveLoop ==
 /\ Mutation = "starveJobWithOrdinary"
 /\ jobStage = "AwaitingDelivery" /\ ~waitPresent[1] /\ WaitCount = 0
 /\ waitPresent' = [waitPresent EXCEPT ![1] = TRUE]
 /\ waitOrd' = [waitOrd EXCEPT ![1] = 5]
 /\ waitDrainOrd' = [waitDrainOrd EXCEPT ![1] = 5]
 /\ waitProt' = [waitProt EXCEPT ![1] = FALSE]
 /\ jobDrainUntil' = 5
 /\ UNCHANGED <<nextOrd, jobStage, jobStartOrd, remExact, admittedKeys,
                deliveredFresh, excludedKeys, cbwSkipped, actualSink, base,
                probeKey, probeSink, probeStale,
                jobDisputed, jobExcluded, hadJobDispute, hadTrailingDispute,
                evalNeeded, cancelsLeft, jobScopes, jobCount>>

Step ==
 \/ JobStartScan
 \/ StartCBWProbe
 \/ ScanSkipCleanCBW
 \/ JobScanChunk
 \/ JobFinishScan
 \/ (\E k \in Keys : OrdinaryWrite(k))
 \/ (\E k \in Keys : PreserveCancel(k))
 \/ (\E k \in Keys : DeliverConfirm(k))
 \/ (\E k \in Keys : DeliverDispute(k))
 \/ (\E k1 \in Keys, k2 \in Keys : DeliverBatchDispute(k1, k2))
 \/ JobComplete
 \/ SubmitSameIdAttaches
 \/ SubmitConflictIdRejected
 \/ StarveLoop

Fairness ==
 /\ WF_v(JobStartScan)
 /\ WF_v(JobScanChunk)
 /\ WF_v(JobFinishScan)
 /\ (\A k \in Keys : WF_v(DeliverConfirm(k)))
 /\ WF_v(JobComplete)

Spec == Init /\ [][Step]_v /\ Fairness

\* Real structural invariants:
\* A clean Complete certificate guarantees every key was either delivered fresh
\* or skipped via compare-before-write while actualSink matched src and no stale
\* waiting row existed (and dirty-marked base if base # src).
CertifiedMeansDelivered ==
 (jobStage = "Complete" /\ ~jobDisputed /\ ~jobExcluded)
   => ( (\A k \in Keys : k \in deliveredFresh \/ (k \in cbwSkipped /\ actualSink[k] = 1))
        /\ (\A k \in cbwSkipped : base[k] # 0)
        /\ ~hadJobDispute /\ excludedKeys = {} )

TrailingNeverTaints ==
 (hadTrailingDispute /\ ~hadJobDispute) => ~jobDisputed

JobScopeImmutable == jobScopes[SubmitReqId] = OriginalScope /\ jobCount = 1

JobEventuallyCompletes == <>(jobStage = "Complete")
=======================================================================
