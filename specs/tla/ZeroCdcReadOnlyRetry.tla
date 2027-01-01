-------------------- MODULE ZeroCdcReadOnlyRetry --------------------
EXTENDS Naturals
CONSTANT Mutation
VARIABLES receipt, retry, same, answer, created, observed, identifier, ready
v == <<receipt,retry,same,answer,created,observed,identifier,ready>>
Init ==
 /\ receipt \in {"unknown","pending","complete"}
 /\ ready \in BOOLEAN
 /\ observed = "none" /\ identifier = "none"
 /\ retry \in BOOLEAN /\ same \in BOOLEAN /\ answer = "none" /\ created = FALSE
Receive ==
 /\ answer = "none"
 /\ LET known == receipt # "unknown"
        match == known /\ (same \/ Mutation = "mismatch")
        new == (ready \/ Mutation = "lateSubmit") /\ (~known /\ (~retry \/ Mutation = "retryNew"))
        found == ready /\ match /\ (retry \/ Mutation = "duplicate")
    IN /\ answer' = CASE new -> "accepted"
                      [] found -> IF Mutation = "oldPending" THEN "accepted" ELSE "recognized"
                      [] OTHER -> "reject"
       /\ created' = new
 /\ UNCHANGED <<receipt,retry,same,ready>>
 /\ UNCHANGED <<observed,identifier>>
Reply ==
 /\ answer # "none" /\ observed = "none"
 /\ \/ /\ observed' = answer /\ identifier' = "sent"
    \/ /\ observed' = IF Mutation = "fakeReject" THEN "reject" ELSE "unknown"
       /\ identifier' = IF Mutation = "loseId" THEN "none" ELSE "sent"
 /\ UNCHANGED <<receipt,retry,same,answer,created,ready>>
Spec == Init /\ [][Receive \/ Reply]_v
ReceiptId == observed # "none" => identifier = "sent"
NoGuess == observed # "none" => observed \in {answer, "unknown"}
Busy == ~ready => ~created
OnlyNew == answer # "none" => (created = (ready /\ ~retry /\ receipt = "unknown"))
OnlyMatch == answer # "none" => ((answer # "reject") =
            (created \/ (ready /\ retry /\ same /\ receipt # "unknown")))
Truth == (answer = "accepted") = created
====================================================================
