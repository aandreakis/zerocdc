----------------------- MODULE ZeroCdcReadOnlyProgress -----------------------
EXTENDS Naturals
CONSTANT Mutation
\* Key 1 changes while a page is in flight. Key 2 is settled, and can
\* have disappeared. The frozen pass includes its old inventory identity.
VARIABLES cursor, flight, changed, again, seen, bit, atEnd, crash, slow, ready
v == <<cursor, flight, changed, again, seen, bit, atEnd, crash, slow, ready>>
Init ==
 /\ cursor = 1 /\ flight = FALSE /\ changed = FALSE /\ again = FALSE /\ seen = FALSE
 /\ bit = FALSE /\ atEnd = FALSE /\ crash = FALSE /\ slow = FALSE /\ ready = FALSE
AdmitHot ==
 /\ bit' = ~bit /\ again' = TRUE /\ slow' = TRUE
 /\ changed' = (changed \/ (cursor = 1 /\ flight))
 /\ UNCHANGED <<cursor,flight,seen,atEnd,crash,ready>>
Freeze ==
 /\ cursor = 0 /\ again
 /\ cursor' = 1 /\ again' = FALSE /\ atEnd' = FALSE
 /\ UNCHANGED <<flight,changed,seen,bit,crash,slow,ready>>
Dispatch ==
 /\ cursor > 0 /\ ~flight /\ ~ready
 /\ flight' = TRUE /\ changed' = FALSE
 /\ UNCHANGED <<cursor,again,seen,bit,atEnd,crash,slow,ready>>
Remote ==
 /\ flight /\ ~ready /\ ready' = TRUE
 /\ seen' = (seen \/ cursor = 2)
 /\ UNCHANGED <<cursor,flight,changed,again,bit,atEnd,crash,slow>>
Receipt ==
 /\ flight /\ ready /\ flight' = FALSE /\ ready' = FALSE
 /\ cursor' = (IF changed /\ Mutation = "hot" THEN cursor
                ELSE IF cursor = 2 THEN 0 ELSE cursor+1)
 /\ changed' = FALSE /\ atEnd' = (cursor = 2)
 /\ again' = again
 /\ UNCHANGED <<seen,bit,crash,slow>>
Restart ==
 /\ ~crash /\ crash' = TRUE /\ flight' = FALSE /\ changed' = FALSE /\ ready' = FALSE
 /\ UNCHANGED <<cursor,again,seen,bit,atEnd,slow>>
Step == Freeze \/ AdmitHot \/ Dispatch \/ Remote \/ Receipt \/ Restart
Spec == Init /\ [][Step]_v /\ WF_v(Freeze) /\ WF_v(AdmitHot) /\ WF_v(Dispatch)
        /\ WF_v(Remote) /\ WF_v(Receipt)
FairPage == <>seen /\ []<>atEnd

=============================================================================
