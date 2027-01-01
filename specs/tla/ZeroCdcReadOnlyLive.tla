------------------------ MODULE ZeroCdcReadOnlyLive ------------------------
EXTENDS Naturals, FiniteSets
CONSTANTS Mutation, Mode
\* A second key changes forever. The sibling never accepts service.
\* A complete frozen visit of key 2 is needed even under endless appends.
VARIABLES cursor, hot, later, app, hint, pending, packet, installed, seen,
          dirty, late, crash, down, round, published
v == <<cursor, hot, later, app, hint, pending, packet, installed, seen,
       dirty, late, crash, down, round, published>>
Managed == Mode = "managed"
Timer == Mode = "forced" \/ Mutation = "implicitRefresh"
Init ==
  /\ cursor = 0 /\ hot = FALSE /\ later = FALSE /\ app = 0 /\ hint = FALSE
  /\ pending = FALSE /\ packet = FALSE /\ installed = FALSE /\ seen = FALSE
  /\ dirty = TRUE /\ late = ~Managed /\ crash = FALSE /\ down = FALSE
  /\ round = FALSE /\ published = FALSE
Churn ==
  /\ hot' = ~hot /\ later' = TRUE /\ down' = TRUE
  /\ UNCHANGED <<cursor, app, hint, pending, packet, installed, seen, dirty,
                 late, crash, round, published>>
Commit ==
  /\ app = 0 /\ app' = 1 /\ hint' \in BOOLEAN
  /\ UNCHANGED <<cursor, hot, later, pending, packet, installed, seen, dirty,
                 late, crash, down, round, published>>
LoseHint ==
  /\ hint /\ hint' = FALSE
  /\ UNCHANGED <<cursor, hot, later, app, pending, packet, installed, seen,
                 dirty, late, crash, down, round, published>>
Scan ==
  /\ app = 1 /\ (Mutation # "sibling" \/ ~down)
  /\ cursor' = IF cursor = 2 THEN 0 ELSE cursor+1
  /\ round' = IF cursor = 2 THEN ~round ELSE round
  /\ pending' = (pending \/ (cursor = 1 /\ (dirty \/ (Timer /\ Mutation # "force"))))
  /\ dirty' = (dirty /\ cursor # 1)
  /\ UNCHANGED <<hot, later, app, hint, packet, installed, seen, late,
                 crash, down, published>>
Send ==
  /\ pending /\ ~packet /\ packet' = TRUE /\ pending' = FALSE
  /\ UNCHANGED <<cursor, hot, later, app, hint, installed, seen, dirty,
                 late, crash, down, round, published>>
Effect ==
  /\ packet /\ packet' = FALSE /\ installed' = TRUE
  /\ UNCHANGED <<cursor, hot, later, app, hint, pending, seen, dirty,
                 late, crash, down, round, published>>
Publish ==
  /\ installed # seen /\ seen' = installed /\ published' = TRUE
  /\ UNCHANGED <<cursor, hot, later, app, hint, pending, packet, installed,
                 dirty, late, crash, down, round>>
Crash ==
  /\ ~crash /\ crash' = TRUE /\ hint' = FALSE
  /\ pending' = (pending \/ (packet /\ Mutation # "forgetPacket"))
  /\ packet' = FALSE
  /\ UNCHANGED <<cursor, hot, later, app, installed, seen, dirty,
                 late, down, round, published>>
\* Includes a delayed conflicting publication by an independent writer.
Interfere ==
  /\ late /\ seen /\ ~pending /\ ~packet
  /\ late' = FALSE /\ installed' = FALSE /\ seen' = FALSE
  /\ UNCHANGED <<cursor, hot, later, app, hint, pending, packet, dirty,
                 crash, down, round, published>>
Next == Churn \/ Commit \/ LoseHint \/ Scan \/ Send \/ Effect \/ Publish \/ Crash \/ Interfere
Spec == Init /\ [][Next]_v /\ WF_v(Commit) /\ WF_v(Churn) /\ WF_v(Scan) /\
        WF_v(Send) /\ WF_v(Effect) /\ WF_v(Publish)
Converges == <>[]seen
Coverage == ([]<>round) /\ ([]<>~round)
NoPromise == []((~late /\ published /\ ~seen) => []~seen)
NeverWrong == published => seen
=============================================================================
