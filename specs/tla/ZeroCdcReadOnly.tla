-------------------------- MODULE ZeroCdcReadOnly --------------------------
EXTENDS Integers, FiniteSets, TLC
CONSTANT Mutation
\* One key, an existing route and a joining route. Zero is a physical
\* absence. Each row of the tape gives fresh authoritative read results.
\* Network steps can interleave at every boundary, independently per route.
R == {"search", "report"}
Histories == {<<1,2,1>>, <<1,0,2>>, <<0,2,0>>, <<1,2,2>>}
VARIABLES tape, targeted, pc, snapshot, baseline, revisit, desired, pending,
          wire, floor, visible, committed, retry, crashed
v == <<tape, targeted, pc, snapshot, baseline, revisit, desired, pending,
       wire, floor, visible, committed, retry, crashed>>
Both(a) == [r \in R |-> a]
Init ==
  /\ tape \in Histories /\ targeted \in BOOLEAN
  /\ pc = 0 /\ snapshot = -1 /\ baseline = tape[1] /\ revisit = FALSE
  /\ desired = Both(0) /\ pending = Both(0) /\ wire = Both(0)
  /\ floor = Both(0) /\ visible = Both(0) /\ committed = 0
  /\ retry = Both(0) /\ crashed = FALSE
Read ==
  /\ pc < 3 /\ snapshot = -1
  /\ snapshot' = tape[pc+1]
  /\ pc' = IF Mutation = "early" THEN pc+1 ELSE pc
  /\ UNCHANGED <<tape, targeted, baseline, revisit, desired, pending, wire,
                 floor, visible, committed, retry, crashed>>
Private == pc = 1 /\ targeted
Needs(r) ==
  IF Private THEN r = "search" \/ Mutation = "scope"
  ELSE IF pc = 1 /\ r = "report" /\ Mutation = "join" THEN FALSE
  ELSE pc = 0 \/ (r = "search" /\ revisit) \/
        (snapshot # baseline /\ Mutation # "revision")
Install(f) == [r \in R |-> IF Needs(r) THEN pc+1 ELSE f[r]]
Commit ==
  /\ pc < 3 /\ snapshot # -1
  /\ desired' = Install(desired) /\ pending' = Install(pending)
  /\ baseline' = IF Private /\ Mutation # "baseline" THEN baseline ELSE snapshot
  /\ revisit' = (Private /\ snapshot # baseline /\ Mutation # "revisit")
  /\ pc' = pc+1 /\ committed' = pc+1 /\ snapshot' = -1
  /\ UNCHANGED <<tape, targeted, wire, floor, visible, retry, crashed>>
Send(r) ==
  /\ pending[r] > 0 /\ wire[r] = 0
  /\ wire' = [wire EXCEPT ![r] = pending[r]]
  /\ UNCHANGED <<tape, targeted, pc, snapshot, baseline, revisit, desired,
                 pending, floor, visible, committed, retry, crashed>>
Crash ==
  /\ ~crashed /\ crashed' = TRUE /\ retry' = wire /\ wire' = Both(0)
  /\ snapshot' = -1
  /\ UNCHANGED <<tape, targeted, pc, baseline, revisit, desired, pending,
                 floor, visible, committed>>
\* A duplicate can arrive after a crash. It has its original reservation.
Effect(r, late) ==
  LET a == IF late THEN retry[r] ELSE wire[r] IN
  /\ a > 0
  /\ floor' = [floor EXCEPT ![r] =
      IF a > @ \/ (Mutation = "delete" /\ @ > 0 /\ tape[@] = 0) THEN a ELSE @]
  /\ retry' = IF late THEN [retry EXCEPT ![r] = 0] ELSE retry
  /\ UNCHANGED <<tape, targeted, pc, snapshot, baseline, revisit, desired,
                 pending, wire, visible, committed, crashed>>
Publish(r) ==
  /\ floor[r] # visible[r] /\ visible' = [visible EXCEPT ![r] = floor[r]]
  /\ UNCHANGED <<tape, targeted, pc, snapshot, baseline, revisit, desired,
                 pending, wire, floor, committed, retry, crashed>>
Ack(r) ==
  /\ wire[r] > 0 /\ visible[r] >= wire[r]
  /\ pending' = [pending EXCEPT ![r] =
       IF @ = wire[r] \/ Mutation = "ack" THEN 0 ELSE @]
  /\ wire' = [wire EXCEPT ![r] = 0]
  /\ UNCHANGED <<tape, targeted, pc, snapshot, baseline, revisit, desired,
                 floor, visible, committed, retry, crashed>>
Next == Read \/ Commit \/ Crash \/
        \E r \in R : Send(r) \/ Effect(r, FALSE) \/ Effect(r, TRUE) \/ Publish(r) \/ Ack(r)
Spec == Init /\ [][Next]_v
Checkpoint == pc = committed
Scope == ~(pc = 2 /\ targeted) \/ desired["report"] # 2
Coverage == pc = 0 \/ \A r \in R :
  IF pc = 2 /\ targeted /\ r = "report" THEN desired[r] = 1
  ELSE desired[r] > 0 /\ tape[desired[r]] = tape[pc]
Receipt == \A r \in R : pending[r] = desired[r] \/ visible[r] >= desired[r]
Dominance == \A r \in R : visible[r] <= floor[r]
SeedCrash == ~(pc = 3 /\ crashed /\ retry["report"] = 1 /\
               visible["report"] = 3 /\ tape = <<1,0,2>> /\ ~targeted)
=============================================================================
