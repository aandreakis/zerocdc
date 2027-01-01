------------------- MODULE ZeroCdcReadOnlyComposed -------------------
EXTENDS Naturals
CONSTANT Mutation
\* One table, two routes, one key per page and one slot per route. Values
\* are either A or absent. The anchor stays live. The other key changes
\* absent -> A -> absent -> A. No other writers, missing authority, order
\* exhaustion, or lost replies. The named reader can lag a successful effect.
\* The busy route takes a request before the insertion. The sibling has
\* independent service and drains between ordinary pages. Acknowledgment
\* of the protected request waits until the first insertion is admitted.
Keys == 1..2
Routes == {"managed","preserve"}
VARIABLES busy, key, phase, baseline, revisit, follow, task, recover,
          page, route, restarted, unchecked
vars == <<busy,key,phase,baseline,revisit,follow,task,recover,
          page,route,restarted,unchecked>>
Peer == IF busy = "managed" THEN "preserve" ELSE "managed"
Anchor == 3-key
Source == IF phase \in {"insert","observed","back"} THEN Keys ELSE {Anchor}
Top(S) == IF 2 \in S THEN 2 ELSE IF 1 \in S THEN 1 ELSE 0
First(S) == IF 1 \in S THEN 1 ELSE IF 2 \in S THEN 2 ELSE 0
SetAt(S,k,live) == IF live THEN S \cup {k} ELSE S \ {k}
Idle == [kind |-> "none", cursor |-> 0, last |-> 0]
Empty == [owner |-> "none", k |-> 0, answer |-> "empty"]
Free == [k |-> 0, live |-> FALSE, state |-> "idle"]
Wait(k,live) == [k |-> k, live |-> live, state |-> "waiting"]
Slot(r) == route[r].slot
Drained == \A r \in Routes : Slot(r) = Free
Init ==
 /\ busy \in Routes /\ key \in Keys /\ phase = "unbound"
 /\ baseline = {} /\ revisit = {} /\ follow = Idle /\ task = Idle
 /\ recover = FALSE /\ page = Empty /\ restarted = "no" /\ unchecked = FALSE
 /\ route = [r \in Routes |-> [slot |-> Free, effect |-> {}, visible |-> {}]]

\* Enroll together on empty sinks. The ordinary scan does the seed.
Enroll ==
 /\ phase = "unbound" /\ phase' = "seed"
 /\ UNCHANGED <<busy,key,baseline,revisit,follow,task,recover,page,route,restarted,unchecked>>

\* Only the busy route has private work. It owns all revisits in this model.
Local == baseline \cup revisit
Members == IF busy = "managed" THEN route[busy].visible ELSE {}
Open(kind) ==
 LET inventory == IF Mutation = "loseTail" THEN {} ELSE Local
     end == IF kind = "point" THEN Anchor ELSE Top(Source \cup Members \cup inventory)
 IN [kind |-> kind, cursor |-> 0, last |-> end]
Request ==
 /\ phase = "ready" /\ Drained /\ phase' = "selected"
 /\ \E kind \in {"point","range"} : task' = Open(kind)
 /\ UNCHANGED <<busy,key,baseline,revisit,follow,recover,page,route,restarted,unchecked>>
BeginRecovery ==
 /\ recover /\ task = Idle /\ Slot(busy) = Free /\ page = Empty
 /\ task' = Open("recovery") /\ recover' = FALSE
 /\ UNCHANGED <<busy,key,phase,baseline,revisit,follow,page,route,restarted,unchecked>>
Finish ==
 /\ task # Idle /\ task.cursor = task.last /\ Slot(busy) = Free
 /\ task' = Idle
 /\ recover' = (recover /\ Mutation # "loseSuccessor")
 /\ UNCHANGED <<busy,key,phase,baseline,revisit,follow,page,route,restarted,unchecked>>

\* The application does not wait for the Hub. These are the cuts selected
\* for the experiment. Deletion can race drain, opening, or the next page.
Write ==
 /\ phase \in {"armed","observed","gone"}
 /\ phase' = CASE phase = "armed" -> "insert"
               [] phase = "observed" -> "gone"
               [] OTHER -> "back"
 /\ UNCHANGED <<busy,key,baseline,revisit,follow,task,recover,page,route,restarted,unchecked>>

\* Single entry prefix merge. The first nominee of each stream suffices.
Window(S,c) == {k \in S : c.cursor < k /\ k <= c.last}
Read(owner,c,candidates) ==
 LET k == IF c.kind = "point" THEN Anchor
          ELSE First(Window(Source,c) \cup Window(candidates,c))
     result == IF k = 0 THEN "empty" ELSE IF k \in Source THEN "live" ELSE "gap"
 IN [owner |-> owner, k |-> k, answer |-> result]
Ordinary ==
 /\ phase \in {"seed","insert","observed","gone","back"}
 /\ page = Empty /\ Slot(Peer) = Free
 /\ follow' = IF follow = Idle
              THEN [kind |-> "scan", cursor |-> 0, last |-> Top(Source \cup Local)]
              ELSE follow
 /\ page' = Read("ordinary",follow',Local)
 /\ UNCHANGED <<busy,key,phase,baseline,revisit,task,recover,route,restarted,unchecked>>
Forced ==
 /\ task # Idle /\ task.cursor < task.last
 /\ page = Empty /\ Slot(busy) = Free
 /\ LET local == IF Mutation = "loseInterior" THEN {task.last} \cap Local ELSE Local
    IN page' = Read("forced",task,local \cup Members)
 /\ UNCHANGED <<busy,key,phase,baseline,revisit,follow,task,recover,route,restarted,unchecked>>
\* A row can return between a gap and its authoritative recheck.
Probe ==
 /\ page.answer = "gap"
 /\ page' = [page EXCEPT !.answer = IF page.k \in Source THEN "live" ELSE "absent"]
 /\ UNCHANGED <<busy,key,phase,baseline,revisit,follow,task,recover,route,restarted,unchecked>>

\* One durable transaction includes every ordinary obligation. A new
\* value may displace an unattempted slot for its own key. Overflow behind
\* an attempted send or during a task requests an independent successor.
Live == page.answer = "live"
Required(r) == page.k # 0 /\ (Live # (page.k \in baseline) \/
                              (r = busy /\ page.k \in revisit))
Replaceable(r) == Slot(r).k = page.k /\ Slot(r).state = "waiting"
Deliver(r) == Live \/ r = "managed"
Space(r) == Replaceable(r) \/ (Slot(r) = Free /\ (r # busy \/ task = Idle))
NextSlot(r) ==
 IF ~Required(r) \/ ~Space(r) THEN Slot(r)
 ELSE IF Deliver(r) THEN Wait(page.k,Live) ELSE Free
Advance(c) == [c EXCEPT !.cursor = IF page.k = 0 THEN c.last ELSE page.k]
SharedCommit ==
 /\ page.owner = "ordinary"
 /\ baseline' = SetAt(baseline,page.k,Live)
 /\ revisit' = revisit \ {page.k}
 /\ recover' = (recover \/ (Required(busy) /\ Deliver(busy) /\ ~Space(busy)))
 /\ route' = [r \in Routes |-> [route[r] EXCEPT !.slot = NextSlot(r)]]
 /\ LET c == Advance(follow) IN follow' = IF c.cursor = c.last THEN Idle ELSE c
 /\ phase' = CASE phase = "seed" -> "ready"
               [] phase = "insert" /\ page.k = key -> "observed"
               [] OTHER -> phase
 /\ UNCHANGED task
PrivateCommit ==
 /\ page.owner = "forced"
 /\ task' = Advance(task)
 /\ revisit' = IF page.k # 0 /\ (Live # (page.k \in baseline)) /\
                   (Mutation # "skipExcluded" \/ Deliver(busy))
               THEN revisit \cup {page.k} ELSE revisit
 /\ route' = IF page.k # 0 /\ Deliver(busy)
             THEN [route EXCEPT ![busy].slot = Wait(page.k,Live)] ELSE route
 /\ phase' = IF phase = "selected" THEN "armed" ELSE phase
 /\ UNCHANGED <<baseline,follow,recover>>
Commit ==
 /\ page # Empty /\ (page.answer # "gap" \/ Mutation = "trustGap")
 /\ unchecked' = (unchecked \/ page.answer = "gap")
 /\ (SharedCommit \/ PrivateCommit) /\ page' = Empty
 /\ UNCHANGED <<busy,key,restarted>>

\* One immutable attempted slot per reader. No second attempt is issued
\* until publication and the matching receipt. A new overflow remains due.
Send(r) ==
 /\ Slot(r).state = "waiting"
 /\ route' = [route EXCEPT ![r].slot.state = "sent"]
 /\ UNCHANGED recover
Effect(r) ==
 /\ Slot(r).state = "sent"
 /\ route' = [route EXCEPT ![r].effect = SetAt(@,Slot(r).k,Slot(r).live),
                           ![r].slot.state = "applied"]
 /\ UNCHANGED recover
Publish(r) ==
 /\ Slot(r).state = "applied"
 /\ route' = [route EXCEPT ![r].visible = route[r].effect, ![r].slot.state = "published"]
 /\ UNCHANGED recover
Receipt(r) ==
 /\ Slot(r).state = "published"
 /\ phase \notin {"armed","insert"}
 /\ route' = [route EXCEPT ![r].slot = Free]
 /\ recover' = (recover /\ (r # busy \/ Mutation # "oldReply"))
Service(r) ==
 /\ (Send(r) \/ Effect(r) \/ Publish(r) \/ Receipt(r))
 /\ UNCHANGED <<busy,key,phase,baseline,revisit,follow,task,page,restarted,unchecked>>

\* One intact restart, outside an ambiguous send. Discard an uncommitted
\* read. The special label identifies a cut for replay, never enables work.
Restart ==
 /\ restarted = "no" /\ phase # "unbound"
 /\ \A r \in Routes : Slot(r).state \in {"idle","waiting"}
 /\ restarted' = IF phase = "gone" /\ baseline = Keys /\ revisit = {key} /\
                    Drained /\ task = Idle /\ ~recover /\ page = Empty /\ follow = Idle
                 THEN "afterRecovery" ELSE "other"
 /\ page' = Empty /\ revisit' = IF Mutation = "forgetReopen" THEN {} ELSE revisit
 /\ UNCHANGED <<busy,key,phase,baseline,follow,task,recover,route,unchecked>>

Next == Enroll \/ Request \/ BeginRecovery \/ Finish \/ Write \/ Ordinary \/
        Forced \/ Probe \/ Commit \/ Restart \/ (\E r \in Routes : Service(r))
\* Competing acquisitions share a single table. Service for either must
\* recur when it is ready on infinitely many releases of that table.
Spec == Init /\ [][Next]_vars /\
        WF_vars(Enroll) /\ WF_vars(Request) /\ WF_vars(Write) /\
        SF_vars(BeginRecovery) /\ WF_vars(Finish) /\
        SF_vars(Ordinary) /\ SF_vars(Forced) /\ WF_vars(Probe) /\ WF_vars(Commit) /\
        (\A r \in Routes : WF_vars(Service(r)))

\* A queued conflicting effect defeats a stale visible match. An unfinished
\* recovery can stand for the comparison only in its unconsumed interval.
Promised(r,k) == IF Slot(r).k = k THEN Slot(r).live ELSE k \in route[r].visible
Covered == \A r \in Routes, k \in Keys :
 (k \in baseline \/ r = "managed") =>
   (Promised(r,k) = (k \in baseline) \/
    (r = busy /\ (recover \/ k \in revisit \/
       (task.kind = "recovery" /\ task.cursor < k /\ k <= task.last))))
Checked == ~unchecked
Settles == <>[](phase = "back" /\ (\A r \in Routes : route[r].visible = Keys))
\* Negated reachability, checked separately on the unmutated system.
Replay == ~(busy = "managed" /\ key = 2 /\ restarted = "afterRecovery" /\
            phase = "back" /\ Drained /\ task = Idle /\ ~recover /\ revisit = {} /\
            (\A r \in Routes : route[r].visible = Keys))
=======================================================================
