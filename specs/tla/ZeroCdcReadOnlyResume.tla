-------------------- MODULE ZeroCdcReadOnlyResume --------------------
EXTENDS Naturals
CONSTANT Mutation
VARIABLES edit, mirror, held, spent, changed, renew, result, after
v == <<edit,mirror,held,spent,changed,renew,result,after>>

Init ==
 /\ edit \in BOOLEAN /\ mirror \in BOOLEAN /\ held \in BOOLEAN
 /\ spent \in 0..1 /\ changed \in BOOLEAN /\ renew \in BOOLEAN
 /\ changed => (edit /\ mirror)
 /\ (spent > 0 /\ ~edit) => mirror
 /\ result = "pending" /\ after = spent

Resume ==
 /\ result = "pending"
 /\ LET guard == (held /\ ~(edit /\ Mutation = "policyEscape") /\
                            (spent > 0 \/ Mutation # "unused"))
        require == (mirror /\ (guard \/ (changed /\ Mutation # "broaden"))) \/
                   (~edit /\ spent > 0) \/ (edit /\ Mutation = "noEdit")
        allow == ~require \/ renew
    IN /\ result' = IF allow THEN "resume" ELSE "reject"
       /\ after' = IF allow /\ (renew \/ Mutation = "lostSpend") THEN 0 ELSE spent
 /\ UNCHANGED <<edit,mirror,held,spent,changed,renew>>
Spec == Init /\ [][Resume]_v
Safe == (result = "resume" /\ ~renew) =>
        (~mirror \/ (~held /\ ~changed)) /\ (edit \/ spent = 0)
Preserve == (~renew \/ result = "reject") => after = spent
Eligible == (renew \/ (edit /\ ~held /\ ~changed)) => result # "reject"
=====================================================================
