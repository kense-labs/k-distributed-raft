---- MODULE Agreement ----
EXTENDS Naturals, FiniteSets
CONSTANT Terms
VARIABLES term, slot, votes, value, ack, decided
vars == <<term,slot,votes,value,ack,decided>>
IDs == 1..3
Rounds == 1..Terms
\* Candidate t runs once in round t. One log slot. Its entry term is slot[i].
\* Value and acknowledgements remain available for delayed message delivery.
Init == /\ term = [i \in IDs |-> 0]
        /\ slot = [i \in IDs |-> 0]
        /\ votes = [t \in Rounds |-> {}]
        /\ value = [t \in Rounds |-> 0]
        /\ ack = [t \in Rounds |-> {}]
        /\ decided = {}
Start(t) ==
  /\ term[t] < t
  /\ term' = [term EXCEPT ![t] = t]
  /\ votes' = [votes EXCEPT ![t] = {t}]
  /\ value' = [value EXCEPT ![t] = IF slot[t] = 0 THEN t ELSE value[slot[t]]]
  /\ UNCHANGED <<slot,ack,decided>>
Grant(t,i) ==
  /\ t \in votes[t] /\ term[t] = t /\ term[i] < t
  /\ slot[i] <= slot[t]
  /\ term' = [term EXCEPT ![i] = t]
  /\ votes' = [votes EXCEPT ![t] = @ \cup {i}]
  /\ UNCHANGED <<slot,value,ack,decided>>
\* Durable local proposal precedes any outgoing replication.
Store(t) ==
  /\ Cardinality(votes[t]) >= 2 /\ term[t] = t /\ slot[t] < t
  /\ slot' = [slot EXCEPT ![t] = t]
  /\ ack' = [ack EXCEPT ![t] = {t}]
  /\ UNCHANGED <<term,votes,value,decided>>
Receive(t,i) ==
  /\ t \in ack[t] /\ term[i] <= t /\ slot[i] < t
  /\ term' = [term EXCEPT ![i] = t]
  /\ slot' = [slot EXCEPT ![i] = t]
  /\ ack' = [ack EXCEPT ![t] = @ \cup {i}]
  /\ UNCHANGED <<votes,value,decided>>
Commit(t) ==
  /\ Cardinality(ack[t]) >= 2 /\ value[t] \notin decided
  /\ decided' = decided \cup {value[t]}
  /\ UNCHANGED <<term,slot,votes,value,ack>>
Next == (\E t \in Rounds : Start(t) \/ Store(t) \/ Commit(t)
          \/ (\E i \in IDs : Grant(t,i) \/ Receive(t,i))) \/ UNCHANGED vars
Agreement == Cardinality(decided) <= 1 /\ 0 \notin decided
NoFuture == \A i \in IDs : slot[i] <= term[i]
====
