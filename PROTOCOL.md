# Ownership votes v1

Configure three independent Ed25519 verifying keys in one fixed order and a unique cluster ID. Each trusted signer checks caller authorization, actor identity, owner and both record encodings against its authoritative state before invoking vote. A signer must use one durable linearizable create-only journal. Never clone a signer, roll back its journal or reset a vote after timeout. Reserve the actor and epoch before signing. After ambiguous writes retry the identical transition.

Two distinct signatures must cover the same transition. Every pair of majorities intersects. Under crash faults and durable single voting this prevents conflicting certificates for an actor epoch. Split votes can block progress permanently. There is no election, reconfiguration or Byzantine fault tolerance.

The consumer validates actor, owner and epoch against decoded records, verifies the certificate, then replaces exactly the observed parent with a conditional write. A certificate is insufficient for unguarded writes. Keep external effects fenced separately. Fixed test keys are public fixtures only.
