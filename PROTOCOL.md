# Ownership votes v1

Configure three independent Ed25519 verifying keys in one fixed order and a unique cluster ID. Each trusted signer checks caller authorization, actor identity, owner and both record encodings against its authoritative state before invoking vote. A signer must use one durable linearizable create-only journal. Never clone a signer, roll back its journal or reset a vote after timeout. Reserve the actor and epoch before signing. After ambiguous writes retry the identical transition.

Two distinct signatures must cover the same transition. Every pair of majorities intersects. Under crash faults and durable single voting this prevents conflicting certificates for an actor epoch. Split votes can block progress permanently. There is no election, reconfiguration or Byzantine fault tolerance.

The consumer validates actor, owner and epoch against decoded records, verifies the certificate, then replaces exactly the observed parent with a conditional write. A certificate is insufficient for unguarded writes. Keep external effects fenced separately. Fixed test keys are public fixtures only.

## Optional etcd locks

Run on a blocking host worker. Provision a dedicated authenticated cluster
and authorize a unique namespace per trust domain. Only the authority may
access /atto-lock/atto/v1/ in etcd. Never expose its client credentials to
guests. Treat numeric owner incarnations as host-assigned metadata.
A resource names a single protected byte value. The lease key modification
revision and the expected value revision are compared in one transaction.
A successful renewal replaces the attached lease and advances its generation
while retaining the acquisition epoch. TTL is in seconds, 1 to 300. Expiry
means etcd removed the attached key. Release consumes the grant. Abandoned
or detached leases expire server-side. Rate-limit acquisition and renewal.
A failed RPC has unknown outcome. Reconcile by reading application state,
use application request IDs and wait for expiry if a grant was lost. Never
assume this protocol fences other databases, survives cluster rollback,
provides fair queuing or elects a new application leader automatically.

## Actor host integration

The Node EtcdProvider is a trusted host adapter for the pinned actor host in
the raft job. The Rust actor_grant example owns one lease per child. Pass an
absolute trusted binary path and an allowlisted environment containing
ATTO_ENDPOINTS (comma-separated HTTPS endpoints), ATTO_CLUSTER_ID,
ATTO_NAMESPACE and ATTO_TLS_DIR. Use a separate authorized namespace per
tenant. The TLS directory contains client-ca.pem, probe.pem and probe.key.
Never grant the guest access to those files, child handles or environment.
Actor IDs and incarnations must be unique positive 32-bit pairs across
processes for the lifetime of the namespace.

The adapter admits at most 16 simultaneous children by default. Each holds
one grant, accepts one optional snapshot read, at most one conditional write,
then release. The protocol uses decimal signed i64 values and revisions over
private pipes. An absent value reads as zero with revision zero. Durable
values use eight-byte big-endian signed integers. Stale reads confer no
authority. Each write compares both grant generation and expected revision.
Use short operations. No automatic renewal, fairness across processes or
durable operation deduplication is provided. Failure after dispatch may mean
a committed write. Never replay blindly. Child loss leaves server-side expiry
as the fallback. The provider runs one process per attempt for isolation in
the integration test and is not tuned for throughput.

The test compiles the same scalar Atto balance function to ESM and a Mini
native object before starting the cluster. The ESM export executes inside a Node Worker actor using a copied mailbox request. The Node host drives admission,
suspension and publication. This is not a guest actor ABI or OresVM test.

## Bounded transactions and reconciliation

Use `EtcdStore::lock_batch` on a blocking worker. It acquires 1–32 distinct
resources in sorted order. Busy resources fail acquisition. Partial grants
unwind through conditional release. Reads are individual observations.
Commit validates every observed revision and current lease generation, writes
one value per key (256 KiB total), records the decision and removes the
leases in one etcd transaction. Use zero for an absent value. All written
values and the immutable receipt share the same revision. The guard is
consumed by commit. Explicit renewal is available while the guard lives.
A crashed worker stops renewing. Server expiry may take longer than the TTL.

The trusted caller must persist the operation ID and canonical intent before
dispatch, reserve IDs across the entire namespace and keep credentials out
of guest code. The transfer adapter binds the original owner, source,
destination and amount. Reconcile with those same fields even after restart.
Generic batch users supply their own complete intent encoding. Receipt keys
remain permanently reserved. Do not delete receipts or reuse IDs.

* A committed receipt gives the original revision, even after subsequent writes.
* A missing receipt is pending. A late RPC may still commit.
* cancel_or_resolve races a permanent abort against the same absent receipt.
  Whichever transaction wins determines the final result.
* A different intent for an existing ID is rejected. Transport errors leave
  the outcome unknown until a linearizable lookup succeeds.

The Node adapter executes short positive i64 transfers between existing
nonnegative i64 balances in one trust domain. Each child renews once before
publication. Cancellation after dispatch terminates the child and attempts
durable resolution. Orphaned grants expire on the server. Admission is
bounded per provider. Cross-cluster transactions, durable client request
journaling and automatic receipt cleanup are outside this implementation.
