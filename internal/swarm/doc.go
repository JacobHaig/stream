// Package swarm decides which worker runs which part of which pipeline, and
// keeps that true while workers join, leave, stall and die. It is the
// control half of running pipelines on several nodes (roadmap items E3 and
// F5). It does no I/O of its own and opens no connection: a caller carries
// the messages, so one process can simulate a whole swarm.
//
// # What is assigned
//
// The unit is a Slot: one of the fixed parts a pipeline's keys are divided
// into. A pipeline that is not divided has one slot, so placing whole
// pipelines and placing parts of them are the same problem. This package
// knows only how many slots a pipeline has. Which keys belong to a slot is
// the business of the partitioned executor, and it never depends on how
// many workers there are.
//
// # One owner at a time
//
// Two things together keep a slot from having two owners.
//
// A lease. A worker holds its slots only for a TTL counted from when it sent
// the last heartbeat that was answered. The coordinator counts the same TTL
// plus an allowance from when that heartbeat arrived, which is later. So the
// worker has always stopped before its slots go to another. The clocks need
// not agree on the time, only run at nearly the same rate.
//
// A token. A worker can check its lease, stall, and then write. No lease can
// prevent that, so every grant carries a Token that no other grant has, and
// the coordinator refuses a result whose token is not the slot's current
// one. Every grant gets a new token, not only every coordinator: a slot can
// change hands many times under one coordinator.
//
// # When slots move
//
// A slot moves for balance, or because its worker is leaving, only between
// the epochs of its pipeline: the worker is told to stop, releases the slot,
// and only then is it granted again. A slot whose worker is lost moves at
// once, and if an epoch is open all slots of the pipeline run it again from
// the last committed state. The lost slot cannot be run alone, because its
// input comes from every other slot. Each run is an attempt with a number of
// its own, and an epoch is complete when all results of one attempt are in.
//
// # Replacing the coordinator
//
// Every decision is appended to a Journal before anybody is told of it. A
// new coordinator starts from the last record, under a higher term, and
// gives every owner in it a full lease before taking a slot away. Electing
// the coordinator is not done here.
package swarm
