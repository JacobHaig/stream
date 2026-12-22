package typed

import "github.com/uhstray-io/stream/internal/dataflow"

// The joins are package functions, not methods, because their element type
// wraps the input types (see the package documentation).

// Join is an inner equi-join: one Pair for every left row l and right row r
// with lk(l) == rk(r). It is incremental: both sides are kept, indexed by
// key, and every change on either side updates the result.
func Join[L, R, K comparable](left Stream[L], right Stream[R], lk func(L) K, rk func(R) K) Stream[Pair[L, R]] {
	return join(dataflow.InnerJoin, "Join", left, right, lk, rk,
		func(l L, r R) Pair[L, R] { return Pair[L, R]{Left: l, Right: r} },
		nil, nil)
}

// LeftJoin is a left outer equi-join. A left row with no matching right row
// appears once, with an invalid Right. When its first match arrives, that
// row is retracted; when its last match goes away, it comes back. A right
// join is a left join with the arguments swapped.
func LeftJoin[L, R, K comparable](left Stream[L], right Stream[R], lk func(L) K, rk func(R) K) Stream[Pair[L, Opt[R]]] {
	return join(dataflow.LeftJoin, "LeftJoin", left, right, lk, rk,
		func(l L, r R) Pair[L, Opt[R]] { return Pair[L, Opt[R]]{Left: l, Right: Some(r)} },
		func(l L) Pair[L, Opt[R]] { return Pair[L, Opt[R]]{Left: l} },
		nil)
}

// FullJoin is a full outer equi-join: matching pairs, plus every row of
// either side that has no match on the other side.
func FullJoin[L, R, K comparable](left Stream[L], right Stream[R], lk func(L) K, rk func(R) K) Stream[Pair[Opt[L], Opt[R]]] {
	return join(dataflow.FullJoin, "FullJoin", left, right, lk, rk,
		func(l L, r R) Pair[Opt[L], Opt[R]] { return Pair[Opt[L], Opt[R]]{Left: Some(l), Right: Some(r)} },
		func(l L) Pair[Opt[L], Opt[R]] { return Pair[Opt[L], Opt[R]]{Left: Some(l)} },
		func(r R) Pair[Opt[L], Opt[R]] { return Pair[Opt[L], Opt[R]]{Right: Some(r)} })
}

func join[L, R, K, O comparable](mode dataflow.JoinMode, op string, left Stream[L], right Stream[R], lk func(L) K, rk func(R) K, pair func(L, R) O, leftOnly func(L) O, rightOnly func(R) O) Stream[O] {
	p := left.pipeline()
	owns(p, op, right)
	need(p, lk != nil, op, "the left key function")
	need(p, rk != nil, op, "the right key function")
	retracts := p.retracts(left.id)
	if retracts == "" && right.p == p {
		retracts = p.retracts(right.id)
	}
	if mode != dataflow.InnerJoin {
		retracts = "a " + op + " retracts unmatched rows when a match appears"
	}
	l, r := left.id, right.id
	return newStream[O](p, nodeDef{
		build: func(*graphBuild) dataflow.Node {
			return dataflow.NewJoin(mode, l, r, lk, rk, pair, leftOnly, rightOnly)
		},
		retracts: retracts,
	})
}

// LookupJoin is a stream-static join: each new left row is joined with the
// right side as it is at that epoch. Later changes on the right side never
// retract earlier output, so the result is append-only when the left side
// is, and it can feed a streaming table.
func LookupJoin[L, R, K comparable](left Stream[L], right Stream[R], lk func(L) K, rk func(R) K) Stream[Pair[L, R]] {
	p := left.pipeline()
	owns(p, "LookupJoin", right)
	need(p, lk != nil, "LookupJoin", "the left key function")
	need(p, rk != nil, "LookupJoin", "the right key function")
	l, r := left.id, right.id
	pair := func(l L, r R) Pair[L, R] { return Pair[L, R]{Left: l, Right: r} }
	return newStream[Pair[L, R]](p, nodeDef{
		build:    func(*graphBuild) dataflow.Node { return dataflow.NewLookupJoin(l, r, lk, rk, pair) },
		retracts: p.retracts(l),
	})
}
