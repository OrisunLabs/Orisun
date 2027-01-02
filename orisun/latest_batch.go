package orisun

// ReadTag is the criterion tag used by embedded callers and
// storage backends.
type ReadTag struct {
	Key      string
	Value    string
	Operator string
}

// ReadCriterion is one conjunction of tag predicates. Criteria in a
// LatestByCriteriaQuery are independent and retain their input order.
type ReadCriterion struct {
	Tags []ReadTag
}

// ConsistencyCheck is one normalized query observation. Criteria are ORed;
// tags within each criterion are ANDed.
type ConsistencyCheck struct {
	Criteria []ReadCriterion
	Position Position
}

// LatestByCriteriaQuery is the request storage backends receive.
type LatestByCriteriaQuery struct {
	Boundary string
	Criteria []ReadCriterion
}

// LatestCriterionMatch is positionally aligned with the corresponding input
// criterion. Event is valid only when Found is true.
type LatestCriterionMatch struct {
	Event ReadEvent
	Found bool
}

// LatestByCriteriaBatch is the packed result used by embedded callers and
// storage backends. Matches is positionally aligned with the input criteria.
type LatestByCriteriaBatch struct {
	Matches                []LatestCriterionMatch
	ContextCommitPosition  int64
	ContextPreparePosition int64
}
