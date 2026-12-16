package plan

// RefreshPolicy says what happens to a stored table when its definition
// changes. It is the value of the table property RefreshPolicyProperty,
// and stream.yaml and the Go API name it with the same words.
type RefreshPolicy string

// The refresh policies.
const (
	// RefreshRecompute recomputes the table by difference. It is the
	// default.
	RefreshRecompute RefreshPolicy = "recompute"
	// RefreshNewDataOnly keeps the stored rows and applies the new
	// definition to new data only.
	RefreshNewDataOnly RefreshPolicy = "new_data_only"
)

// RefreshPolicyProperty is the key of the Table property (SQL
// TBLPROPERTIES) that holds a table's RefreshPolicy.
const RefreshPolicyProperty = "refresh_policy"

// Known reports whether the policy is one of the refresh policies.
func (policy RefreshPolicy) Known() bool {
	return policy == RefreshRecompute || policy == RefreshNewDataOnly
}
