package editor

import "fmt"

// StepSQL shows the SELECT that feeds a step, before any output is written.
// An upstream output is a named input, just as it is in the saved SQL.
func (document *Document) StepSQL(nodeID string) (string, error) {
	if err := document.checkGraph(); err != nil {
		return "", err
	}
	if document.Lookup(nodeID) == nil {
		return "", fmt.Errorf("unknown step %q", nodeID)
	}
	wired := document.inputsOf()
	// A shared branch can appear many times when folded into one query.
	// Bound that expansion before allocating the nested relations.
	remaining := 4096
	var visit func(string) error
	visit = func(here string) error {
		remaining--
		if remaining < 0 {
			return fmt.Errorf("the query is too large to display. Save a shared branch as a materialized view")
		}
		for _, upstream := range wired[here] {
			if upstream == "" {
				return fmt.Errorf("connect the missing input first")
			}
			if Kinds[document.Lookup(upstream).Kind].Group != GroupSink {
				if err := visit(upstream); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := visit(nodeID); err != nil {
		return "", err
	}
	query, err := document.fold(nodeID, wired, func(string) bool { return true })
	if err != nil {
		return "", err
	}
	var spans []Span
	output := newEmitter("step.sql", &spans)
	output.relation(query, "")
	return output.buf.String() + ";", nil
}
