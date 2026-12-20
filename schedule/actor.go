package schedule

// ControlOption changes how a control action (RunNow, FullRefresh, Pause,
// Resume, Cancel) is recorded.
type ControlOption func(*controlOptions)

type controlOptions struct {
	actor  string
	tables []string
}

// By names who asked for a control action, such as the name of the API
// token a person used. The action's event, and the update it queues,
// record it. Without it the action is the service's own.
func By(actor string) ControlOption {
	return func(options *controlOptions) { options.actor = actor }
}

// Tables limits RunChecks to some tables of the pipeline; it changes no
// other action.
func Tables(names ...string) ControlOption {
	return func(options *controlOptions) { options.tables = names }
}

// actorOf returns the actor the options name, or "".
func actorOf(opts []ControlOption) string {
	var options controlOptions
	for _, option := range opts {
		option(&options)
	}
	return options.actor
}

// tablesOf returns the tables the options name, or nil.
func tablesOf(opts []ControlOption) []string {
	var options controlOptions
	for _, option := range opts {
		option(&options)
	}
	return options.tables
}
