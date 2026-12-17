package bind

import (
	"strings"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/plan"
)

// ConnectorSources binds external inputs at the application boundary. SQL
// carries a profile name, never Kafka broker credentials.
type ConnectorSources interface {
	ReadKafka(name, connection, topic string) (plan.Source, error)
	ReadDelta(name, location string) (plan.Source, error)
}

func (binder *binder) connector(call *ast.TableFunc) plan.Node {
	count, example := 1, "read_delta('landing/orders')"
	if call.Name == "read_kafka" {
		count, example = 2, "read_kafka('production', 'orders')"
	}
	if len(call.Args) != count {
		binder.fail(call.Pos(), "invalid arguments to "+call.Name, example)
		return plan.Union{}
	}
	args := make([]string, count)
	for index, argument := range call.Args {
		literal, ok := argument.(*ast.Literal)
		if !ok || literal.Kind != ast.LitString || strings.TrimSpace(literal.Value) == "" {
			binder.fail(argument.Pos(), call.Name+" needs non-empty string literals", example)
			return plan.Union{}
		}
		args[index] = literal.Value
	}
	factory, ok := binder.cfg.Sources.(ConnectorSources)
	if !ok {
		binder.fail(call.Pos(), "no source factory configured for "+call.Name, "")
		return plan.Union{}
	}
	name := binder.sourceName("_" + strings.TrimPrefix(call.Name, "read_"))
	var source plan.Source
	var err error
	if call.Name == "read_kafka" {
		source, err = factory.ReadKafka(name, args[0], args[1])
	} else {
		source, err = factory.ReadDelta(name, args[0])
	}
	if err != nil {
		binder.fail(call.Pos(), err.Error(), "")
		return plan.Union{}
	}
	var result plan.Node = plan.Scan{Source: source}
	if call.Alias != nil {
		result = binder.alias(result, call.Alias)
	}
	return result
}
