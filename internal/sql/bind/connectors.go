package bind

import (
	"strings"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/plan"
)

// ConnectorSources binds external inputs at the application boundary. SQL
// carries a profile name, never Kafka broker credentials. The options of
// read_kafka come by lower-case name.
type ConnectorSources interface {
	ReadKafka(name, connection, topic string, options map[string]string) (plan.Source, error)
	ReadDelta(name, location string) (plan.Source, error)
}

func (binder *binder) connector(call *ast.TableFunc) plan.Node {
	count, example := 1, "read_delta('landing/orders')"
	if call.Name == "read_kafka" {
		count, example = 2, "read_kafka('production', 'orders', maxRecordsPerEpoch => 100000)"
	}
	options := map[string]string{}
	positional := call.Args
	for len(positional) > 0 && call.Name == "read_kafka" {
		named, ok := positional[len(positional)-1].(*ast.NamedArg)
		if !ok {
			break
		}
		literal, ok := named.Value.(*ast.Literal)
		if !ok {
			binder.fail(named.Value.Pos(), "the option "+named.Name.Name+" must be a constant", "")
			return plan.Union{}
		}
		options[strings.ToLower(named.Name.Name)] = literal.Value
		positional = positional[:len(positional)-1]
	}
	if len(positional) != count {
		binder.fail(call.Pos(), "invalid arguments to "+call.Name, example)
		return plan.Union{}
	}
	args := make([]string, count)
	for index, argument := range positional {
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
		source, err = factory.ReadKafka(name, args[0], args[1], options)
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
