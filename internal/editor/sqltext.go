package editor

import (
	"errors"
	"path/filepath"
	"strings"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/lexer"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/internal/sql/token"
)

// This file reads SQL the canvas keeps as text: it finds where each
// statement starts and ends, also in a file with {{name}} references that
// the SQL grammar does not know, and it says what a statement defines.

// statementText is one statement of a file.
type statementText struct {
	start, end int // its bytes, with its semicolon
	last       int // the end of its last token before the semicolon
	// parsed is nil when the statement does not parse on its own or holds
	// a {{name}} reference outside a string.
	parsed ast.Statement
	output *outputShape // set when the canvas draws it as an output step
}

// maskReferences replaces each {{name}} reference that the lexer cannot
// read, which is one outside a string or a comment, by as many
// underscores. Offsets stay the same, so positions in the masked text are
// positions in the text as written. It returns the masked text and where
// each reference was.
func maskReferences(file, text string) (string, []byteRange, error) {
	masked := text
	var holes []byteRange
	for {
		_, err := lexer.Tokenize(file, masked)
		if err == nil {
			return masked, holes, nil
		}
		syntax, isSyntax := errors.AsType[*token.Error](err)
		if !isSyntax {
			return "", nil, err
		}
		start := syntax.Pos.Offset
		if start < 0 || start >= len(masked) || !strings.HasPrefix(masked[start:], "{{") {
			return "", nil, err
		}
		length := strings.Index(masked[start:], "}}")
		if length < 0 || strings.ContainsAny(masked[start:start+length], "\n;") {
			return "", nil, err
		}
		end := start + length + len("}}")
		masked = masked[:start] + strings.Repeat("_", end-start) + masked[end:]
		holes = append(holes, byteRange{start, end})
	}
}

// splitStatements returns the statements of a file. A file that parses is
// one list of statements. In a file that does not, each statement is
// parsed on its own, and one that still does not parse is an error unless
// a {{name}} reference explains it: then it is kept as written.
func splitStatements(file, masked string, tokens []token.Token, holes []byteRange) ([]*statementText, error) {
	var statements []*statementText
	start := -1
	for index, item := range tokens {
		if start < 0 {
			if item.Kind == token.EOF {
				break
			}
			if item.IsPunct(";") {
				continue
			}
			start = index
		}
		if item.Kind == token.EOF || item.IsPunct(";") {
			statement := &statementText{start: tokens[start].Pos.Offset, end: tokens[index-1].End, last: tokens[index-1].End}
			if item.IsPunct(";") {
				statement.end = item.End
			}
			statements = append(statements, statement)
			start = -1
			if item.Kind == token.EOF {
				break
			}
		}
	}
	whole, wholeErr := parser.ParseFile(file, masked)
	if wholeErr == nil && len(whole.Statements) != len(statements) {
		return nil, errors.New("the statements of " + file + " could not be told apart")
	}
	for index, statement := range statements {
		var parsed ast.Statement
		if wholeErr == nil {
			parsed = whole.Statements[index]
		} else {
			// Blank out what comes before, so that positions stay those
			// of the whole file.
			alone := strings.Map(func(char rune) rune {
				if char == '\n' {
					return char
				}
				return ' '
			}, masked[:statement.start]) + masked[statement.start:statement.end]
			if one, err := parser.ParseFile(file, alone); err == nil && len(one.Statements) == 1 {
				parsed = one.Statements[0]
			}
		}
		holed := false
		for _, hole := range holes {
			holed = holed || hole.start < statement.end && hole.end > statement.start
		}
		if parsed == nil && !holed {
			return nil, wholeErr
		}
		if !holed {
			statement.parsed = parsed
		}
	}
	return statements, nil
}

// parseOne parses a statement a person wrote, with its {{name}}
// references masked.
func parseOne(text string) (ast.Statement, error) {
	masked, _, err := maskReferences("statement", text)
	if err != nil {
		return nil, err
	}
	file, err := parser.ParseFile("statement", masked)
	if err != nil {
		return nil, err
	}
	if len(file.Statements) != 1 {
		return nil, errors.New("write one statement")
	}
	return file.Statements[0], nil
}

// statementName names what a statement defines, such as customers for a
// table or "flow customers_cdc" for a flow, or "" when it cannot be read.
func statementName(text string) string {
	switch statement := mustParse(text).(type) {
	case *ast.CreateTable:
		return statement.Name.String()
	case *ast.CreateFlow:
		return "flow " + statement.Name.String()
	case *ast.CreateView:
		return "view " + statement.Name.String()
	}
	return ""
}

// statementTable is the table a statement creates or writes to, or "".
func statementTable(text string) string {
	switch statement := mustParse(text).(type) {
	case *ast.CreateTable:
		return statement.Name.Last()
	case *ast.CreateFlow:
		switch body := statement.Body.(type) {
		case *ast.AutoCDC:
			return body.Target.Last()
		case *ast.InsertInto:
			return body.Target.Last()
		}
	}
	return ""
}

func mustParse(text string) ast.Statement {
	statement, err := parseOne(text)
	if err != nil {
		return nil
	}
	return statement
}

// TableName reports whether the location of a Read table step is the name
// of a table, as another pipeline of the project or a SQL statement of
// this one defines it, rather than a path or a URL. The rules are the SQL
// binder's.
func TableName(location string) bool {
	path := filepath.ToSlash(location)
	return location != "" && !strings.Contains(location, "://") && !filepath.IsAbs(location) &&
		!strings.HasPrefix(path, "/") && !strings.HasPrefix(path, "./")
}

// namesInputs reports whether table options hold a contract that names the
// tables it reads (REQUIRES).
func namesInputs(options string) bool {
	statement, err := parseOne("CREATE MATERIALIZED VIEW t " + options + " AS SELECT 1")
	if err != nil {
		return false
	}
	create, ok := statement.(*ast.CreateTable)
	return ok && create.Contract != nil && len(create.Contract.Requires) > 0
}
