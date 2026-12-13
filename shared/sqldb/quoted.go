package sqldb

import (
	"fmt"
	"strings"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Quoted validates names a dialect always emits quoted, so any name is
// accepted except one holding a Forbidden character that could break out of
// the quotes.
type Quoted struct {
	Quote     func(string) string
	Forbidden string
}

// Ident returns the trimmed name, which must be non-empty.
func (q Quoted) Ident(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", fmt.Errorf("%w: identifier is required", plugin.ErrInvalidInput)
	}
	if strings.ContainsAny(name, q.Forbidden) {
		return "", fmt.Errorf("%w: identifier is invalid", plugin.ErrInvalidInput)
	}
	return name, nil
}

// Optional is Ident allowing a blank name.
func (q Quoted) Optional(name string) (string, error) {
	if strings.TrimSpace(name) == "" {
		return "", nil
	}
	return q.Ident(name)
}

// Single accepts one name that a form may submit as a bare string or as a
// one-element multiselect array.
func (q Quoted) Single(v any) (string, error) {
	switch t := v.(type) {
	case string:
		return q.Ident(t)
	case []any:
		if len(t) != 1 {
			return "", fmt.Errorf("%w: exactly one column is required", plugin.ErrInvalidInput)
		}
		return q.Ident(fmt.Sprint(t[0]))
	case []string:
		if len(t) != 1 {
			return "", fmt.Errorf("%w: exactly one column is required", plugin.ErrInvalidInput)
		}
		return q.Ident(t[0])
	default:
		return "", fmt.Errorf("%w: a column is required", plugin.ErrInvalidInput)
	}
}

// Table quotes a table name, optionally qualified by its schema or owner.
func (q Quoted) Table(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", fmt.Errorf("%w: a referenced table is required", plugin.ErrInvalidInput)
	}
	parts := strings.Split(raw, ".")
	if len(parts) > 2 {
		return "", fmt.Errorf("%w: referenced table is invalid", plugin.ErrInvalidInput)
	}
	quoted := make([]string, 0, len(parts))
	for _, p := range parts {
		ident, err := q.Ident(p)
		if err != nil {
			return "", err
		}
		quoted = append(quoted, q.Quote(ident))
	}
	return strings.Join(quoted, "."), nil
}

// Column renders a column definition; explicitNull spells out NULL on a
// nullable column.
func (q Quoted) Column(spec ColumnSpec, explicitNull bool) (string, error) {
	return RenderColumn(spec, q.Ident, q.Quote, explicitNull)
}

// Constraint is a table constraint from the add-constraint form.
type Constraint struct {
	Name       string `json:"name" validate:"required"`
	Type       string `json:"type" validate:"required"`
	Columns    any    `json:"columns"`
	Check      string `json:"check"`
	RefTable   string `json:"ref_table"`
	RefColumns string `json:"ref_columns"`
}

// Constraint renders the "CONSTRAINT name <body>" fragment of ALTER TABLE ADD
// for a primary key, unique, check, or foreign key constraint.
func (q Quoted) Constraint(c Constraint) (string, error) {
	name, err := q.Ident(c.Name)
	if err != nil {
		return "", err
	}
	prefix := "CONSTRAINT " + q.Quote(name) + " "
	switch kind := strings.ToUpper(strings.TrimSpace(c.Type)); kind {
	case "PRIMARY KEY", "UNIQUE":
		cols, err := IdentifierListValue(c.Columns, q.Quote)
		if err != nil {
			return "", err
		}
		return prefix + kind + " (" + strings.Join(cols, ", ") + ")", nil
	case "CHECK":
		expr := strings.TrimSpace(c.Check)
		if expr == "" {
			return "", fmt.Errorf("%w: a check expression is required", plugin.ErrInvalidInput)
		}
		if !SafeDefault(expr) {
			return "", fmt.Errorf("%w: unsafe check expression", plugin.ErrInvalidInput)
		}
		return prefix + "CHECK (" + expr + ")", nil
	case "FOREIGN KEY":
		cols, err := IdentifierListValue(c.Columns, q.Quote)
		if err != nil {
			return "", err
		}
		ref, err := q.Table(c.RefTable)
		if err != nil {
			return "", err
		}
		refCols, err := IdentifierListValue(c.RefColumns, q.Quote)
		if err != nil {
			return "", err
		}
		return prefix + "FOREIGN KEY (" + strings.Join(cols, ", ") + ") REFERENCES " + ref + " (" + strings.Join(refCols, ", ") + ")", nil
	default:
		return "", fmt.Errorf("%w: unsupported constraint type %q", plugin.ErrInvalidInput, c.Type)
	}
}

// Boolish reads a flag a driver may report as a bool, a number, or text.
func Boolish(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case int64:
		return x != 0
	case int:
		return x != 0
	case string:
		return x == "1" || strings.EqualFold(x, "YES") || strings.EqualFold(x, "TRUE")
	default:
		return false
	}
}

// IndexStatement renders CREATE [UNIQUE] INDEX index ON table over the
// submitted columns; index and table are already quoted.
func IndexStatement(quote func(string) string, index, table string, columns any, unique bool) (string, error) {
	cols, err := IdentifierListValue(columns, quote)
	if err != nil {
		return "", err
	}
	kind := "INDEX "
	if unique {
		kind = "UNIQUE INDEX "
	}
	return "CREATE " + kind + index + " ON " + table + " (" + strings.Join(cols, ", ") + ")", nil
}

// NewColumn is the add-column form.
type NewColumn struct {
	Name     string `json:"name" validate:"required"`
	Type     string `json:"type" validate:"required"`
	Nullable bool   `json:"nullable"`
	Default  string `json:"default"`
}

// Spec is the column definition the form describes.
func (c NewColumn) Spec() ColumnSpec {
	return ColumnSpec{Name: c.Name, Type: c.Type, Nullable: c.Nullable, Default: c.Default}
}
