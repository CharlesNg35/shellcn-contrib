package sqlplugin

import (
	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Icon is the Lucide icon called name.
func Icon(name string) plugin.Icon {
	return plugin.Icon{Type: plugin.IconLucide, Value: name}
}

// NameField is a required identifier field.
func NameField(label string) plugin.Field {
	return plugin.Field{Key: "name", Label: label, Type: plugin.FieldText, Required: true, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}}
}

// ColumnSchema is the add/alter column form.
func ColumnSchema(defaultType string, nullable bool) *plugin.Schema {
	return &plugin.Schema{Groups: []plugin.Group{{Name: "Column", Fields: []plugin.Field{
		NameField("Column name"),
		{Key: "type", Label: "Type", Type: plugin.FieldText, Required: true, Default: defaultType},
		{Key: "nullable", Label: "Nullable", Type: plugin.FieldToggle, Default: nullable},
		{Key: "default", Label: "Default expression", Type: plugin.FieldText},
	}}}}
}

// ObjectResource is a resource whose detail view is a single overview tab.
type ObjectResource struct {
	Kind     string
	Title    string
	List     string
	Overview string
	Columns  []plugin.Column
	Toolbar  []string
	Row      []string
	Detail   []string
	// Header defaults to the resource name.
	Header string
	// Params default to the resource uid as "id".
	Params map[string]string
}

// Resource returns the resource type.
func (o ObjectResource) Resource() plugin.ResourceType {
	header := o.Header
	if header == "" {
		header = "${resource.name}"
	}
	params := o.Params
	if params == nil {
		params = map[string]string{"id": "${resource.uid}"}
	}
	return plugin.ResourceType{
		Kind: o.Kind, Title: o.Title,
		List:    plugin.DataSource{RouteID: o.List},
		Columns: o.Columns,
		Actions: plugin.ResourceActions{Toolbar: o.Toolbar, Row: o.Row, Detail: o.Detail},
		Detail:  plugin.DetailView{Header: plugin.HeaderSpec{Title: header}, Tabs: []plugin.Panel{OverviewPanel(o.Overview, params)}},
	}
}

// OverviewPanel is the object-detail tab of a resource.
func OverviewPanel(routeID string, params map[string]string) plugin.Panel {
	return plugin.Panel{Key: "overview", Label: "Overview", Icon: Icon("info"), Type: plugin.PanelObjectDetail, Source: &plugin.DataSource{RouteID: routeID, Params: params}, Config: plugin.ObjectDetailConfig{RawToggle: true}}
}

// ConstraintHelp is the help text of the add-constraint form's fields.
type ConstraintHelp struct {
	Columns    string
	Check      string
	RefTable   string
	RefColumns string
}

// ConstraintSchema is the add-constraint form for primary key, unique, check,
// and foreign key constraints; columns lists the table's columns.
func ConstraintSchema(columns *plugin.DataSource, help ConstraintHelp) *plugin.Schema {
	return Form("Constraint",
		NameField("Constraint name"),
		plugin.Field{Key: "type", Label: "Type", Type: plugin.FieldSelect, Required: true, Default: "PRIMARY KEY", Options: []plugin.Option{
			{Label: "Primary key", Value: "PRIMARY KEY"},
			{Label: "Unique", Value: "UNIQUE"},
			{Label: "Check", Value: "CHECK"},
			{Label: "Foreign key", Value: "FOREIGN KEY"},
		}},
		plugin.Field{Key: "columns", Label: "Columns", Type: plugin.FieldMultiSelect, OptionsSource: columns, Help: help.Columns},
		plugin.Field{Key: "check", Label: "Check expression", Type: plugin.FieldText, Help: help.Check},
		plugin.Field{Key: "ref_table", Label: "Referenced table", Type: plugin.FieldText, Help: help.RefTable},
		plugin.Field{Key: "ref_columns", Label: "Referenced columns", Type: plugin.FieldText, Help: help.RefColumns},
	)
}

// Form is a single-group form of the given fields.
func Form(group string, fields ...plugin.Field) *plugin.Schema {
	return &plugin.Schema{Groups: []plugin.Group{{Name: group, Fields: fields}}}
}

// IndexSchema is the create-index form; columns lists the table's columns.
func IndexSchema(columns *plugin.DataSource) *plugin.Schema {
	return Form("Index",
		NameField("Index name"),
		plugin.Field{Key: "columns", Label: "Columns", Type: plugin.FieldMultiSelect, Required: true, OptionsSource: columns},
		plugin.Field{Key: "unique", Label: "Unique", Type: plugin.FieldToggle},
	)
}
