package customorm

import (
	"reflect"
	"testing"
)

type orderTestParent struct {
	Id int64 `customsql:"pkey:id"`
}

type orderTestRow struct {
	Id         int64            `customsql:"pkey:id"`
	Name       string           `customsql:"display_name"`
	LegacyName string           `customsql:"name"`
	Parent     *orderTestParent `customsql:"fkey:parent_id"`
	CreatedAt  string           `customsql:"created_at"`
	Label      string
}

func TestResolveOrderColumns(t *testing.T) {
	table, err := Init(nil).GetTable(&orderTestRow{})
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name   string
		fields []string
		want   []string
	}{
		{name: "Go fields", fields: []string{"Id", "CreatedAt", "LegacyName"}, want: []string{"id", "created_at", "name"}},
		{name: "SQL columns", fields: []string{"display_name", "created_at"}, want: []string{"display_name", "created_at"}},
		{name: "foreign key", fields: []string{"Parent", "parent_id"}, want: []string{"parent_id", "parent_id"}},
		{name: "column takes priority over Go alias", fields: []string{"name"}, want: []string{"name"}},
		{name: "case and surrounding space", fields: []string{"  DISPLAY_NAME ", "parent"}, want: []string{"display_name", "parent_id"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			columns, err := resolveOrderColumns(table, tc.fields)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(columns, tc.want) {
				t.Fatalf("columns = %v, want %v", columns, tc.want)
			}
		})
	}
}

func TestGetDataByValueRejectsUnmappedSortFields(t *testing.T) {
	for _, field := range []string{"Label", "not_a_column", ""} {
		filter := Filters{
			Fields: map[string]FilterFields{"Id": {Flag: true}},
			Order:  Order{Fields: []string{"id", field}},
		}
		// A nil DB is sufficient because the error must come from validation.
		result, err := Init(nil).GetDataByValue(&orderTestRow{Id: 1}, filter, false)
		if err == nil || result != nil {
			t.Errorf("sort field %q: result = %v, error = %v", field, result, err)
		}
	}
}

func TestQuoteSQLIdentifiers(t *testing.T) {
	got, err := quoteSQLIdentifiers("Custom_Table", "POSition", "select")
	want := []string{`"custom_table"`, `"position"`, `"select"`}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("quoted identifiers = %v, error = %v; want %v", got, err, want)
	}
	for _, name := range []string{"", "schema.column", "column name"} {
		if got, err := quoteSQLIdentifiers("valid", name); err == nil || got != nil {
			t.Errorf("invalid identifier %q produced %v, error = %v", name, got, err)
		}
	}
}
