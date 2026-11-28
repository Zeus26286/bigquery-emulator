package server_test

import (
	"reflect"
	"strings"
	"testing"

	"cloud.google.com/go/bigquery"
)

// TestScriptControlFlow checks that the statements inside procedural-
// language blocks (IF, WHILE, LOOP, REPEAT, CASE, FOR ... IN) run, so a
// script sees what they did.
func TestScriptControlFlow(t *testing.T) {
	env := newDDLTestEnv(t)
	cases := []struct {
		name string
		// sql uses %v for a per-mode suffix: script variables can leak
		// between queries on the shared env, so every case declares its
		// own names.
		sql  string
		want [][]bigquery.Value
	}{
		{
			name: "if",
			sql:  "DECLARE if_x%v INT64 DEFAULT 0; IF TRUE THEN SET if_x%v = 3; END IF; SELECT if_x%v",
			want: [][]bigquery.Value{{int64(3)}},
		},
		{
			name: "if_elseif_else",
			sql:  "DECLARE ie_x%v INT64 DEFAULT 0; IF FALSE THEN SET ie_x%v = 1; ELSEIF FALSE THEN SET ie_x%v = 2; ELSE SET ie_x%v = 3; END IF; SELECT ie_x%v",
			want: [][]bigquery.Value{{int64(3)}},
		},
		{
			name: "while",
			sql:  "DECLARE w_x%v INT64 DEFAULT 0; WHILE w_x%v < 5 DO SET w_x%v = w_x%v + 1; END WHILE; SELECT w_x%v",
			want: [][]bigquery.Value{{int64(5)}},
		},
		{
			name: "loop_break",
			sql:  "DECLARE l_x%v INT64 DEFAULT 0; LOOP SET l_x%v = l_x%v + 1; IF l_x%v >= 4 THEN BREAK; END IF; END LOOP; SELECT l_x%v",
			want: [][]bigquery.Value{{int64(4)}},
		},
		{
			name: "repeat",
			sql:  "DECLARE r_x%v INT64 DEFAULT 0; REPEAT SET r_x%v = r_x%v + 2; UNTIL r_x%v >= 5 END REPEAT; SELECT r_x%v",
			want: [][]bigquery.Value{{int64(6)}},
		},
		{
			name: "case",
			sql:  "DECLARE c_x%v STRING DEFAULT ''; CASE 2 WHEN 1 THEN SET c_x%v = 'one'; WHEN 2 THEN SET c_x%v = 'two'; END CASE; SELECT c_x%v",
			want: [][]bigquery.Value{{"two"}},
		},
		{
			name: "for_in",
			sql:  "DECLARE f_s%v INT64 DEFAULT 0; FOR f_r%v IN (SELECT n FROM UNNEST([1, 2, 3]) AS n) DO SET f_s%v = f_s%v + f_r%v.n; END FOR; SELECT f_s%v",
			want: [][]bigquery.Value{{int64(6)}},
		},
	}
	for _, mode := range ddlModes {
		suffix := strings.NewReplacer(".", "_").Replace(mode)
		for _, tc := range cases {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				sql := strings.ReplaceAll(tc.sql, "%v", "_"+suffix)
				rows, err := env.readParamQuery(mode, sql, nil)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(rows, tc.want) {
					t.Fatalf("got rows %v, want %v", rows, tc.want)
				}
			})
		}
	}
}
