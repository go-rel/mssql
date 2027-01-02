package mssql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"testing"

	"github.com/go-rel/rel"
	"github.com/stretchr/testify/assert"
)

// insertConn lets database/sql exercise query, iteration and conversion errors
// independently, without depending on a running SQL Server.
type insertConn struct {
	driver.Conn
	rows *insertRows
	err  error
}

func (c *insertConn) Driver() driver.Driver                        { return nil }
func (c *insertConn) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c *insertConn) Close() error                                 { return nil }
func (c *insertConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	if c.err != nil {
		return nil, c.err
	}
	return c.rows, nil
}

type insertRows struct {
	values []driver.Value
	err    error
}

func (r *insertRows) Columns() []string { return []string{"id"} }
func (r *insertRows) Close() error      { return nil }
func (r *insertRows) Next(dest []driver.Value) error {
	if len(r.values) == 0 {
		if r.err != nil {
			return r.err
		}
		return io.EOF
	}
	dest[0], r.values = r.values[0], r.values[1:]
	return nil
}

func TestInsertResults(t *testing.T) {
	query := rel.Query{Table: "items"}
	mutates := map[string]rel.Mutate{"name": {Type: rel.ChangeSetOp, Value: "item"}}
	failure := errors.New("insert failed")
	unique := errors.New("mssql: Violation of UNIQUE KEY constraint 'items_name'")
	for _, tt := range []struct {
		name     string
		queryErr error
		rowErr   error
		values   []driver.Value
		wantErr  error
		scanErr  bool
	}{
		{name: "zero ID", values: []driver.Value{int64(0)}},
		{name: "ordinary ID", values: []driver.Value{int64(42)}},
		{name: "scan error", values: []driver.Value{"invalid"}, scanErr: true},
		{name: "iteration error", rowErr: failure, wantErr: failure},
		{name: "late error", values: []driver.Value{int64(1)}, rowErr: failure, wantErr: failure},
		{name: "query error", queryErr: failure, wantErr: failure},
		{name: "unique constraint", queryErr: unique, wantErr: rel.ConstraintError{Type: rel.UniqueConstraint, Key: "items_name", Err: unique}},
		{name: "driver returned no ID", wantErr: rel.ConstraintError{Type: rel.UniqueConstraint}},
	} {
		for _, method := range []string{"Insert", "InsertAll"} {
			t.Run(method+"/"+tt.name, func(t *testing.T) {
				db := sql.OpenDB(&insertConn{rows: &insertRows{values: tt.values, err: tt.rowErr}, err: tt.queryErr})
				defer db.Close()
				adapter := New(db)
				var ids []interface{}
				var err error
				if method == "Insert" {
					var id interface{}
					id, err = adapter.Insert(ctx, query, "id", mutates, rel.OnConflict{})
					ids = []interface{}{id}
				} else {
					ids, err = adapter.InsertAll(ctx, query, "id", []string{"name"}, []map[string]rel.Mutate{mutates}, rel.OnConflict{})
				}
				if tt.scanErr {
					assert.ErrorContains(t, err, "Scan error")
					return
				}
				assert.Equal(t, tt.wantErr, err)
				if tt.wantErr == nil {
					assert.Equal(t, []interface{}{tt.values[0]}, ids)
				}
			})
		}
	}
}

func TestInsertAllMultipleIDs(t *testing.T) {
	db := sql.OpenDB(&insertConn{rows: &insertRows{values: []driver.Value{int64(0), int64(7)}}})
	defer db.Close()
	rows := []map[string]rel.Mutate{
		{"name": {Type: rel.ChangeSetOp, Value: "one"}},
		{"name": {Type: rel.ChangeSetOp, Value: "two"}},
	}
	ids, err := New(db).InsertAll(ctx, rel.Query{Table: "items"}, "id", []string{"name"}, rows, rel.OnConflict{})
	assert.NoError(t, err)
	assert.Equal(t, []interface{}{int64(0), int64(7)}, ids)
}

func TestInsertWithoutPrimaryField(t *testing.T) {
	db := sql.OpenDB(&insertConn{rows: &insertRows{}})
	defer db.Close()
	adapter := New(db)
	query := rel.Query{Table: "items"}
	mutates := map[string]rel.Mutate{"name": {Type: rel.ChangeSetOp, Value: "item"}}
	_, err := adapter.Insert(ctx, query, "", mutates, rel.OnConflict{})
	assert.NoError(t, err)
	_, err = adapter.InsertAll(ctx, query, "", []string{"name"}, []map[string]rel.Mutate{mutates}, rel.OnConflict{})
	assert.NoError(t, err)
}
