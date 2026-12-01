package customorm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/lib/pq"
	"log"
	"reflect"
	"strconv"
	"strings"
)

func (c *CORM) CreateTable(s interface{}) bool {
	table, err := c.GetTable(s)
	if err != nil {
		panicErr(err)
		return false
	}

	sqlReq, indexLines := table.createTableSql()
	if sqlReq == "" {
		panicErr(errors.New("cant create table " + table.Name))
	}
	_, err = c.db.Exec(sqlReq)

	panicErr(err)
	for _, s := range indexLines {
		_, err = c.db.Exec(s)
		panicErr(err)
	}

	return true
}

func (c *CORM) InsertRow(s interface{}) (int64, error) {
	return c.InsertRowContext(context.Background(), s)
}

// InsertRowContext inserts a row and honors cancellation while waiting for its parent lock.
func (c *CORM) InsertRowContext(ctx context.Context, s interface{}) (int64, error) {
	table, err := c.GetTable(s)
	if err != nil {
		return 0, err
	}

	var id int64
	var names []string
	var values []interface{}
	for _, foreignKey := range table.FKeys {
		if !foreignKey.IsNull && (foreignKey.ColumnValue == nil || foreignKey.ColumnValue == 0 || foreignKey.ColumnValue == "" || foreignKey.ColumnValue == false) {
			return 0, errors.New("empty foreign key value")
		}
		names = append(names, foreignKey.ColumnName)
		values = append(values, foreignKey.ColumnValue)
	}

	for _, column := range table.Columns {
		if column.Name == "id" || column.IsPosition {
			continue
		}
		names = append(names, column.Name)
		values = append(values, column.Value)
	}

	placeholders := ValuesPlaceholders(names)
	position, ordered := positionColumn(table)
	if ordered {
		names = append(names, position.Name)
	}
	tableAndColumns, err := quoteSQLIdentifiers(append([]string{table.Name}, names...)...)
	if err != nil {
		return 0, err
	}
	tableName, columns := tableAndColumns[0], tableAndColumns[1:]

	queryRow := c.db.QueryRowContext
	var tx *sql.Tx
	if ordered {
		parentIndex, err := positionParentIndex(table)
		if err != nil {
			return 0, err
		}
		parent := table.FKeys[parentIndex]

		tx, err = c.beginPositionUpdate(ctx)
		if err != nil {
			return 0, err
		}
		defer tx.Rollback()
		if err := lockPositionParent(ctx, tx, parent, parent.ColumnValue); err != nil {
			return 0, err
		}

		positionName, parentName := columns[len(columns)-1], columns[parentIndex]
		parentPlaceholder := "$" + strconv.Itoa(parentIndex+1)
		placeholders += ", (SELECT COALESCE(MAX(" + positionName + "), 0) + 1 FROM " + tableName +
			" WHERE " + parentName + " = " + parentPlaceholder + ")"
		queryRow = tx.QueryRowContext
	}

	query := "INSERT INTO " + tableName + " (" + strings.Join(columns, ", ") + ") VALUES (" + placeholders + ") RETURNING id"
	if err := queryRow(ctx, query, values...).Scan(&id); err != nil {
		return 0, queryContextError(ctx, err)
	}
	if id == 0 {
		return 0, errors.New("no new id returned")
	}
	if tx != nil {
		if err := tx.Commit(); err != nil {
			return 0, queryContextError(ctx, err)
		}
	}
	return id, nil
}

func (c *CORM) DeleteRowById(s interface{}) error {
	tableName := GetTableName(s)
	if tableName == "" {
		return errors.New("no table name")
	}
	direct := valueIfPtr(s)
	if s == nil {
		return errors.New("no table instance")
	}
	r := reflect.ValueOf(direct)
	f := reflect.Indirect(r).FieldByName("Id")
	if !f.IsValid() || f.Int() == 0 {
		return errors.New("no id value")
	}

	sqlReq := fmt.Sprintf("DELETE FROM %s WHERE id = $1;", tableName)
	_, err := c.db.Exec(sqlReq, f.Int())
	if err != nil {
		return err
	}

	return nil
}

func (c *CORM) DeleteRowByArgId(s interface{}, id int64) error {
	if id == 0 {
		return errors.New("no id value")
	}
	tableName := GetTableName(s)
	if tableName == "" {
		return errors.New("no table name")
	}
	sqlReq := fmt.Sprintf("DELETE FROM %s WHERE id = $1;", tableName)
	_, err := c.db.Exec(sqlReq, id)
	if err != nil {
		return err
	}

	return nil
}

func (c *CORM) DeleteRows(s interface{}, fieldNames map[string]bool) error {
	table, err := c.GetTable(s)
	if err != nil {
		return err
	}
	var names []string
	var values []interface{}
	var updatePos bool
	for _, v := range table.Columns {
		if !fieldNames[v.FieldName] {
			continue
		}
		names = append(names, v.Name)
		values = append(values, v.Value)
	}
	for _, v := range table.FKeys {
		if !fieldNames[v.FieldName] {
			continue
		}
		names = append(names, v.ColumnName)
		values = append(values, v.ColumnValue)
	}
	if len(names) == 0 {
		if updatePos {
			return nil
		}
		return errors.New("no fields to delete")
	}
	sqlReq := fmt.Sprintf("DELETE FROM %s WHERE %s;", table.Name, ValuesEqualPlaceholdersAnd(names))
	_, err = c.db.Exec(sqlReq, values...)
	if err != nil {
		return err
	}

	return nil
}

type rowUpdate struct {
	id           int64
	columns      []string
	args         []interface{}
	movePosition bool
}

func prepareRowUpdate(table Table, onlyFields bool, fieldNames map[string]bool) rowUpdate {
	var update rowUpdate
	for _, column := range table.Columns {
		if column.Name == "id" {
			update.id, _ = column.Value.(int64)
			continue
		}
		if onlyFields && !fieldNames[column.FieldName] {
			continue
		}
		if column.IsPosition {
			update.movePosition = true
			continue
		}
		update.columns = append(update.columns, column.Name)
		update.args = append(update.args, column.Value)
	}
	for _, foreignKey := range table.FKeys {
		if onlyFields && !fieldNames[foreignKey.FieldName] {
			continue
		}
		update.columns = append(update.columns, foreignKey.ColumnName)
		update.args = append(update.args, foreignKey.ColumnValue)
	}
	return update
}

func (update rowUpdate) statement(tableName string) (string, []interface{}, error) {
	if update.id == 0 {
		return "", nil, errors.New("no row id")
	}
	if len(update.columns) == 0 {
		return "", nil, errors.New("no fields to update")
	}
	query := fmt.Sprintf("UPDATE %s SET %s WHERE id = $%d", tableName,
		ValuesEqualPlaceholders(update.columns), len(update.args)+1)
	return query, append(update.args, update.id), nil
}

func (c *CORM) UpdateRow(s interface{}, onlyFields bool, fieldNames map[string]bool) error {
	return c.UpdateRowContext(context.Background(), s, onlyFields, fieldNames)
}

// UpdateRowContext updates a row with the given context. Position and field changes commit together.
func (c *CORM) UpdateRowContext(ctx context.Context, s interface{}, onlyFields bool, fieldNames map[string]bool) error {
	table, err := c.GetTable(s)
	if err != nil {
		return err
	}
	update := prepareRowUpdate(table, onlyFields, fieldNames)
	if update.movePosition {
		return c.updateOrderedRow(ctx, table, update)
	}
	query, args, err := update.statement(table.Name)
	if err != nil {
		return err
	}
	_, err = c.db.ExecContext(ctx, query, args...)
	return queryContextError(ctx, err)
}

// UpdateRowReturning updates ordinary fields and returns the row from PostgreSQL.
// Specify selected fields with onlyFields for models with a position column.
// Use UpdateRow to move a row. A missing row returns sql.ErrNoRows.
func (c *CORM) UpdateRowReturning(s interface{}, onlyFields bool, fieldNames map[string]bool) (interface{}, error) {
	return c.UpdateRowReturningContext(context.Background(), s, onlyFields, fieldNames)
}

// UpdateRowReturningContext updates and reads back a row with the given context.
func (c *CORM) UpdateRowReturningContext(ctx context.Context, s interface{}, onlyFields bool, fieldNames map[string]bool) (interface{}, error) {
	table, err := c.GetTable(s)
	if err != nil {
		return nil, err
	}
	update := prepareRowUpdate(table, onlyFields, fieldNames)
	if update.movePosition {
		return nil, errors.New("position updates require UpdateRow")
	}
	query, args, err := update.statement(table.Name)
	if err != nil {
		return nil, err
	}
	columns, targets, result := prepareRowScan(table)
	row := c.db.QueryRowContext(ctx, query+" RETURNING "+strings.Join(columns, ", "), args...)
	if err := row.Scan(targets...); err != nil {
		return nil, queryContextError(ctx, err)
	}
	return result.Interface(), nil
}

// rarely used
func (c *CORM) GetDataAll(s interface{}, asMap bool) (interface{}, error) {
	table, err := c.GetTable(s)
	if err != nil {
		return nil, err
	}
	var maxLimit = 100000
	var names []string
	indirect := reflect.ValueOf(table.Instance)

	for _, v := range table.Columns {
		names = append(names, v.Name)
	}
	for i := 0; i < indirect.NumField(); i++ {
		if indirect.Field(i).Kind() != reflect.Ptr {
			continue
		}
		for _, v := range table.FKeys {
			if indirect.Type().Field(i).Type.Elem() != v.Type {
				continue
			}
			name := v.ColumnName
			if v.IsNull {
				//TODO: for now int only
				name = fmt.Sprintf("COALESCE(%s, 0)", v.ColumnName)
			}
			names = append(names, name)
		}
	}

	sqlReq := fmt.Sprintf(`SELECT %s FROM %s LIMIT %d;`, strings.Join(names, ", "), table.Name, maxLimit)
	results, err := c.db.Query(sqlReq)
	if err != nil {
		log.Printf("%+v", err)
		return nil, err
	}
	defer results.Close()
	var res []interface{}
	var resMap = make(map[int64]interface{})

	for results.Next() {
		var ptrs []interface{}
		var idPtr reflect.Value
		newIndirect := reflect.New(indirect.Type()).Elem()
		for i := 0; i < newIndirect.NumField(); i++ {
			f := newIndirect.Field(i)
			t := newIndirect.Type().Field(i)
			if asMap && t.Name == "Id" && t.Type.Kind() == reflect.Int64 {
				idPtr = f.Addr()
			}
			tag, ok := t.Tag.Lookup("customsql")
			if !ok || tag == "" {
				continue
			}
			if f.Kind() == reflect.Ptr {
				for _, v := range table.FKeys {
					if t.Name != v.FieldName {
						continue
					}
					newValPkey := reflect.New(v.Type)
					f2 := newValPkey.Elem().FieldByName("Id")
					ptrs = append(ptrs, f2.Addr().Interface())
					f.Set(newValPkey)
				}
				continue
			}
			ptrs = append(ptrs, f.Addr().Interface())
		}

		err = results.Scan(ptrs...)
		if err != nil {
			log.Printf("%+v", err)
			return nil, err
		}
		if asMap {
			resMap[idPtr.Elem().Int()] = newIndirect.Interface()
		} else {
			res = append(res, newIndirect.Interface())
		}
	}
	if asMap {
		delete(resMap, 0)
		return resMap, nil
	}
	return res, nil
}

func prepareRowScan(table Table) (columns []string, targets []interface{}, result reflect.Value) {
	result = reflect.New(reflect.TypeOf(table.Instance)).Elem()
	for _, column := range table.Columns {
		columns = append(columns, column.Name)
		targets = append(targets, result.FieldByName(column.FieldName).Addr().Interface())
	}
	for _, foreignKey := range table.FKeys {
		name := foreignKey.ColumnName
		if foreignKey.IsNull {
			name = fmt.Sprintf("COALESCE(%s, 0)", name)
		}
		parent := reflect.New(foreignKey.Type)
		result.FieldByName(foreignKey.FieldName).Set(parent)
		columns = append(columns, name)
		targets = append(targets, parent.Elem().FieldByName("Id").Addr().Interface())
	}
	return columns, targets, result
}

func (c *CORM) GetDataById(s interface{}, id int64) (interface{}, error) {
	return c.GetDataByIdContext(context.Background(), s, id)
}

// GetDataByIdContext reads a row by ID with the given context.
func (c *CORM) GetDataByIdContext(ctx context.Context, s interface{}, id int64) (interface{}, error) {
	table, err := c.GetTable(s)
	if err != nil {
		return nil, err
	}
	var itemID interface{}
	for _, column := range table.Columns {
		if column.Name == "id" {
			itemID = column.Value
		}
	}
	if id != 0 {
		itemID = id
	}
	columns, targets, result := prepareRowScan(table)
	sqlReq := fmt.Sprintf("SELECT %s FROM %s WHERE id = $1", strings.Join(columns, ", "), table.Name)
	if err := c.db.QueryRowContext(ctx, sqlReq, itemID).Scan(targets...); err != nil {
		log.Printf("%+v", err)
		return nil, queryContextError(ctx, err)
	}
	return result.Interface(), nil
}

func getFilterParams(filter Filters, fieldName, name string, defaultValue interface{}) (string, interface{}, string, string) {
	var fName string
	if filter.Fields[fieldName].Flag {
		fName = fieldName
	} else if filter.Fields[name].Flag {
		fName = name
	}
	if fName == "" {
		return "", nil, "", ""
	}

	val := defaultValue
	if filter.Fields[fName].UseValue {
		val = filter.Fields[fName].Value
	}

	operand := OperandEqual
	postOperand := ""
	switch filter.Fields[fName].Operand {
	case OperandMore, OperandLess, OperandNotEqual:
		operand = filter.Fields[fName].Operand
	case OperandContains:
		operand = "LIKE '%' || "
		postOperand = " || '%'"
	case OperandIn:
		operand = "= ANY("
		postOperand = ")"
		switch v := val.(type) {
		case []int64:
			val = pq.Array(v)
		case []string:
			val = pq.Array(v)
		default:
			return "", nil, "", "wrong IN value"
		}
	}
	return fName, val, operand, postOperand
}

func resolveOrderColumns(table Table, fields []string) ([]string, error) {
	byColumn := make(map[string]string)
	byField := make(map[string]string)
	for _, column := range table.Columns {
		byColumn[strings.ToLower(column.Name)] = column.Name
		byField[strings.ToLower(column.FieldName)] = column.Name
	}
	for _, foreignKey := range table.FKeys {
		byColumn[strings.ToLower(foreignKey.ColumnName)] = foreignKey.ColumnName
		byField[strings.ToLower(foreignKey.FieldName)] = foreignKey.ColumnName
	}

	columns := make([]string, len(fields))
	for i, field := range fields {
		key := strings.ToLower(strings.TrimSpace(field))
		column, ok := byColumn[key]
		if !ok {
			column = byField[key]
		}
		if !isValidIdentifier(column) {
			return nil, fmt.Errorf("unknown order column %q", field)
		}
		columns[i] = column
	}
	return columns, nil
}

func (c *CORM) GetDataByValue(s interface{}, filter Filters, asMap bool) (interface{}, error) {
	return c.GetDataByValueContext(context.Background(), s, filter, asMap)
}

// GetDataByValueContext reads matching rows with the given context.
func (c *CORM) GetDataByValueContext(ctx context.Context, s interface{}, filter Filters, asMap bool) (interface{}, error) {
	if len(filter.Fields) == 0 {
		return nil, errors.New("no values")
	}
	table, err := c.GetTable(s)
	if err != nil {
		return nil, err
	}
	var maxLimit = 100000
	var names []string
	var fnames []string
	var wheres []string
	var wheresArgs []interface{}
	var offset string
	var order string
	var positionColumnName string
	var primaryKeyColumnName string
	indirect := reflect.ValueOf(table.Instance)

	p := 1
	for _, v := range table.Columns {
		names = append(names, v.Name)
		fnames = append(fnames, v.FieldName)
		if v.IsPosition {
			positionColumnName = v.Name
		}
		fName, val, operand, postOperand := getFilterParams(filter, v.FieldName, v.Name, v.Value)
		if fName == "" {
			continue
		}

		line := v.Name + " " + operand + " $" + strconv.Itoa(p) + postOperand

		wheres = append(wheres, line)
		wheresArgs = append(wheresArgs, val)
		p++
	}

	for i := 0; i < indirect.NumField(); i++ {
		if indirect.Field(i).Kind() != reflect.Ptr {
			continue
		}
		t := indirect.Type().Field(i)
		for _, v := range table.FKeys {
			if t.Name != v.FieldName {
				continue
			}
			name := v.ColumnName
			if v.IsNull {
				//TODO: for now int only
				name = fmt.Sprintf("COALESCE(%s, 0)", v.ColumnName)
			}
			names = append(names, name)
			fnames = append(fnames, v.FieldName)
			//TODO: for one key only for now
			primaryKeyColumnName = name
			/*if isNil(v.ColumnValue) || v.ColumnValue == "" || v.ColumnValue == 0 || v.ColumnValue == false {
				continue
			}*/
			fName, val, operand, postOperand := getFilterParams(filter, v.FieldName, name, v.ColumnValue)
			if fName == "" {
				continue
			}
			line := v.ColumnName + " " + operand + " $" + strconv.Itoa(p) + postOperand

			wheres = append(wheres, line)
			wheresArgs = append(wheresArgs, val)
			p++
		}
	}

	if len(wheres) == 0 && filter.Limit == 0 {
		return nil, errors.New("no search values")
	}

	if !filter.Count && len(filter.Order.Fields) > 0 {
		columns, err := resolveOrderColumns(table, filter.Order.Fields)
		if err != nil {
			return nil, err
		}
		desc := "ASC"
		if filter.Order.Desc {
			desc = "DESC"
		}

		order = fmt.Sprintf("ORDER BY %s %s ", strings.Join(columns, ", "), desc)
	} else if !asMap && (positionColumnName != "" || primaryKeyColumnName != "") {
		var args []string
		if primaryKeyColumnName != "" {
			args = append(args, primaryKeyColumnName)
		}
		if positionColumnName != "" {
			args = append(args, positionColumnName)
		}

		//TODO: now its just automatic way
		order = fmt.Sprintf("ORDER BY %s ", strings.Join(args, ", "))
	}

	if filter.Limit != 0 && filter.Limit < maxLimit {
		maxLimit = filter.Limit
	}
	if filter.Offset != 0 {
		offset = fmt.Sprintf("OFFSET %d", filter.Offset)
	}
	where := "WHERE "
	if len(wheres) == 0 {
		where = ""
	}
	sqlReq := fmt.Sprintf(
		`SELECT %s FROM %s %s %s LIMIT %d %s;`,
		strings.Join(names, ", "),
		table.Name,
		where+strings.Join(wheres, " AND "),
		order,
		maxLimit,
		offset,
	)
	if filter.Count {
		sqlReq = fmt.Sprintf(
			`SELECT %s FROM %s %s;`,
			"COUNT(*)",
			table.Name,
			where+strings.Join(wheres, " AND "),
		)
		var count int64
		err = c.db.QueryRowContext(ctx, sqlReq, wheresArgs...).Scan(&count)
		if err != nil {
			log.Println(sqlReq)
			log.Println(wheresArgs)
			log.Printf("%+v", err)
			return nil, queryContextError(ctx, err)
		}
		return []interface{}{count}, nil
	}

	results, err := c.db.QueryContext(ctx, sqlReq, wheresArgs...)
	if err != nil {
		log.Println(sqlReq)
		log.Println(wheresArgs)
		log.Printf("%+v", err)
		return nil, queryContextError(ctx, err)
	}
	defer results.Close()
	var res []interface{}
	var resMap = make(map[int64]interface{})
	var indexes = IndexesMap(fnames)
	for results.Next() {
		var ptrs = make([]interface{}, len(names))
		var idPtr reflect.Value
		newIndirect := reflect.New(indirect.Type()).Elem()
		for i := 0; i < newIndirect.NumField(); i++ {
			f := newIndirect.Field(i)
			t := newIndirect.Type().Field(i)
			if asMap && t.Name == "Id" && t.Type.Kind() == reflect.Int64 {
				idPtr = f.Addr()
			}
			tag, ok := t.Tag.Lookup("customsql")
			if !ok || tag == "" {
				continue
			}

			if f.Kind() == reflect.Ptr {
				for _, v := range table.FKeys {
					if t.Name != v.FieldName {
						continue
					}
					newValPkey := reflect.New(v.Type)
					f2 := newValPkey.Elem().FieldByName("Id")
					ptrs[indexes[v.FieldName]] = f2.Addr().Interface()
					f.Set(newValPkey)
				}
				continue
			}
			ptrs[indexes[t.Name]] = f.Addr().Interface()
		}
		err = results.Scan(ptrs...)
		if err != nil {
			log.Printf("%+v", err)
			return nil, queryContextError(ctx, err)
		}
		if asMap {
			resMap[idPtr.Elem().Int()] = newIndirect.Interface()
		} else {
			res = append(res, newIndirect.Interface())
		}
	}
	if err := results.Err(); err != nil {
		return nil, queryContextError(ctx, err)
	}
	if asMap {
		delete(resMap, 0)
		return resMap, nil
	}
	return res, nil
}

func positionColumn(table Table) (Column, bool) {
	for _, column := range table.Columns {
		if column.IsPosition {
			return column, true
		}
	}
	return Column{}, false
}

func positionParentIndex(table Table) (int, error) {
	index := -1
	for i, foreignKey := range table.FKeys {
		if foreignKey.IsNull {
			continue
		}
		if foreignKey.FieldName == "Parent" {
			return i, nil
		}
		index = i
	}
	if index == -1 {
		return 0, errors.New("no parent column for ordered rows")
	}
	return index, nil
}

func quoteSQLIdentifiers(names ...string) ([]string, error) {
	quoted := make([]string, len(names))
	for i, name := range names {
		if !isValidIdentifier(name) {
			return nil, fmt.Errorf("invalid SQL identifier %q", name)
		}
		// Match PostgreSQL's case folding for the model's unquoted names.
		quoted[i] = pq.QuoteIdentifier(strings.ToLower(name))
	}
	return quoted, nil
}

func (c *CORM) beginPositionUpdate(ctx context.Context) (*sql.Tx, error) {
	// A statement issued after waiting for the parent lock needs a fresh snapshot.
	tx, err := c.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return tx, queryContextError(ctx, err)
}

func queryContextError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if contextErr := ctx.Err(); contextErr != nil {
		// lib/pq can return query_canceled or database/sql can already have rolled back.
		var pgErr *pq.Error
		if errors.Is(err, sql.ErrTxDone) || (errors.As(err, &pgErr) && pgErr.Code == "57014") {
			return contextErr
		}
	}
	return err
}

func lockPositionParent(ctx context.Context, tx *sql.Tx, parent FKey, parentID interface{}) error {
	names, err := quoteSQLIdentifiers(parent.TableName, parent.TableColumnName)
	if err != nil {
		return err
	}
	tableName, key := names[0], names[1]
	query := "SELECT " + key + " FROM " + tableName + " WHERE " + key + " = $1 FOR NO KEY UPDATE"
	var lockedID int64
	err = tx.QueryRowContext(ctx, query, parentID).Scan(&lockedID)
	return queryContextError(ctx, err)
}

func (c *CORM) MovePosition(table Table) error {
	return c.MovePositionContext(context.Background(), table)
}

// MovePositionContext reorders a parent list in a transaction bound to ctx.
func (c *CORM) MovePositionContext(ctx context.Context, table Table) error {
	return c.updateOrderedRow(ctx, table, rowUpdate{})
}

func (c *CORM) updateOrderedRow(ctx context.Context, table Table, update rowUpdate) error {
	position, ok := positionColumn(table)
	newPosition, _ := position.Value.(int64)
	var id int64
	for _, column := range table.Columns {
		if column.Name == "id" {
			id, _ = column.Value.(int64)
			break
		}
	}
	if !ok || newPosition <= 0 || id == 0 {
		return errors.New("invalid position or row id")
	}
	parentIndex, err := positionParentIndex(table)
	if err != nil {
		return err
	}
	parent := table.FKeys[parentIndex]
	names, err := quoteSQLIdentifiers(table.Name, position.Name, parent.ColumnName)
	if err != nil {
		return err
	}
	tableName, positionName, parentName := names[0], names[1], names[2]

	tx, err := c.beginPositionUpdate(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var parentID int64
	findParent := "SELECT " + parentName + " FROM " + tableName + " WHERE id = $1"
	if err := tx.QueryRowContext(ctx, findParent, id).Scan(&parentID); err != nil {
		return queryContextError(ctx, err)
	}
	if err := lockPositionParent(ctx, tx, parent, parentID); err != nil {
		return err
	}

	var oldPosition int64
	findPosition := "SELECT " + positionName + " FROM " + tableName + " WHERE id = $1 AND " + parentName + " = $2 FOR UPDATE"
	if err := tx.QueryRowContext(ctx, findPosition, id, parentID).Scan(&oldPosition); err != nil {
		return queryContextError(ctx, err)
	}
	if oldPosition <= 0 {
		return errors.New("invalid stored position")
	}
	if oldPosition != newPosition {
		lower, upper, shift := newPosition, oldPosition, int64(1)
		if oldPosition < newPosition {
			lower, upper, shift = oldPosition, newPosition, -1
		}

		// Park the affected positions so immediate unique constraints allow a shift.
		park := "UPDATE " + tableName + " SET " + positionName + " = -" + positionName +
			" WHERE " + parentName + " = $1 AND " + positionName + " BETWEEN $2 AND $3"
		if _, err := tx.ExecContext(ctx, park, parentID, lower, upper); err != nil {
			return queryContextError(ctx, err)
		}
		reorder := "UPDATE " + tableName + " SET " + positionName +
			" = CASE WHEN id = $2 THEN $3::bigint ELSE -" + positionName + " + $4 END" +
			" WHERE " + parentName + " = $1 AND " + positionName + " BETWEEN $5 AND $6"
		if _, err := tx.ExecContext(ctx, reorder, parentID, id, newPosition, shift, -upper, -lower); err != nil {
			return queryContextError(ctx, err)
		}
	}

	if len(update.columns) > 0 {
		query, args, err := update.statement(table.Name)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, query, args...); err != nil {
			return queryContextError(ctx, err)
		}
	}
	return queryContextError(ctx, tx.Commit())
}

func (c *CORM) GetDB() *sql.DB {
	return c.db
}
func IndexesMap(slice []string) map[string]int {
	res := make(map[string]int, len(slice))
	for i, v := range slice {
		res[v] = i
	}
	return res
}
