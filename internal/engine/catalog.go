package engine

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"

	"github.com/Eljo-M/chronosql/internal/storage"
	"github.com/Eljo-M/chronosql/internal/types"
)

// IndexMeta holds persisted metadata for a B+Tree index.
type IndexMeta struct {
	Name       string         `json:"name"`
	TableName  string         `json:"table_name"`
	ColumnName string         `json:"column_name"`
	RootPageID storage.PageID `json:"root_page_id"`
	Unique     bool           `json:"unique"`
}

// TableMeta holds persisted schema, heap page chain, and index metadata for a table.
type TableMeta struct {
	Name      string            `json:"name"`
	Columns   []types.ColumnDef `json:"columns"`
	HeapPages []storage.PageID  `json:"heap_pages"`
	Indexes   []IndexMeta       `json:"indexes"`
}

type catalogDiskState struct {
	Tables []*TableMeta `json:"tables"`
}

type liveIndex struct {
	meta IndexMeta
	tree *storage.BPlusTree
}

type liveTable struct {
	meta           *TableMeta
	schema         types.Schema
	indexes        map[string]*liveIndex // indexName(lower) -> liveIndex
	indexesByCol   map[string]*liveIndex // colName(lower) -> liveIndex
	rowCount       int
	distinctSample map[string]map[string]struct{}
	minVals        map[string]types.Value
	maxVals        map[string]types.Value
}

func newLiveTable(meta *TableMeta) *liveTable {
	return &liveTable{
		meta:           meta,
		schema:         types.Schema{Columns: meta.Columns},
		indexes:        make(map[string]*liveIndex),
		indexesByCol:   make(map[string]*liveIndex),
		distinctSample: make(map[string]map[string]struct{}),
		minVals:        make(map[string]types.Value),
		maxVals:        make(map[string]types.Value),
	}
}

func (lt *liveTable) updateStatsOnInsert(row types.Row) {
	lt.rowCount++
	for i, col := range lt.schema.Columns {
		if i >= len(row) || row[i].IsNull() {
			continue
		}
		cname := strings.ToLower(col.Name)
		v := row[i]

		// Track min/max for range selectivity estimation.
		if curMin, ok := lt.minVals[cname]; !ok || types.Compare(v, curMin) < 0 {
			lt.minVals[cname] = v
		}
		if curMax, ok := lt.maxVals[cname]; !ok || types.Compare(v, curMax) > 0 {
			lt.maxVals[cname] = v
		}

		// Track distinct values (capped set for bounded memory on 100k+ tables).
		if col.PrimaryKey {
			continue
		}
		ds := lt.distinctSample[cname]
		if ds == nil {
			ds = make(map[string]struct{})
			lt.distinctSample[cname] = ds
		}
		if len(ds) < 4096 {
			ds[v.String()] = struct{}{}
		}
	}
}

func (lt *liveTable) distinctCount(colName string) int {
	lower := strings.ToLower(colName)
	for _, c := range lt.schema.Columns {
		if strings.ToLower(c.Name) == lower && c.PrimaryKey {
			if lt.rowCount > 0 {
				return lt.rowCount
			}
			return 1
		}
	}
	if ds, ok := lt.distinctSample[lower]; ok && len(ds) > 0 {
		return len(ds)
	}
	if lt.rowCount > 0 {
		return lt.rowCount / 4
	}
	return 1
}

func saveCatalog(dir string, tables map[string]*liveTable) error {
	state := catalogDiskState{
		Tables: make([]*TableMeta, 0, len(tables)),
	}
	for _, lt := range tables {
		// Sync current root PageIDs from live B+Trees before persisting.
		idxs := make([]IndexMeta, 0, len(lt.indexes))
		for _, li := range lt.indexes {
			li.meta.RootPageID = li.tree.RootPageID()
			idxs = append(idxs, li.meta)
		}
		lt.meta.Indexes = idxs
		state.Tables = append(state.Tables, lt.meta)
	}
	raw, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	tmpPath := filepath.Join(dir, "catalog.json.tmp")
	finalPath := filepath.Join(dir, "catalog.json")
	if err := os.WriteFile(tmpPath, raw, 0644); err != nil {
		return err
	}
	return os.Rename(tmpPath, finalPath)
}

func loadCatalog(dir string) (*catalogDiskState, error) {
	path := filepath.Join(dir, "catalog.json")
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return &catalogDiskState{}, nil
	}
	if err != nil {
		return nil, err
	}
	var state catalogDiskState
	if err := json.Unmarshal(raw, &state); err != nil {
		return nil, err
	}
	return &state, nil
}
