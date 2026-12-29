package caching

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"iter"
	"runtime"
	"sync"
	"time"

	"github.com/PlakarKorp/kloset/caching/sqlite"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/resources"
)

type SQLState struct {
	db *sqlite.SQLiteCache

	// read hot queries
	getDeltaQ        *sql.Stmt
	getDeltasByTypeQ *sql.Stmt
	getAllDeltasQ    *sql.Stmt
	hasPackfileQ     *sql.Stmt
	hasColouredQ     *sql.Stmt
}

type SQLStateTx struct {
	tx    *sql.Tx
	cache *packfileIDCache

	putDeltaQ       *sql.Stmt
	putColouredQ    *sql.Stmt
	putPackfileQ    *sql.Stmt
	putPackfileRefQ *sql.Stmt
	getPackfileIDQ  *sql.Stmt

	delDeltaQ    *sql.Stmt
	delColouredQ *sql.Stmt
	delPackfileQ *sql.Stmt
}

// 64k packfiles is already a lot for a one-hour max checkpoint, and in memory
// this amounts to something like 6MB.
const cacheSz = 64 << 10

type packfileIDCache struct {
	m   map[objects.MAC]int64
	mtx sync.RWMutex
}

func newPackfileIDCache() *packfileIDCache {
	return &packfileIDCache{
		m:   map[objects.MAC]int64{},
		mtx: sync.RWMutex{},
	}
}

func (c *packfileIDCache) Get(mac objects.MAC) (int64, bool) {
	c.mtx.RLock()
	defer c.mtx.RUnlock()

	v, ok := c.m[mac]
	return v, ok
}

func (c *packfileIDCache) Put(mac objects.MAC, v int64) {
	c.mtx.Lock()
	defer c.mtx.Unlock()

	// we are above the threshold, just clear the map, sure we'll have a few
	// re-insert but that's fine.
	if len(c.m) >= cacheSz {
		clear(c.m)
	}

	c.m[mac] = v
}

func (c *packfileIDCache) Clear() {
	c.mtx.Lock()
	defer c.mtx.Unlock()

	clear(c.m)
}

var stateSchema = []string{
	`CREATE TABLE IF NOT EXISTS states (
		mac BLOB NOT NULL PRIMARY KEY,
		payload BLOB NOT NULL
	);`,

	`CREATE TABLE IF NOT EXISTS packfiles (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
		mac BLOB NOT NULL UNIQUE,
		state BLOB NULL,
		timestamp INTEGER NULL,
		deleted INTEGER NOT NULL DEFAULT 0
	);`,

	`CREATE INDEX IF NOT EXISTS packfiles_deleted
		ON packfiles(id) WHERE deleted = 1;`,

	`CREATE TABLE IF NOT EXISTS deltas (
		mac BLOB NOT NULL,
		type INTEGER NOT NULL,
		packfile_id INTEGER NOT NULL,
		offset INTEGER NOT NULL,
		length INTEGER NOT NULL,
		PRIMARY KEY(type, mac, packfile_id)
	) WITHOUT ROWID, STRICT;`,

	`CREATE TABLE IF NOT EXISTS coloured (
		mac BLOB NOT NULL,
		type INTEGER NOT NULL,
		timestamp INTEGER NOT NULL,
		UNIQUE(type, mac)
	);`,

	`CREATE TABLE IF NOT EXISTS configurations (
		key TEXT NOT NULL PRIMARY KEY,
		value BLOB NOT NULL,
		created_at INTEGER NOT NULL
	);`,
}

// Small scanner for objects.MAC so we avoid going through the []byte dance.
type macScanner struct{ dst *objects.MAC }

func (m macScanner) Scan(src any) error {
	b, ok := src.([]byte)
	if !ok {
		return fmt.Errorf("mac: incompatible type %T", src)
	}

	if len(b) != len(m.dst) {
		return fmt.Errorf("mac: wrong length %d expected %d", len(b), len(m.dst))
	}

	copy(m.dst[:], b)
	return nil
}

// We can't use the state own type because it's a circular dep.
type Blob struct {
	MAC      objects.MAC
	Type     resources.Type
	Packfile objects.MAC
	Offset   uint64
	Length   uint32
}

type ColouredBlob struct {
	MAC  objects.MAC
	Type resources.Type
	When time.Time
}

type Packfile struct {
	MAC       objects.MAC
	State     objects.MAC
	Timestamp time.Time
}

func NewSQLState(path string, ro bool) (_ *SQLState, err error) {
	db, err := sqlite.New(path, "state.db", &sqlite.Options{
		DeleteOnClose: false,
		Compressed:    true,
		ReadOnly:      ro,
		Shared:        true,
		Schema:        stateSchema,
	})
	if err != nil {
		return nil, err
	}

	self := SQLState{db: db}
	defer func() {
		if err != nil {
			self.closeStmts()
			db.Close()
		}
	}()

	if ro {
		// This should be ctx.MaxConcurrency, but this is an import cycle and
		// breaking it is out of the scope.
		db.SetMaxOpenConns(runtime.NumCPU())
		db.SetMaxIdleConns(runtime.NumCPU())

	}

	self.getDeltaQ, err = db.Prepare(`SELECT d.mac, d.type, p.mac, d.offset, d.length
				FROM deltas d
				INNER JOIN packfiles p ON p.id = d.packfile_id
				WHERE d.mac = ? AND d.type = ?;`)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare getDelta query %w", err)
	}

	self.getDeltasByTypeQ, err = db.Prepare(`SELECT d.mac, d.type, p.mac, d.offset, d.length
				FROM deltas d
				INNER JOIN packfiles p ON p.id = d.packfile_id
				WHERE d.type = ?;`)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare getDeltasByType query %w", err)
	}

	self.getAllDeltasQ, err = db.Prepare(`SELECT d.mac, d.type, p.mac, d.offset, d.length FROM deltas d
				INNER JOIN packfiles p ON p.id = d.packfile_id;`)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare getAllDeltas query %w", err)
	}

	self.hasPackfileQ, err = db.Prepare("SELECT 1 FROM packfiles WHERE mac = ?;")
	if err != nil {
		return nil, fmt.Errorf("failed to prepare hasPackfile query %w", err)
	}

	self.hasColouredQ, err = db.Prepare("SELECT 1 FROM coloured WHERE mac = ? AND type = ? LIMIT 1;")
	if err != nil {
		return nil, fmt.Errorf("failed to prepare hasColoured query %w", err)
	}

	return &self, nil
}

func (c *SQLState) Begin() (*SQLStateTx, error) {
	tx, err := c.db.Begin()
	if err != nil {
		return nil, fmt.Errorf("SQLState failed to begin transaction %w", err)
	}

	st := &SQLStateTx{tx: tx, cache: newPackfileIDCache()}
	st.putDeltaQ, err = tx.Prepare("INSERT OR IGNORE INTO deltas(mac, type, packfile_id, offset, length) VALUES(?, ?, ?, ?, ?);")
	if err != nil {
		tx.Rollback()
		return nil, fmt.Errorf("failed to prepare putDelta query %w", err)
	}

	st.putColouredQ, err = tx.Prepare("INSERT OR IGNORE INTO coloured(mac, type, timestamp) VALUES(?, ?, ?)")
	if err != nil {
		tx.Rollback()
		return nil, fmt.Errorf("failed to prepare putColoured query %w", err)
	}

	st.putPackfileRefQ, err = tx.Prepare("INSERT OR IGNORE INTO packfiles(mac) VALUES(?);")
	if err != nil {
		tx.Rollback()
		return nil, fmt.Errorf("failed to prepare putPackfileRef query %w", err)
	}

	st.putPackfileQ, err = tx.Prepare(`INSERT INTO packfiles(mac, state, timestamp) VALUES(?, ?, ?)
									   ON CONFLICT(mac) DO UPDATE
											SET state = excluded.state, timestamp = excluded.timestamp
									   WHERE packfiles.state IS NULL;`)
	if err != nil {
		tx.Rollback()
		return nil, fmt.Errorf("failed to prepare putPackfile query %w", err)
	}

	st.getPackfileIDQ, err = tx.Prepare("SELECT id FROM packfiles WHERE mac = ?; ")
	if err != nil {
		tx.Rollback()
		return nil, fmt.Errorf("failed to prepare getPackfileID query %w", err)
	}

	st.delDeltaQ, err = tx.Prepare(`DELETE FROM deltas
									WHERE mac = ? AND type = ? AND packfile_id =
									(SELECT id FROM packfiles WHERE mac = ?);`)
	if err != nil {
		tx.Rollback()
		return nil, fmt.Errorf("failed to prepare delDelta query %w", err)
	}

	st.delColouredQ, err = tx.Prepare("DELETE FROM coloured WHERE mac = ? AND type = ?;")
	if err != nil {
		tx.Rollback()
		return nil, fmt.Errorf("failed to prepare delColoured query %w", err)
	}

	st.delPackfileQ, err = tx.Prepare("UPDATE packfiles SET deleted = 1 WHERE mac = ?;")

	if err != nil {
		tx.Rollback()
		return nil, fmt.Errorf("failed to prepare delPackfile query %w", err)
	}

	return st, nil
}

func (st *SQLStateTx) PutState(stateID objects.MAC, data []byte) error {
	_, err := st.tx.Exec("INSERT INTO states(mac, payload) VALUES(?, ?)", stateID[:], data)
	return err
}

func (st *SQLStateTx) HasState(stateID objects.MAC) (bool, error) {
	query := "SELECT 1 FROM states WHERE mac = ? LIMIT 1;"
	var dummy int
	err := st.tx.QueryRow(query, stateID[:]).Scan(&dummy)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}

		return false, err
	}

	return true, nil
}

func (st *SQLStateTx) PutDelta(blobType resources.Type, blobMAC, packfileMAC objects.MAC, offset uint64, length uint32) error {
	var id int64
	if v, ok := st.cache.Get(packfileMAC); ok {
		id = v
	} else {
		if _, err := st.putPackfileRefQ.Exec(packfileMAC[:]); err != nil {
			return err
		}

		if err := st.getPackfileIDQ.QueryRow(packfileMAC[:]).Scan(&id); err != nil {
			return err
		}

		st.cache.Put(packfileMAC, id)
	}

	_, err := st.putDeltaQ.Exec(blobMAC[:], blobType, id, offset, length)

	return err
}

func (st *SQLStateTx) PutColoured(blobType resources.Type, blobMAC objects.MAC, when time.Time) error {
	_, err := st.putColouredQ.Exec(blobMAC[:], blobType, when.UnixNano())
	return err
}

func (st *SQLStateTx) PutPackfile(packfileMAC, stateMAC objects.MAC, timestamp time.Time) error {
	_, err := st.putPackfileQ.Exec(packfileMAC[:], stateMAC[:], timestamp.UnixNano())
	return err
}

func (st *SQLStateTx) DelDelta(blobType resources.Type, blobMAC, packfileMAC objects.MAC) error {
	_, err := st.delDeltaQ.Exec(blobMAC[:], blobType, packfileMAC[:])
	return err
}

func (st *SQLStateTx) DelColoured(blobType resources.Type, blobMAC objects.MAC) error {
	_, err := st.delColouredQ.Exec(blobMAC[:], blobType)
	return err
}

func (st *SQLStateTx) DelPackfile(packfileMAC objects.MAC) error {
	_, err := st.delPackfileQ.Exec(packfileMAC[:])
	return err
}

func (st *SQLStateTx) Rollback() error {
	st.cache.Clear()
	return st.tx.Rollback()
}

func (st *SQLStateTx) Commit() error {
	// Allright, we have collected all our packfiles to be deleted (if any).
	// We can now use that to do a one pass deletion of all their blobs, saving
	// us an index on deltas(packfile_id).
	query := "DELETE FROM deltas WHERE packfile_id IN (SELECT id FROM packfiles WHERE deleted=1);"
	if _, err := st.tx.Exec(query); err != nil {
		return fmt.Errorf("failed to cascade delete deltas from packfiles %w", err)
	}

	// now we can delete the soft deleted packfiles.
	query = "DELETE FROM packfiles WHERE deleted=1;"
	if _, err := st.tx.Exec(query); err != nil {
		return fmt.Errorf("failed to delete packfiles %w", err)
	}

	// Clear our cache in case the TX is re-used.
	st.cache.Clear()
	return st.tx.Commit()
}

func (c *SQLState) GetState(stateID objects.MAC) ([]byte, error) {
	query := "SELECT payload FROM states WHERE mac = ? LIMIT 1;"
	var payload []byte
	err := c.db.QueryRow(query, stateID[:]).Scan(&payload)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}

		return nil, err
	}

	return payload, nil
}

func (c *SQLState) GetLatestState() (objects.MAC, error) {
	query := "SELECT mac FROM states ORDER BY ROWID DESC LIMIT 1"
	var mac objects.MAC
	err := c.db.QueryRow(query).Scan(macScanner{&mac})
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return objects.NilMac, nil
		}

		return objects.NilMac, err
	}

	return mac, nil
}

func (c *SQLState) GetStates() (map[objects.MAC][]byte, error) {
	query := "SELECT mac, payload FROM states;"

	rows, err := c.db.Query(query)
	if err != nil {
		return nil, err
	}

	defer rows.Close()

	result := make(map[objects.MAC][]byte)
	for rows.Next() {
		var mac objects.MAC
		var payload []byte

		if err := rows.Scan(macScanner{&mac}, &payload); err != nil {
			return nil, err
		}

		result[mac] = payload
	}

	return result, rows.Err()
}

func (c *SQLState) DelState(stateID objects.MAC) error {
	_, err := c.db.Exec("DELETE FROM states WHERE mac = ?;", stateID[:])

	return err
}

// Internal helper, the layout of the query must follow the Scan obviously
func (c *SQLState) getDeltas(query *sql.Stmt, args ...any) iter.Seq2[Blob, error] {
	return func(yield func(Blob, error) bool) {
		rows, err := query.Query(args...)
		if err != nil {
			// We can't proceed here. Ideally this should be pre-iteration.
			yield(Blob{}, err)
			return
		}

		// Normalize in memory, before yielding to avoid deadlocks in sqlite.
		result := make([]Blob, 0)
		for rows.Next() {
			b := Blob{}

			if err := rows.Scan(macScanner{&b.MAC}, &b.Type, macScanner{&b.Packfile}, &b.Offset, &b.Length); err != nil {
				if !yield(Blob{}, err) {
					rows.Close()
					return
				}

				continue
			}

			result = append(result, b)
		}
		rows.Close()

		// partial result let the consummer choose to continue or not.
		if err := rows.Err(); err != nil {
			if !yield(Blob{}, err) {
				return
			}
		}

		for _, b := range result {
			if !yield(b, nil) {
				return
			}
		}
	}
}

func (c *SQLState) GetDelta(blobType resources.Type, blobMAC objects.MAC) iter.Seq2[Blob, error] {
	return c.getDeltas(c.getDeltaQ, blobMAC[:], blobType)
}

func (c *SQLState) GetDeltasByType(blobType resources.Type) iter.Seq2[Blob, error] {
	return c.getDeltas(c.getDeltasByTypeQ, blobType)
}

func (c *SQLState) GetDeltas() iter.Seq2[Blob, error] {
	return c.getDeltas(c.getAllDeltasQ)
}

func (c *SQLState) HasColoured(blobType resources.Type, blobMAC objects.MAC) (bool, error) {
	var dummy int
	err := c.hasColouredQ.QueryRow(blobMAC[:], blobType).Scan(&dummy)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}

		return false, err
	}

	return true, nil
}

func (c *SQLState) getColouredEntries(query string, args ...any) iter.Seq2[ColouredBlob, error] {
	return func(yield func(ColouredBlob, error) bool) {

		rows, err := c.db.Query(query, args...)
		if err != nil {
			// We can't proceed here. Ideally this should be pre-iteration.
			yield(ColouredBlob{}, err)
			return
		}

		// Normalize in memory, before yielding to avoid deadlocks in sqlite.
		result := make([]ColouredBlob, 0)
		for rows.Next() {
			cb := ColouredBlob{}
			var when int64

			if err := rows.Scan(macScanner{&cb.MAC}, &cb.Type, &when); err != nil {
				if !yield(ColouredBlob{}, err) {
					rows.Close()
					return
				}

				continue
			}

			cb.When = time.Unix(0, when)

			result = append(result, cb)
		}
		rows.Close()

		// partial result let the consummer choose to continue or not.
		if err := rows.Err(); err != nil {
			if !yield(ColouredBlob{}, err) {
				return
			}
		}

		for _, cb := range result {
			if !yield(cb, nil) {
				return
			}
		}
	}
}

func (c *SQLState) GetColouredEntries() iter.Seq2[ColouredBlob, error] {
	query := "SELECT mac, type, timestamp FROM coloured ;"
	return c.getColouredEntries(query)
}

func (c *SQLState) GetColouredEntriesByType(blobType resources.Type) iter.Seq2[ColouredBlob, error] {
	query := "SELECT mac, type, timestamp FROM coloured WHERE type = ?;"
	return c.getColouredEntries(query, blobType)
}

func (c *SQLState) HasPackfile(packfileMAC objects.MAC) (bool, error) {
	var dummy int
	err := c.hasPackfileQ.QueryRow(packfileMAC[:]).Scan(&dummy)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}

		return false, err
	}

	return true, nil
}

func (c *SQLState) GetPackfiles() iter.Seq2[Packfile, error] {
	return func(yield func(Packfile, error) bool) {
		// Rows without a state are placeholders for deltas whose packfile entry
		// was never ingested.
		query := "SELECT p.mac, p.state, p.timestamp FROM packfiles p WHERE p.state IS NOT NULL;"

		rows, err := c.db.Query(query)
		if err != nil {
			yield(Packfile{}, err)
			return
		}

		// Normalize in memory, before yielding to avoid deadlocks in sqlite.
		result := make([]Packfile, 0)
		for rows.Next() {
			p := Packfile{}
			var t int64

			if err := rows.Scan(macScanner{&p.MAC}, macScanner{&p.State}, &t); err != nil {
				if !yield(Packfile{}, err) {
					rows.Close()
					return
				}

				continue
			}

			p.Timestamp = time.Unix(0, t)
			result = append(result, p)
		}
		rows.Close()

		// partial result let the consummer choose to continue or not.
		if err := rows.Err(); err != nil {
			if !yield(Packfile{}, err) {
				return
			}
		}

		for _, p := range result {
			if !yield(p, nil) {
				return
			}
		}
	}
}

// Configuration handling
func (st *SQLStateTx) PutConfiguration(key string, value []byte, timestamp time.Time) error {
	_, err := st.tx.Exec(`INSERT INTO configurations(key, value, created_at) VALUES(?, ?, ?)
						  ON CONFLICT(key)
						  DO UPDATE SET value = excluded.value, created_at = excluded.created_at
						  WHERE excluded.created_at > configurations.created_at;`,
		key, value, timestamp.UnixNano())
	return err
}

func (c *SQLState) GetConfiguration(key string) ([]byte, bool, error) {
	query := "SELECT value FROM configurations WHERE key = ?"
	var value []byte
	if err := c.db.QueryRow(query, key).Scan(&value); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, nil
		}
		return nil, false, err
	}

	return value, true, nil
}

func (c *SQLState) Close() error {
	c.closeStmts()
	return c.db.Close()
}

func (c *SQLState) closeStmts() {
	for _, stmt := range []*sql.Stmt{
		c.getDeltaQ, c.getDeltasByTypeQ, c.getAllDeltasQ, c.hasPackfileQ,
		c.hasColouredQ,
	} {
		if stmt != nil {
			stmt.Close()
		}
	}
}

// Limits for BuildDeltaFilter: start at 2 MiB (about 1.6M deltas) and grow
// 4x at a time up to 128 MiB (about 107M deltas).
const (
	deltaFilterMinSize  = 2 << 20
	deltaFilterMaxSize  = 128 << 20
	deltaFilterPageSize = 4096
)

var ErrDeltaFilterTooLarge = errors.New("too many deltas for a blob filter")

// BuildDeltaFilter returns a filter of every delta in the state cache at the
// time of the call. Deltas inserted later are not in it, so it may only be
// trusted for deltas the caller tracks by other means.
//
// It starts over with a larger filter whenever the deltas exceed what the
// current one takes at `blobFilterBitsPerEntry'. It reads the table in short
// pages so that the single connection of a read-write cache is never held
// for long.
func (c *SQLState) BuildDeltaFilter(ctx context.Context) (*BlobFilter, error) {
sizes:
	for size := uint64(deltaFilterMinSize); size <= deltaFilterMaxSize; size *= 4 {
		bf := NewBlobFilter(size)
		capacity := bf.Bits() / blobFilterBitsPerEntry

		var cur deltaCursor
		for {
			if err := ctx.Err(); err != nil {
				return nil, err
			}

			n, err := c.addDeltaPage(ctx, bf, &cur)
			if err != nil {
				return nil, err
			}

			if bf.Count() > capacity {
				continue sizes
			}
			if n < deltaFilterPageSize {
				return bf, nil
			}
		}
	}
	return nil, ErrDeltaFilterTooLarge
}

// Key of the last delta read, after which the next page starts.
type deltaCursor struct {
	typ     int64
	mac     objects.MAC
	pid     int64
	started bool
}

// Add the page of deltas following `cur' to `bf', advance `cur' and return
// the number of deltas read. The rows are closed before returning so that
// the connection is free between pages.
func (c *SQLState) addDeltaPage(ctx context.Context, bf *BlobFilter, cur *deltaCursor) (int, error) {
	var rows *sql.Rows
	var err error
	if !cur.started {
		rows, err = c.db.QueryContext(ctx, `SELECT type, mac, packfile_id FROM deltas
			ORDER BY type, mac, packfile_id LIMIT ?`, deltaFilterPageSize)
	} else {
		rows, err = c.db.QueryContext(ctx, `SELECT type, mac, packfile_id FROM deltas
			WHERE (type, mac, packfile_id) > (?, ?, ?)
			ORDER BY type, mac, packfile_id LIMIT ?`,
			cur.typ, cur.mac[:], cur.pid, deltaFilterPageSize)
	}
	if err != nil {
		return 0, fmt.Errorf("delta filter: query deltas: %w", err)
	}
	defer rows.Close()

	n := 0
	for rows.Next() {
		if err := rows.Scan(&cur.typ, macScanner{&cur.mac}, &cur.pid); err != nil {
			return 0, fmt.Errorf("delta filter: scan delta: %w", err)
		}
		bf.Add(resources.Type(cur.typ), cur.mac)
		n++
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("delta filter: read deltas: %w", err)
	}
	cur.started = true
	return n, nil
}
