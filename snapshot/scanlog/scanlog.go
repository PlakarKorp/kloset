package scanlog

import (
	"database/sql"
	"errors"
	"fmt"
	"iter"
	"path"

	"github.com/PlakarKorp/kloset/caching/sqlite"
	"github.com/PlakarKorp/kloset/objects"
)

type EntryKind int
type PathMACKind int

const (
	KindDirectory EntryKind = 1
	KindFile      EntryKind = 2
)

const (
	KindError PathMACKind = 1
	KindXattr PathMACKind = 2
)

type ScanBatch struct {
	db	*sqlite.SQLiteCache
	recs	[]batchRec
	pmRecs	[]pathMACRec
}

type batchRec struct {
	kind    EntryKind
	path    string
	ctype   string
	mac     objects.MAC
	payload []byte
	summary []byte
}

type pathMACRec struct {
	kind	PathMACKind
	path	string
	mac	objects.MAC
}

type ScanLog struct {
	db *sqlite.SQLiteCache

	// prepared statements for hotest queries
	listPathnamesAscQ     *sql.Stmt
	listPathnamesDescQ    *sql.Stmt
	countDirectPathnamesQ *sql.Stmt
}

func New(path string) (_ *ScanLog, err error) {
	db, err := sqlite.New(path, "scanlog", &sqlite.Options{
		DeleteOnClose: true,
		Compressed:    true,
		Schema:        scanlogSchema,
	})

	if err != nil {
		return nil, err
	}

	self := &ScanLog{
		db: db,
	}
	defer func() {
		if err != nil {
			self.Close()
		}
	}()

	self.listPathnamesAscQ, err = self.db.Prepare(`SELECT kind, path, payload, summary
		FROM entries
		WHERE parent = ? AND parent != path
		ORDER BY path ASC`)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare listPathnamesAsc %w", err)
	}

	self.listPathnamesDescQ, err = self.db.Prepare(`SELECT kind, path, payload, summary
		FROM entries
		WHERE parent = ? AND parent != path
		ORDER BY path DESC`)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare listPathnamesDesc %w", err)
	}

	self.countDirectPathnamesQ, err = self.db.Prepare(`SELECT COUNT(1)
		FROM pathmacs
		WHERE kind = ? AND parent = ? AND parent != path`)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare countDirectPathanemes %w", err)
	}

	return self, nil
}

func (s *ScanLog) SetMaxConn(n int) {
	s.db.SetMaxOpenConns(n)
	s.db.SetMaxIdleConns(n)
}

var scanlogSchema = []string{
	`CREATE TABLE IF NOT EXISTS entries (
		kind    INTEGER NOT NULL, -- 1 = dir, 2 = file
		path    TEXT    NOT NULL,
		parent  TEXT    NOT NULL,
		ctype 	TEXT,
		mac     BLOB 	NOT NULL,
		payload BLOB    NOT NULL,
		summary BLOB,
		PRIMARY KEY (path, kind)
	) WITHOUT ROWID;`,

	`CREATE INDEX IF NOT EXISTS entries_parent_idx
	ON entries(parent);`,

	`CREATE TABLE IF NOT EXISTS pathmacs (
		kind    INTEGER NOT NULL, -- 1 = errors, 2 = xattr
		path    TEXT NOT NULL PRIMARY KEY,
		parent  TEXT NOT NULL,
		mac     BLOB NOT NULL
	) WITHOUT ROWID;`,

	`CREATE INDEX IF NOT EXISTS pathmacs_parent_idx
	ON pathmacs(kind, parent, path);`,
}

func (s *ScanLog) Close() error {
	for _, stmt := range []*sql.Stmt{
		s.listPathnamesAscQ, s.listPathnamesDescQ, s.countDirectPathnamesQ,
	} {
		if stmt != nil {
			stmt.Close()
		}
	}

	return s.db.Close()
}

func (s *ScanLog) PutDirectory(p string, mac objects.MAC, payload []byte) error {
	return s.put(KindDirectory, p, "", mac, payload, nil)
}

func (s *ScanLog) PutFile(p string, ctype string, mac objects.MAC, payload []byte, summary []byte) error {
	return s.put(KindFile, p, ctype, mac, payload, summary)
}

func (s *ScanLog) put(kind EntryKind, p string, ctype string, mac objects.MAC, payload []byte, summary []byte) error {
	parent := path.Dir(p)
	storedPayload := s.db.Encode(payload)
	storedSummary := summary
	if storedSummary != nil {
		storedSummary = s.db.Encode(summary)
	}

	_, err := s.db.Exec(
		`INSERT OR REPLACE INTO entries (kind, path, parent, ctype, mac, payload, summary) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		int(kind), p, parent, ctype, mac[:], storedPayload, storedSummary,
	)
	return err
}

// PutDirectorySummary adds the summary to the directory entry
// associated with p.  It is an error to call this *before*
// PutDirectory.
func (s *ScanLog) PutDirectorySummary(p string, payload []byte) error {
	payload = s.db.Encode(payload)

	row := s.db.QueryRow(`
UPDATE entries SET summary = ?
 WHERE path = ? AND kind = 1
RETURNING TRUE
`,
		payload, p)

	var found bool
	if err := row.Scan(&found); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("directory %q not found", p)
		}
		return err
	}
	return nil
}

func (s *ScanLog) GetDirectory(p string) ([]byte, error) {
	return s.get(KindDirectory, p)
}

func (s *ScanLog) GetFile(p string) ([]byte, error) {
	return s.get(KindFile, p)
}

// Has reports whether the scan recorded p is a directory or a file.
func (s *ScanLog) Has(p string) (ret bool, err error) {
	err = s.db.QueryRow(
		`SELECT true FROM entries WHERE path = ? AND kind IN (?, ?) LIMIT 1`,
		p, int(KindDirectory), int(KindFile),
	).Scan(&ret)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	if err != nil {
		return false, err
	}
	return
}

func (s *ScanLog) get(kind EntryKind, p string) ([]byte, error) {
	var stored []byte
	err := s.db.QueryRow(
		`SELECT payload FROM entries WHERE kind = ? AND path = ?`,
		int(kind), p,
	).Scan(&stored)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}

	payload, err := s.db.Decode(stored)
	if err != nil {
		return nil, err
	}
	return payload, nil
}

func (s *ScanLog) NewBatch() *ScanBatch {
	return &ScanBatch{db: s.db}
}

func (b *ScanBatch) PutDirectory(p string, mac objects.MAC, payload []byte) error {
	return b.put(KindDirectory, p, "", mac, payload, nil)
}

func (b *ScanBatch) PutFile(p, ctype string, mac objects.MAC, payload []byte, summary []byte) error {
	return b.put(KindFile, p, ctype, mac, payload, summary)
}

// Queue an Entry row that will be committed in the same transaction as batch's entries.
func (b *ScanBatch) put(kind EntryKind, p string, ctype string, mac objects.MAC, payload []byte, summary []byte) error {
	storedPayload := b.db.Encode(payload)
	storedSummary := summary
	if summary != nil {
		storedSummary = b.db.Encode(summary)
	}
	b.recs = append(b.recs, batchRec{
		kind:    kind,
		path:    p,
		ctype:   ctype,
		mac:     mac,
		payload: storedPayload,
		summary: storedSummary,
	})
	return nil
}

// Queue a PathMAC row that will be committed in the same transaction as batch's entries.
func (b *ScanBatch) PutPathMAC(kind PathMACKind, p string, mac objects.MAC) error {
	b.pmRecs = append(b.pmRecs, pathMACRec{
		kind:	kind,
		path:	p,
		mac: mac,
	})
	return nil
}

// Return how many rows are in the current batch.
func (b *ScanBatch) Count() uint32 {
	return uint32(len(b.recs) + len(b.pmRecs))
}

func (b *ScanBatch) Commit() error {
	if b.Count() == 0 {
		return nil
	}

	tx, err := b.db.Begin()
	if err != nil {
		return err
	}

	if len(b.recs) > 0 {
		stmt, err := tx.Prepare(`INSERT OR REPLACE INTO entries (kind, path, parent, ctype, mac, payload, summary) VALUES (?, ?, ?, ?, ?, ?, ?)`)
		if err != nil {
			_ = tx.Rollback()
			return err
		}
		defer stmt.Close()

		for _, rec := range b.recs {
			parent := path.Dir(rec.path)
			if _, err := stmt.Exec(int(rec.kind), rec.path, parent, rec.ctype, rec.mac[:], rec.payload, rec.summary); err != nil {
				_ = tx.Rollback()
				return err
			}
		}
	}

	if len(b.pmRecs) > 0 {
		pmStmt, err := tx.Prepare(`INSERT OR REPLACE INTO pathmacs (kind, path, parent, mac) VALUES (?, ?, ?, ?)`)
		if err != nil {
			_ = tx.Rollback()
			return err
		}
		defer pmStmt.Close()

		for _, rec := range b.pmRecs {
			parent := path.Dir(rec.path)
			if _, err := pmStmt.Exec(int(rec.kind), rec.path, parent, rec.mac[:]); err != nil {
				_ = tx.Rollback()
				return err
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	b.recs = nil
	b.pmRecs = nil
	return nil
}

type Entry struct {
	Kind    EntryKind
	Ctype   string
	MAC     objects.MAC
	Path    string
	Payload []byte
	Summary []byte
}

func (s *ScanLog) list(kind EntryKind, prefix string, reverse bool, withEntry bool) iter.Seq2[*Entry, error] {
	return func(yield func(*Entry, error) bool) {
		hi := prefix + string([]byte{0xFF})

		order := "ASC"
		if reverse {
			order = "DESC"
		}

		var query string
		if !withEntry {
			query = `
		SELECT kind, path, ctype, mac
		FROM entries
		WHERE path >= ? AND path < ?
		`
		} else {
			query = `
		SELECT kind, path, ctype, mac, payload
		FROM entries
		WHERE path >= ? AND path < ?
		`
		}
		args := []any{prefix, hi}

		if kind != 0 {
			query += ` AND kind = ?`
			args = append(args, int(kind))
		}

		query += ` ORDER BY path ` + order

		rows, err := s.db.Query(query, args...)
		if err != nil {
			yield(nil, err)
			return
		}
		defer rows.Close()

		for rows.Next() {
			var kInt int
			var p string
			var ctype string
			var mac []byte
			var payload []byte
			var storedPayload []byte

			if !withEntry {
				if err := rows.Scan(&kInt, &p, &ctype, &mac); err != nil {
					yield(nil, err)
					return
				}
			} else {
				if err := rows.Scan(&kInt, &p, &ctype, &mac, &storedPayload); err != nil {
					yield(nil, err)
					return
				}
				payload, err = s.db.Decode(storedPayload)
				if err != nil {
					yield(nil, err)
					return
				}
			}

			if !yield(&Entry{
				Kind:    EntryKind(kInt),
				Path:    p,
				Ctype:   ctype,
				MAC:     objects.MAC(mac[:]),
				Payload: payload,
			}, nil) {
				return
			}
		}

		if err := rows.Err(); err != nil {
			yield(nil, err)
			return
		}
	}
}

func (s *ScanLog) ListPathnames(prefix string, reverse bool) iter.Seq2[*Entry, error] {
	return s.list(0, prefix, reverse, false)
}

func (s *ScanLog) ListPathnameEntries(prefix string, reverse bool) iter.Seq2[*Entry, error] {
	return s.list(0, prefix, reverse, true)
}

func (s *ScanLog) ListDirectPathnames(parent string, reverse bool) iter.Seq2[*Entry, error] {
	return func(yield func(*Entry, error) bool) {
		query := s.listPathnamesAscQ
		if reverse {
			query = s.listPathnamesDescQ
		}

		args := []any{parent}

		rows, err := query.Query(args...)
		if err != nil {
			yield(nil, err)
			return
		}
		defer rows.Close()

		for rows.Next() {
			var k int
			var p string
			var storedPayload []byte
			var storedSummary []byte
			if err := rows.Scan(&k, &p, &storedPayload, &storedSummary); err != nil {
				yield(nil, err)
				return
			}

			payload, err := s.db.Decode(storedPayload)
			if err != nil {
				yield(nil, err)
				return
			}

			var summary []byte
			if storedSummary != nil {
				summary, err = s.db.Decode(storedSummary)
				if err != nil {
					yield(nil, err)
					return
				}
			}

			if !yield(&Entry{
				Kind:    EntryKind(k),
				Path:    p,
				Payload: payload,
				Summary: summary,
			}, nil) {
				return
			}
		}

		if err := rows.Err(); err != nil {
			yield(nil, err)
			return
		}
	}
}

type PathMACEntry struct {
	Path string
	MAC  objects.MAC
}

func (s *ScanLog) PutPathMAC(kind PathMACKind, p string, mac objects.MAC) error {
	parent := path.Dir(p)
	_, err := s.db.Exec(
		`INSERT OR REPLACE INTO pathmacs (kind, path, parent, mac) VALUES (?, ?, ?, ?)`,
		kind, p, parent, mac[:],
	)
	return err
}

func (s *ScanLog) GetPathMAC(kind PathMACKind, p string) (objects.MAC, error) {
	var stored []byte
	err := s.db.QueryRow(
		`SELECT mac FROM pathmacs WHERE kind = ? AND path = ?`,
		kind, p,
	).Scan(&stored)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return objects.NilMac, nil
		}
		return objects.NilMac, err
	}
	if len(stored) != 32 {
		return objects.NilMac, fmt.Errorf("invalid MAC for path: %s", p)
	}
	return objects.MAC(stored[:]), nil
}

func (s *ScanLog) ListPathMACsFrom(kind PathMACKind, prefix string) iter.Seq2[*PathMACEntry, error] {
	return func(yield func(*PathMACEntry, error) bool) {
		hi := prefix + string([]byte{0xFF})

		rows, err := s.db.Query(
			`SELECT path, mac FROM pathmacs WHERE kind = ? AND path >= ? AND path < ? ORDER BY path ASC`,
			kind, prefix, hi,
		)
		if err != nil {
			yield(nil, err)
			return
		}
		defer rows.Close()

		for rows.Next() {
			var p string
			var stored []byte
			if err := rows.Scan(&p, &stored); err != nil {
				yield(nil, err)
				return
			}
			if len(stored) != 32 {
				yield(nil, fmt.Errorf("invalid MAC for path: %s", p))
				return
			}
			if !yield(&PathMACEntry{Path: p, MAC: objects.MAC(stored[:])}, nil) {
				return
			}
		}

		if err := rows.Err(); err != nil {
			yield(nil, err)
			return
		}
	}
}

func (s *ScanLog) CountDirectPathMACs(kind PathMACKind, parent string) (uint64, error) {
	var n uint64
	err := s.countDirectPathnamesQ.QueryRow(kind, parent).Scan(&n)
	if err != nil {
		return 0, err
	}
	return n, nil
}
