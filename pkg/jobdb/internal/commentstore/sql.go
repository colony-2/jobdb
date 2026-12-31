package commentstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/colony-2/jobdb/pkg/jobdb"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
)

const schema = `
CREATE TABLE IF NOT EXISTS jobdb_chapter_comments (
 anthology_id TEXT NOT NULL,
 story_id TEXT NOT NULL,
 sequence BIGINT NOT NULL CHECK (sequence > 0),
 anchor BIGINT NOT NULL CHECK (anchor >= 0),
 id TEXT NOT NULL,
 audience TEXT NOT NULL,
 retry_key TEXT NOT NULL,
 fingerprint TEXT NOT NULL,
 body BYTES_TYPE NOT NULL,
 PRIMARY KEY (anthology_id, story_id, sequence),
 UNIQUE (anthology_id, story_id, id),
 UNIQUE (anthology_id, story_id, retry_key),
 FOREIGN KEY (anthology_id, story_id) REFERENCES jobdb_chapter_stories(anthology_id, story_id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS jobdb_chapter_comment_artifacts (
 anthology_id TEXT NOT NULL,
 story_id TEXT NOT NULL,
 comment_id TEXT NOT NULL,
 name TEXT NOT NULL,
 data BYTES_TYPE NOT NULL,
 PRIMARY KEY (anthology_id, story_id, comment_id, name),
 FOREIGN KEY (anthology_id, story_id, comment_id) REFERENCES jobdb_chapter_comments(anthology_id, story_id, id) ON DELETE CASCADE
);`

func Migrate(ctx context.Context, tx interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, postgres bool) error {
	bytesType := "BLOB"
	if postgres {
		bytesType = "BYTEA"
	}
	_, err := tx.ExecContext(ctx, strings.ReplaceAll(schema, "BYTES_TYPE", bytesType))
	return err
}

type SQLView struct {
	ctx       context.Context
	tx        *sql.Tx
	key       jobdb.JobKey
	postgres  bool
	terminal  bool
	tail      int64
	installed bool
}

var _ runtimecore.ChapterView = (*SQLView)(nil)

func NewSQLView(ctx context.Context, tx *sql.Tx, key jobdb.JobKey, postgres, terminal, write bool) (*SQLView, error) {
	view := &SQLView{ctx: ctx, tx: tx, key: key, postgres: postgres, terminal: terminal, tail: -1, installed: postgres}
	if !postgres {
		var count int
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN ('jobdb_chapter_comments','jobdb_chapter_comment_artifacts')`).Scan(&count); err != nil {
			return nil, err
		}
		if count == 1 {
			return nil, fmt.Errorf("incomplete SQLite comment schema")
		}
		view.installed = count == 2
	}
	query := `SELECT latest_ordinal FROM jobdb_chapter_stories WHERE anthology_id=? AND story_id=? AND NOT deleted`
	if postgres && write {
		query += ` FOR UPDATE`
	}
	err := view.row(query).Scan(&view.tail)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return view, err
}

func (view *SQLView) bind(query string) string {
	if !view.postgres {
		return query
	}
	var builder strings.Builder
	index := 0
	for _, char := range query {
		if char == '?' {
			index++
			fmt.Fprintf(&builder, "$%d", index)
		} else {
			builder.WriteRune(char)
		}
	}
	return builder.String()
}

func (view *SQLView) args(args ...any) []any {
	return append([]any{view.key.TenantId, view.key.JobId}, args...)
}
func (view *SQLView) row(query string, args ...any) *sql.Row {
	return view.tx.QueryRowContext(view.ctx, view.bind(query), view.args(args...)...)
}
func (view *SQLView) query(query string, args ...any) (*sql.Rows, error) {
	return view.tx.QueryContext(view.ctx, view.bind(query), view.args(args...)...)
}
func (view *SQLView) exec(query string, args ...any) error {
	_, err := view.tx.ExecContext(view.ctx, view.bind(query), view.args(args...)...)
	return err
}

func (view *SQLView) State() (runtimecore.InterludeState, error) {
	state := runtimecore.InterludeState{Tail: view.tail, Terminal: view.terminal}
	if !view.installed {
		return state, nil
	}
	err := view.row(`SELECT COALESCE(MAX(sequence),0) FROM jobdb_chapter_comments WHERE anthology_id=? AND story_id=?`).Scan(&state.Through)
	return state, err
}

const numberedAncestry = `WITH RECURSIVE ancestry(tenant,job,ceiling) AS (
 SELECT anthology_id,story_id,latest_ordinal FROM jobdb_chapter_stories WHERE anthology_id=? AND story_id=? AND NOT deleted
 UNION ALL SELECT s.base_anthology_id,s.base_story_id,
  CASE WHEN a.ceiling < s.base_fork_ordinal THEN a.ceiling ELSE s.base_fork_ordinal END
 FROM ancestry a JOIN jobdb_chapter_stories s ON a.tenant=s.anthology_id AND a.job=s.story_id
 WHERE s.base_story_id IS NOT NULL
 ) `

func (view *SQLView) LastResultOrdinal() (*int64, error) {
	if view.tail < 0 {
		return nil, nil
	}
	rows, err := view.query(numberedAncestry + `SELECT c.ordinal,c.body FROM ancestry a JOIN jobdb_chapter_chapters c ON a.tenant=c.anthology_id AND a.job=c.story_id
 WHERE c.ordinal<=a.ceiling ORDER BY c.ordinal DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var encoded runtimecore.EncodedChapter
		if err := rows.Scan(&encoded.Ordinal, &encoded.Payload); err != nil {
			return nil, err
		}
		chapter, err := runtimecore.DecodeChapter(encoded)
		if err != nil {
			return nil, err
		}
		yes, err := runtimecore.IsInterludeTaskResult(chapter)
		if err != nil {
			return nil, err
		}
		if yes {
			return &encoded.Ordinal, nil
		}
	}
	return nil, rows.Err()
}

func (view *SQLView) Retry(key string) (comment jobdb.Interlude, fingerprint string, err error) {
	if !view.installed {
		return comment, "", nil
	}
	var raw []byte
	err = view.row(`SELECT body,fingerprint FROM jobdb_chapter_comments WHERE anthology_id=? AND story_id=? AND retry_key=?`, key).Scan(&raw, &fingerprint)
	if errors.Is(err, sql.ErrNoRows) {
		return comment, "", nil
	}
	if err == nil {
		err = json.Unmarshal(raw, &comment)
	}
	return
}

func (view *SQLView) Append(comment jobdb.Interlude, key, fingerprint string, files []runtimecore.InterludeFile) error {
	if !view.installed {
		if err := Migrate(view.ctx, view.tx, false); err != nil {
			return err
		}
		view.installed = true
	}
	raw, err := json.Marshal(comment)
	if err != nil {
		return err
	}
	if err := view.exec(`INSERT INTO jobdb_chapter_comments(anthology_id,story_id,sequence,anchor,id,audience,retry_key,fingerprint,body) VALUES(?,?,?,?,?,?,?,?,?)`, comment.Sequence, comment.Anchor, comment.ID, comment.Audience, key, fingerprint, raw); err != nil {
		return err
	}
	for _, file := range files {
		if err := view.exec(`INSERT INTO jobdb_chapter_comment_artifacts(anthology_id,story_id,comment_id,name,data) VALUES(?,?,?,?,?)`, comment.ID, file.Descriptor.Name, file.Data); err != nil {
			return err
		}
	}
	return nil
}

func (view *SQLView) List(selection runtimecore.InterludeRange) ([]jobdb.Interlude, error) {
	if !view.installed {
		return nil, nil
	}
	maxAnchor := view.tail
	if selection.MaxAnchor != nil {
		maxAnchor = *selection.MaxAnchor
	}
	rows, err := view.query(`SELECT body FROM jobdb_chapter_comments WHERE anthology_id=? AND story_id=? AND sequence>? AND sequence<=? AND anchor>=? AND anchor<=? AND (NOT ? OR audience=?) ORDER BY sequence LIMIT ?`, selection.After, selection.Through, selection.MinAnchor, maxAnchor, selection.TaskOnly, jobdb.InterludeInformTask, selection.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []jobdb.Interlude
	for rows.Next() {
		var raw []byte
		var comment jobdb.Interlude
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &comment); err != nil {
			return nil, err
		}
		if !selection.TaskOnly || comment.Audience == jobdb.InterludeInformTask {
			result = append(result, comment)
		}
	}
	return result, rows.Err()
}

func (view *SQLView) Get(id string, taskOnly bool) (comment jobdb.Interlude, err error) {
	if !view.installed {
		return comment, jobdb.ErrInterludeNotFound
	}
	var raw []byte
	err = view.row(`SELECT body FROM jobdb_chapter_comments WHERE anthology_id=? AND story_id=? AND id=? AND (NOT ? OR audience=?)`, id, taskOnly, jobdb.InterludeInformTask).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return comment, jobdb.ErrInterludeNotFound
	}
	if err == nil {
		err = json.Unmarshal(raw, &comment)
	}
	if err != nil {
		return jobdb.Interlude{}, err
	}
	if taskOnly && comment.Audience != jobdb.InterludeInformTask {
		return jobdb.Interlude{}, jobdb.ErrInterludeNotFound
	}
	return comment, nil
}

func (view *SQLView) Open(id, name string) (jobdb.ArtifactReader, error) {
	if !view.installed {
		return nil, jobdb.ErrInterludeNotFound
	}
	var data []byte
	err := view.row(`SELECT data FROM jobdb_chapter_comment_artifacts WHERE anthology_id=? AND story_id=? AND comment_id=? AND name=?`, id, name).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, jobdb.ErrInterludeNotFound
	}
	if err != nil {
		return nil, err
	}
	return (runtimecore.InterludeFile{Descriptor: jobdb.StoredArtifact{Name: name, Size: int64(len(data))}, Data: data}).Reader(), nil
}

func (view *SQLView) ListNumbered(start, through int64, limit int) ([]jobdb.Chapter, error) {
	if start > through {
		return nil, nil
	}
	rows, err := view.query(numberedAncestry+`, selection AS (
 SELECT c.anthology_id,c.story_id,c.ordinal,c.body FROM ancestry a JOIN jobdb_chapter_chapters c ON a.tenant=c.anthology_id AND a.job=c.story_id
 WHERE c.ordinal<=a.ceiling AND c.ordinal>=? AND c.ordinal<=? ORDER BY c.ordinal LIMIT ?
 ) SELECT s.ordinal,s.body,a.name,a.sha256,a.size_bytes FROM selection s
 LEFT JOIN jobdb_chapter_artifacts a ON a.anthology_id=s.anthology_id AND a.story_id=s.story_id AND a.ordinal=s.ordinal
 ORDER BY s.ordinal,a.position`, start, through, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var chapters []jobdb.Chapter
	for rows.Next() {
		var encoded runtimecore.EncodedChapter
		var name, digest sql.NullString
		var size sql.NullInt64
		if err := rows.Scan(&encoded.Ordinal, &encoded.Payload, &name, &digest, &size); err != nil {
			return nil, err
		}
		if len(chapters) == 0 || chapters[len(chapters)-1].Ordinal != encoded.Ordinal {
			chapter, err := runtimecore.DecodeChapter(encoded)
			if err != nil {
				return nil, err
			}
			chapters = append(chapters, chapter)
		}
		if name.Valid {
			last := &chapters[len(chapters)-1]
			last.Artifacts = append(last.Artifacts, jobdb.StoredArtifact{Name: name.String, Digest: digest.String, Size: size.Int64})
		}
	}
	return chapters, rows.Err()
}
