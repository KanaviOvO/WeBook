package main

import (
	"context"
	"database/sql"
	"errors"
	"sync"
)

const pageSize = 20

var errCommentTarget = errors.New("comment target not found")
var errCommentConflict = errors.New("different payload for comment key")
var errCommentGone = errors.New("original comment has been deleted")

type Comment struct {
	ID         int64  `json:"id"`
	ArticleID  int64  `json:"article_id"`
	UID        int64  `json:"uid"`
	Content    string `json:"content"`
	ReplyTo    int64  `json:"reply_to,omitempty"`
	ReplyUID   int64  `json:"reply_uid,omitempty"`
	Created    int64  `json:"created_ms"`
	requestKey string // Create only; never expose a caller's key in a response.
}

// Reply ownership comes from the original write, not the retry. An erased
// comment is a tombstone: do not retain a second copy of the deleted text.
func replayComment(want, existing Comment) (Comment, error) {
	if existing.Content == "" {
		return Comment{}, errCommentGone
	}
	if existing.ArticleID != want.ArticleID || existing.ReplyTo != want.ReplyTo || existing.Content != want.Content {
		return Comment{}, errCommentConflict
	}
	return existing, nil
}

type commentPage struct {
	Items []Comment `json:"items"`
	Total int       `json:"total"`
	Next  int64     `json:"next"`
}
type commentStore interface {
	List(context.Context, int64, int64) (commentPage, error)
	Add(context.Context, Comment) (Comment, error)
	Remove(context.Context, int64, int64, int64) error
}

func (p *commentPage) trim() {
	if len(p.Items) > pageSize {
		p.Items = p.Items[:pageSize]
		p.Next = p.Items[pageSize-1].ID
	}
}

// A reply may outlive its parent. Erase deleted text, retain only the
// identity link, and reject new replies to a deleted or foreign target.
type sqlComments struct{ db *sql.DB }

func (s sqlComments) List(ctx context.Context, aid, before int64) (commentPage, error) {
	p := commentPage{Items: []Comment{}}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return p, err
	}
	defer tx.Rollback()
	err = tx.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM article_comments WHERE article_id=a.id AND deleted=0)
      FROM published_articles a WHERE a.id=?`, aid).Scan(&p.Total)
	if errors.Is(err, sql.ErrNoRows) {
		return p, errCommentTarget
	}
	if err != nil {
		return p, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT c.id,c.uid,c.content,c.created_ms,COALESCE(c.reply_to,0),COALESCE(parent.uid,0)
      FROM article_comments c LEFT JOIN article_comments parent ON parent.id=c.reply_to
      WHERE c.article_id=? AND c.deleted=0 AND (?=0 OR c.id<?) ORDER BY c.id DESC LIMIT ?`, aid, before, before, pageSize+1)
	if err != nil {
		return p, err
	}
	defer rows.Close()
	for rows.Next() {
		item := Comment{ArticleID: aid}
		if err = rows.Scan(&item.ID, &item.UID, &item.Content, &item.Created, &item.ReplyTo, &item.ReplyUID); err != nil {
			return p, err
		}
		p.Items = append(p.Items, item)
	}
	if err = rows.Err(); err != nil {
		return p, err
	}
	p.trim()
	return p, tx.Commit()
}
func (s sqlComments) Add(ctx context.Context, item Comment) (Comment, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return item, err
	}
	defer tx.Rollback()
	if item.requestKey != "" {
		// Claim the per-user key *before* touching the target. A concurrent
		// duplicate waits here for COMMIT or ROLLBACK, including across replicas
		// of the comment service. The nullable slot is never committed empty.
		_, err = tx.ExecContext(ctx, `INSERT INTO comment_requests(uid,request_key)
			VALUES(?,?) ON DUPLICATE KEY UPDATE uid=uid`, item.UID, item.requestKey)
		if err != nil {
			return Comment{}, err
		}
		var cid sql.NullInt64
		err = tx.QueryRowContext(ctx, `SELECT comment_id FROM comment_requests
			WHERE uid=? AND request_key=? FOR UPDATE`, item.UID, item.requestKey).Scan(&cid)
		if err != nil {
			return Comment{}, err
		}
		if cid.Valid {
			// A replay is not a new reply: the parent may now be soft-deleted.
			old := Comment{UID: item.UID, ID: cid.Int64}
			err = tx.QueryRowContext(ctx, `SELECT c.article_id,IF(c.deleted,'',c.content),
				COALESCE(c.reply_to,0),COALESCE(p.uid,0),c.created_ms
				FROM article_comments c LEFT JOIN article_comments p ON p.id=c.reply_to
				WHERE c.id=? AND c.uid=?`, cid.Int64, item.UID).
				Scan(&old.ArticleID, &old.Content, &old.ReplyTo, &old.ReplyUID, &old.Created)
			if err != nil {
				return Comment{}, err
			}
			// The key already exists, so the deferred rollback only releases locks.
			return replayComment(item, old)
		}
	}
	var id int64
	err = tx.QueryRowContext(ctx, "SELECT id FROM published_articles WHERE id=? LOCK IN SHARE MODE", item.ArticleID).Scan(&id)
	if item.ReplyTo != 0 && err == nil {
		err = tx.QueryRowContext(ctx, "SELECT uid FROM article_comments WHERE id=? AND article_id=? AND deleted=0 FOR UPDATE", item.ReplyTo, item.ArticleID).Scan(&item.ReplyUID)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return item, errCommentTarget
	}
	if err != nil {
		return item, err
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO article_comments(article_id,uid,content,reply_to,created_ms) VALUES(?,?,?,NULLIF(?,0),?)`, item.ArticleID, item.UID, item.Content, item.ReplyTo, item.Created)
	if err != nil {
		return item, err
	}
	item.ID, err = res.LastInsertId()
	if err != nil {
		return item, err
	}
	if item.requestKey != "" {
		_, err = tx.ExecContext(ctx, `UPDATE comment_requests SET comment_id=?
			WHERE uid=? AND request_key=?`, item.ID, item.UID, item.requestKey)
		if err != nil {
			return Comment{}, err
		}
		item.requestKey = ""
	}
	return item, tx.Commit()
}
func (s sqlComments) Remove(ctx context.Context, aid, uid, id int64) error {
	res, err := s.db.ExecContext(ctx, "UPDATE article_comments SET deleted=1,content='' WHERE id=? AND article_id=? AND uid=? AND deleted=0", id, aid, uid)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n == 0 {
		return errCommentTarget
	}
	return err
}

type demoComments struct {
	sync.Mutex
	library  map[int64]Article
	rows     []Comment
	requests map[commentRequest]int64
}
type commentRequest struct {
	uid int64
	key string
}

func (s *demoComments) List(_ context.Context, aid, before int64) (commentPage, error) {
	s.Lock()
	defer s.Unlock()
	p := commentPage{Items: []Comment{}}
	if _, ok := s.library[aid]; !ok {
		return p, errCommentTarget
	}
	for i := len(s.rows) - 1; i >= 0; i-- {
		v := s.rows[i]
		if v.ArticleID != aid || v.Content == "" {
			continue
		}
		p.Total++
		if len(p.Items) <= pageSize && (before == 0 || v.ID < before) {
			p.Items = append(p.Items, v)
		}
	}
	p.trim()
	return p, nil
}
func (s *demoComments) Add(_ context.Context, v Comment) (Comment, error) {
	s.Lock()
	defer s.Unlock()
	key := commentRequest{v.UID, v.requestKey}
	if id, exists := s.requests[key]; exists {
		return replayComment(v, s.rows[id-1])
	}
	if _, ok := s.library[v.ArticleID]; !ok {
		return v, errCommentTarget
	}
	if v.ReplyTo != 0 {
		if v.ReplyTo > int64(len(s.rows)) {
			return v, errCommentTarget
		}
		parent := s.rows[v.ReplyTo-1]
		if parent.ArticleID != v.ArticleID || parent.Content == "" {
			return v, errCommentTarget
		}
		v.ReplyUID = parent.UID
	}
	v.ID = int64(len(s.rows) + 1)
	if v.requestKey != "" {
		if s.requests == nil {
			s.requests = make(map[commentRequest]int64)
		}
		s.requests[key] = v.ID
		v.requestKey = ""
	}
	s.rows = append(s.rows, v)
	return v, nil
}
func (s *demoComments) Remove(_ context.Context, aid, uid, id int64) error {
	s.Lock()
	defer s.Unlock()
	if id > int64(len(s.rows)) {
		return errCommentTarget
	}
	row := &s.rows[id-1]
	if row.ArticleID != aid || row.UID != uid || row.Content == "" {
		return errCommentTarget
	}
	row.Content = ""
	return nil
}
