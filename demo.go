package main

import (
	"context"
	"crypto/rand"
	"log"
	"net"
	"net/http"
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"webook-rebuild/api/articlev1"
	"webook-rebuild/api/commentv1"
	"webook-rebuild/api/interactivev1"
	"webook-rebuild/api/userv1"
)

// Only the demo role uses in-memory storage. Keep the actual RPC boundaries,
// credentials validation, session checks and HTTP contract in this mode.
type demoAccount struct {
	id   int64
	hash []byte
}
type demoStore struct {
	sync.Mutex
	accounts map[string]demoAccount
	revoked  map[string]time.Time
	liked    map[[2]int64]bool
	rows     map[int64]RankedArticle
	articles map[int64]Article
}

func newDemoStore() *demoStore {
	d := &demoStore{
		accounts: make(map[string]demoAccount), revoked: make(map[string]time.Time),
		liked: make(map[[2]int64]bool), rows: make(map[int64]RankedArticle), articles: make(map[int64]Article),
	}
	for _, seed := range demoLibrary {
		a := seed.Article
		d.articles[a.ID] = a
		d.rows[a.ID] = RankedArticle{ArticleID: a.ID, Title: a.Title, ReadCount: seed.reads, LikeCount: seed.likes}
	}
	return d
}

func (d *demoStore) Create(_ context.Context, email string, hash []byte) (int64, error) {
	d.Lock()
	defer d.Unlock()
	if _, ok := d.accounts[email]; ok {
		return 0, errEmailTaken
	}
	id := int64(len(d.accounts) + 1)
	d.accounts[email] = demoAccount{id, hash}
	return id, nil
}
func (d *demoStore) Lookup(_ context.Context, email string) (int64, []byte, error) {
	d.Lock()
	defer d.Unlock()
	a, ok := d.accounts[email]
	if !ok {
		return 0, nil, errUserMissing
	}
	return a.id, a.hash, nil
}
func (d *demoStore) IsRevoked(_ context.Context, id string) (bool, error) {
	d.Lock()
	defer d.Unlock()
	return time.Now().Before(d.revoked[id]), nil
}
func (d *demoStore) Revoke(_ context.Context, id string, expiry time.Time) error {
	d.Lock()
	defer d.Unlock()
	now := time.Now()
	for k, v := range d.revoked {
		if !now.Before(v) {
			delete(d.revoked, k)
		}
	}
	d.revoked[id] = expiry
	return nil
}

func (d *demoStore) GetPubById(_ context.Context, id int64) (Article, error) {
	a, ok := d.articles[id]
	if !ok {
		return Article{}, ErrArticleNotFound
	}
	return a, nil
}
func (d *demoStore) Enqueue(_ context.Context, event ReadEvent) error {
	d.Lock()
	defer d.Unlock()
	r := d.rows[event.ArticleID]
	r.ReadCount++
	d.rows[event.ArticleID] = r
	return nil
}
func (d *demoStore) Get(_ context.Context, id, uid int64) (InteractionStats, error) {
	d.Lock()
	defer d.Unlock()
	r, ok := d.rows[id]
	if !ok {
		return InteractionStats{}, ErrArticleNotFound
	}
	return InteractionStats{LikeCount: r.LikeCount, Liked: d.liked[[2]int64{id, uid}]}, nil
}
func (d *demoStore) SetLike(_ context.Context, id, uid int64, like bool) error {
	d.Lock()
	defer d.Unlock()
	r, ok := d.rows[id]
	if !ok {
		return ErrArticleNotFound
	}
	key := [2]int64{id, uid}
	if d.liked[key] == like {
		return nil
	}
	if like {
		d.liked[key] = true
		r.LikeCount++
	} else {
		delete(d.liked, key)
		r.LikeCount--
	}
	d.rows[id] = r
	return nil
}
func (d *demoStore) Load(_ context.Context) (RankingSnapshot, error) {
	d.Lock()
	defer d.Unlock()
	snap := RankingSnapshot{GeneratedAt: time.Now()}
	for _, r := range d.rows {
		r.Score = r.ReadCount + 5*r.LikeCount
		snap.Items = append(snap.Items, r)
	}
	sort.Slice(snap.Items, func(i, j int) bool {
		a, b := snap.Items[i], snap.Items[j]
		if a.Score == b.Score {
			return a.ArticleID < b.ArticleID
		}
		return a.Score > b.Score
	})
	return snap, nil
}

func demoRouter() (http.Handler, func(), error) {
	db := newDemoStore()
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, nil, err
	}
	pipe := bufconn.Listen(1024 * 1024)
	rpc := grpc.NewServer()
	userv1.RegisterUserServiceServer(rpc, &UserRPCServer{svc: &UserService{repo: db}})
	articlev1.RegisterArticleServiceServer(rpc, &ArticleRPCServer{svc: NewArticleService(db, db)})
	interactivev1.RegisterInteractiveServiceServer(rpc, &InteractiveRPCServer{repo: db})
	commentv1.RegisterCommentServiceServer(rpc, &CommentRPCServer{store: &demoComments{library: db.articles}})
	go func() { _ = rpc.Serve(pipe) }()
	conn, err := grpc.NewClient("passthrough:///demo", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return pipe.DialContext(ctx) }))
	cleanup := func() {
		if conn != nil {
			conn.Close()
		}
		rpc.Stop()
		pipe.Close()
	}
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	auth := NewJWTAuth(key, db)
	router := newRouter(articlev1.NewArticleServiceClient(conn), interactivev1.NewInteractiveServiceClient(conn),
		auth, &RankingHandler{cache: db}, userv1.NewUserServiceClient(conn), commentv1.NewCommentServiceClient(conn))
	return router, cleanup, nil
}
func runDemo() error {
	h, closeDemo, err := demoRouter()
	if err != nil {
		return err
	}
	defer closeDemo()
	l, err := net.Listen("tcp", "127.0.0.1:"+envAddress("WEBOOK_DEMO_PORT", "18081"))
	if err != nil {
		return err
	}
	defer l.Close()
	log.Printf("WeBook local demo (volatile data): http://%s/", l.Addr())
	ctx, stop := shutdownSignal()
	defer stop()
	return serveHTTP(ctx, l, &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second}, shutdownGrace)
}
