// Package blob stores message bodies as S3 objects, one per message, with a
// bounded local cache. Objects never change after they are written except for
// their placement metadata, so cached copies never go stale.
package blob

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/import-shiburin/fubako/internal/store"
)

type Options struct {
	Bucket    string
	Prefix    string
	Region    string
	Endpoint  string
	PathStyle bool
	CacheDir  string
	CacheSize int64
}

type Store struct {
	client *s3.Client
	bucket string
	prefix string
	cache  *cache
}

var ErrNotFound = errors.New("blob not found")

func Open(ctx context.Context, o Options) (*Store, error) {
	var opts []func(*config.LoadOptions) error
	if o.Region != "" {
		opts = append(opts, config.WithRegion(o.Region))
	}
	cfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("blob: aws config: %w", err)
	}
	client := s3.NewFromConfig(cfg, func(so *s3.Options) {
		if o.Endpoint != "" {
			so.BaseEndpoint = aws.String(o.Endpoint)
		}
		so.UsePathStyle = o.PathStyle
	})
	c, err := openCache(o.CacheDir, o.CacheSize)
	if err != nil {
		return nil, err
	}
	return &Store{client: client, bucket: o.Bucket, prefix: strings.Trim(o.Prefix, "/"), cache: c}, nil
}

func (s *Store) key(parts ...string) string {
	if s.prefix != "" {
		parts = append([]string{s.prefix}, parts...)
	}
	return strings.Join(parts, "/")
}

func (s *Store) messageKey(acct, id string) string { return s.key(acct, "m", id) }

// Object metadata, under x-amz-meta-*. Values must be US-ASCII, so the
// mailbox name is base64url.
const (
	metaVersion  = "fubako"
	metaMailbox  = "mailbox"
	metaName     = "mailbox-name"
	metaDate     = "internal-date"
	formatV1     = "1"
	contentType  = "message/rfc822"
	snapshotName = "snapshot.ndjson.gz"
)

func encodeMeta(m store.ObjectMeta) map[string]string {
	return map[string]string{
		metaVersion: formatV1,
		metaMailbox: m.Mailbox,
		metaName:    base64.RawURLEncoding.EncodeToString([]byte(m.MailboxName)),
		metaDate:    strconv.FormatInt(m.InternalDate.Unix(), 10),
	}
}

func decodeMeta(raw map[string]string) (store.ObjectMeta, error) {
	md := map[string]string{}
	for k, v := range raw {
		md[strings.ToLower(k)] = v
	}
	var m store.ObjectMeta
	if md[metaVersion] != formatV1 {
		return m, fmt.Errorf("blob: unknown object format %q", md[metaVersion])
	}
	name, err := base64.RawURLEncoding.DecodeString(md[metaName])
	if err != nil {
		return m, fmt.Errorf("blob: bad mailbox name metadata: %w", err)
	}
	date, err := strconv.ParseInt(md[metaDate], 10, 64)
	if err != nil {
		return m, fmt.Errorf("blob: bad internal date metadata: %w", err)
	}
	m.Mailbox, m.MailboxName, m.InternalDate = md[metaMailbox], string(name), time.Unix(date, 0)
	return m, nil
}

// Put stores a message. It returns once S3 has acknowledged the write.
func (s *Store) Put(ctx context.Context, acct, id string, data []byte, meta store.ObjectMeta) error {
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(s.messageKey(acct, id)),
		Body:          bytes.NewReader(data),
		ContentLength: aws.Int64(int64(len(data))),
		ContentType:   aws.String(contentType),
		Metadata:      encodeMeta(meta),
	})
	if err != nil {
		return fmt.Errorf("blob: put %s: %w", id, err)
	}
	s.cache.add(id, data)
	return nil
}

// Copy makes a server-side copy of a message under a new id and placement.
func (s *Store) Copy(ctx context.Context, acct, srcID, dstID string, meta store.ObjectMeta) error {
	return s.copy(ctx, s.messageKey(acct, srcID), s.messageKey(acct, dstID), meta)
}

// SetMeta rewrites a message's placement metadata, which S3 only allows by
// copying the object onto itself.
func (s *Store) SetMeta(ctx context.Context, acct, id string, meta store.ObjectMeta) error {
	k := s.messageKey(acct, id)
	return s.copy(ctx, k, k, meta)
}

func (s *Store) copy(ctx context.Context, src, dst string, meta store.ObjectMeta) error {
	_, err := s.client.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket:            aws.String(s.bucket),
		Key:               aws.String(dst),
		CopySource:        aws.String(url.PathEscape(s.bucket) + "/" + escapeKey(src)),
		ContentType:       aws.String(contentType),
		Metadata:          encodeMeta(meta),
		MetadataDirective: types.MetadataDirectiveReplace,
	})
	if err != nil {
		return fmt.Errorf("blob: copy %s to %s: %w", src, dst, err)
	}
	return nil
}

func escapeKey(k string) string {
	parts := strings.Split(k, "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return strings.Join(parts, "/")
}

func (s *Store) Delete(ctx context.Context, acct, id string) error {
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.messageKey(acct, id))})
	if err != nil {
		return fmt.Errorf("blob: delete %s: %w", id, err)
	}
	s.cache.remove(id)
	return nil
}

// Open returns a message's bytes from the cache, fetching them first if
// needed. The caller closes the file.
func (s *Store) Open(ctx context.Context, acct, id string) (*os.File, error) {
	if f := s.cache.open(id); f != nil {
		return f, nil
	}
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.messageKey(acct, id))})
	if err != nil {
		var nsk *types.NoSuchKey
		if errors.As(err, &nsk) {
			return nil, fmt.Errorf("%w: %s", ErrNotFound, id)
		}
		return nil, fmt.Errorf("blob: get %s: %w", id, err)
	}
	defer out.Body.Close()
	return s.cache.fill(id, out.Body)
}

func (s *Store) Read(ctx context.Context, acct, id string) ([]byte, error) {
	f, err := s.Open(ctx, acct, id)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(f)
}

type Object struct {
	ID       string
	Modified time.Time
}

// List calls fn for every message object of an account.
func (s *Store) List(ctx context.Context, acct string, fn func(Object) error) error {
	prefix := s.messageKey(acct, "")
	p := s3.NewListObjectsV2Paginator(s.client, &s3.ListObjectsV2Input{Bucket: aws.String(s.bucket), Prefix: aws.String(prefix)})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return fmt.Errorf("blob: list %s: %w", prefix, err)
		}
		for _, o := range page.Contents {
			if err := fn(Object{ID: strings.TrimPrefix(aws.ToString(o.Key), prefix), Modified: aws.ToTime(o.LastModified)}); err != nil {
				return err
			}
		}
	}
	return nil
}

// HasObjects reports whether the account has any object: a message or its snapshot.
func (s *Store) HasObjects(ctx context.Context, acct string) (bool, error) {
	prefix := s.key(acct, "")
	out, err := s.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(s.bucket), Prefix: aws.String(prefix), MaxKeys: aws.Int32(1)})
	if err != nil {
		return false, fmt.Errorf("blob: list %s: %w", prefix, err)
	}
	return len(out.Contents) > 0, nil
}

func (s *Store) Head(ctx context.Context, acct, id string) (store.ObjectMeta, error) {
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.messageKey(acct, id))})
	if err != nil {
		return store.ObjectMeta{}, fmt.Errorf("blob: head %s: %w", id, err)
	}
	return decodeMeta(out.Metadata)
}

// Accounts lists the accounts that have objects in the bucket.
func (s *Store) Accounts(ctx context.Context) ([]string, error) {
	prefix := ""
	if s.prefix != "" {
		prefix = s.prefix + "/"
	}
	var out []string
	p := s3.NewListObjectsV2Paginator(s.client, &s3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket), Prefix: aws.String(prefix), Delimiter: aws.String("/"),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("blob: list accounts: %w", err)
		}
		for _, cp := range page.CommonPrefixes {
			out = append(out, strings.TrimSuffix(strings.TrimPrefix(aws.ToString(cp.Prefix), prefix), "/"))
		}
	}
	return out, nil
}

func (s *Store) PutSnapshot(ctx context.Context, acct string, data []byte) error {
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(s.bucket), Key: aws.String(s.key(acct, snapshotName)),
		Body: bytes.NewReader(data), ContentLength: aws.Int64(int64(len(data))),
		ContentType: aws.String("application/gzip"),
	})
	if err != nil {
		return fmt.Errorf("blob: put snapshot: %w", err)
	}
	return nil
}

// Snapshot returns an account's snapshot, or ErrNotFound.
func (s *Store) Snapshot(ctx context.Context, acct string) ([]byte, error) {
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.key(acct, snapshotName))})
	if err != nil {
		var nsk *types.NoSuchKey
		if errors.As(err, &nsk) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("blob: get snapshot: %w", err)
	}
	defer out.Body.Close()
	return io.ReadAll(out.Body)
}

// cache keeps message bodies on local disk up to a byte limit, evicting the
// least recently used.
type cache struct {
	dir   string
	limit int64

	mu    sync.Mutex
	size  int64
	files map[string]*entry
}

type entry struct {
	size int64
	used time.Time
}

func openCache(dir string, limit int64) (*cache, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	c := &cache{dir: dir, limit: limit, files: map[string]*entry{}}
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range ents {
		info, err := e.Info()
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		if strings.HasPrefix(e.Name(), ".") {
			os.Remove(filepath.Join(dir, e.Name()))
			continue
		}
		c.files[e.Name()] = &entry{size: info.Size(), used: info.ModTime()}
		c.size += info.Size()
	}
	c.evict()
	return c, nil
}

func (c *cache) path(id string) string { return filepath.Join(c.dir, id) }

func (c *cache) open(id string) *os.File {
	c.mu.Lock()
	e := c.files[id]
	if e != nil {
		e.used = time.Now()
	}
	c.mu.Unlock()
	if e == nil {
		return nil
	}
	f, err := os.Open(c.path(id))
	if err != nil {
		c.remove(id)
		return nil
	}
	return f
}

func (c *cache) add(id string, data []byte) {
	f, err := c.fill(id, bytes.NewReader(data))
	if err == nil {
		f.Close()
	}
}

// fill writes r into the cache and returns the file opened for reading.
func (c *cache) fill(id string, r io.Reader) (*os.File, error) {
	tmp, err := os.CreateTemp(c.dir, ".fill-*")
	if err != nil {
		return nil, err
	}
	n, err := io.Copy(tmp, r)
	if err == nil {
		err = tmp.Sync() // openCache adopts whatever a power cut leaves under the final name
	}
	if err == nil {
		err = tmp.Close()
	} else {
		tmp.Close()
	}
	if err == nil {
		err = os.Rename(tmp.Name(), c.path(id))
	}
	if err != nil {
		os.Remove(tmp.Name())
		return nil, fmt.Errorf("blob: cache %s: %w", id, err)
	}
	f, err := os.Open(c.path(id))
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if old := c.files[id]; old != nil {
		c.size -= old.size
	}
	c.files[id] = &entry{size: n, used: time.Now()}
	c.size += n
	c.mu.Unlock()
	c.evict()
	return f, nil
}

func (c *cache) remove(id string) {
	c.mu.Lock()
	if e := c.files[id]; e != nil {
		c.size -= e.size
		delete(c.files, id)
	}
	c.mu.Unlock()
	os.Remove(c.path(id))
}

func (c *cache) evict() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.size <= c.limit {
		return
	}
	ids := make([]string, 0, len(c.files))
	for id := range c.files {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return c.files[ids[i]].used.Before(c.files[ids[j]].used) })
	for _, id := range ids {
		if c.size <= c.limit*9/10 {
			break
		}
		c.size -= c.files[id].size
		delete(c.files, id)
		// open readers keep their file; unlinking is safe
		os.Remove(c.path(id))
	}
}
