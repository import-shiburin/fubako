// Package testenv starts the servers integration tests run against: a
// PostgreSQL on a unix socket and an S3 server on a posix directory. Both come
// from the dev shell; a missing binary fails the test.
package testenv

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
)

var (
	mu      sync.Mutex
	stops   []func()
	pgSock  string
	s3Addr  string
	started = map[string]error{}
)

// Main runs the package's tests and stops whatever they started.
func Main(m *testing.M) {
	code := m.Run()
	mu.Lock()
	for i := len(stops) - 1; i >= 0; i-- {
		stops[i]()
	}
	mu.Unlock()
	os.Exit(code)
}

func once(name string, start func() error) error {
	mu.Lock()
	defer mu.Unlock()
	if err, ok := started[name]; ok {
		return err
	}
	err := start()
	started[name] = err
	return err
}

func spawn(name string, args ...string) (*exec.Cmd, error) {
	path, err := exec.LookPath(name)
	if err != nil {
		return nil, fmt.Errorf("%s not on PATH (run tests in the dev shell): %w", name, err)
	}
	cmd := exec.Command(path, args...)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	stops = append(stops, func() {
		cmd.Process.Signal(os.Interrupt)
		done := make(chan struct{})
		go func() { cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			cmd.Process.Kill()
		}
	})
	return cmd, nil
}

// Postgres returns the DSN of a new, empty database.
func Postgres(t testing.TB) string {
	t.Helper()
	err := once("postgres", func() error {
		// Unix socket paths are limited to ~100 bytes, so not t.TempDir().
		dir, err := os.MkdirTemp("", "fubako-pg")
		if err != nil {
			return err
		}
		stops = append(stops, func() { os.RemoveAll(dir) })
		data := filepath.Join(dir, "data")
		initdb, err := exec.LookPath("initdb")
		if err != nil {
			return fmt.Errorf("initdb not on PATH (run tests in the dev shell): %w", err)
		}
		if out, err := exec.Command(initdb, "-D", data, "-U", "postgres", "-A", "trust", "--no-sync", "-E", "UTF8", "--locale", "C").CombinedOutput(); err != nil {
			return fmt.Errorf("initdb: %v: %s", err, out)
		}
		if _, err := spawn("postgres", "-D", data, "-k", dir, "-c", "listen_addresses=", "-c", "fsync=off", "-c", "max_connections=200"); err != nil {
			return err
		}
		pgSock = dir
		return waitFor(func() error {
			db, err := sql.Open("pgx", fmt.Sprintf("host=%s user=postgres dbname=postgres sslmode=disable", dir))
			if err != nil {
				return err
			}
			defer db.Close()
			return db.Ping()
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	name := "t_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	admin, err := sql.Open("pgx", fmt.Sprintf("host=%s user=postgres dbname=postgres sslmode=disable", pgSock))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if _, err := admin.Exec("CREATE DATABASE " + name); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("host=%s user=postgres dbname=%s sslmode=disable", pgSock, name)
}

const (
	S3AccessKey = "fubako-test"
	S3SecretKey = "fubako-test-secret"
	S3Region    = "us-east-1"
)

// S3 returns the endpoint of the test S3 server and the name of a new bucket.
func S3(t testing.TB) (endpoint, bucket string) {
	t.Helper()
	err := once("s3", func() error {
		dir, err := os.MkdirTemp("", "fubako-s3")
		if err != nil {
			return err
		}
		stops = append(stops, func() { os.RemoveAll(dir) })
		root, side := filepath.Join(dir, "root"), filepath.Join(dir, "meta")
		for _, d := range []string{root, side} {
			if err := os.Mkdir(d, 0o755); err != nil {
				return err
			}
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return err
		}
		addr := ln.Addr().String()
		ln.Close()
		if _, err := spawn("versitygw", "--quiet", "--port", addr, "--access", S3AccessKey, "--secret", S3SecretKey,
			"--region", S3Region, "posix", "--sidecar", side, root); err != nil {
			return err
		}
		s3Addr = addr
		return waitFor(func() error {
			c, err := net.Dial("tcp", addr)
			if err == nil {
				c.Close()
			}
			return err
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	endpoint = "http://" + s3Addr
	bucket = "b" + strings.ReplaceAll(uuid.NewString(), "-", "")[:20]
	if _, err := S3Client(endpoint).CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	return endpoint, bucket
}

// S3Client returns a client for the test server, for checks that go around
// the code under test.
func S3Client(endpoint string) *s3.Client {
	return s3.New(s3.Options{
		Region:       S3Region,
		BaseEndpoint: aws.String(endpoint),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider(S3AccessKey, S3SecretKey, ""),
	})
}

// S3Env sets the credentials the AWS default chain picks up.
func S3Env(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", S3AccessKey)
	t.Setenv("AWS_SECRET_ACCESS_KEY", S3SecretKey)
	t.Setenv("AWS_REGION", S3Region)
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
}

func waitFor(probe func() error) error {
	var err error
	for i := 0; i < 100; i++ {
		if err = probe(); err == nil {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("server did not come up: %w", err)
}

// TLS writes a self-signed certificate for 127.0.0.1 and returns its paths
// and a client config that trusts it.
func TLS(t testing.TB) (certFile, keyFile string, client *tls.Config) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "fubako-test"},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile, keyFile = filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return certFile, keyFile, &tls.Config{RootCAs: pool, ServerName: "127.0.0.1"}
}

// FreeAddr returns a loopback address with a port nothing listens on.
func FreeAddr(t testing.TB) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}
