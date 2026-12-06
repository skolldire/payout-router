package config

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/config"
	yaml "github.com/skolldire/go-engine/config/yaml"
	"github.com/skolldire/go-engine/database/atomic"
	pg "github.com/skolldire/go-engine/database/postgres"
	rds "github.com/skolldire/go-engine/engine/providers/aws/rds"
	"github.com/skolldire/go-engine/ratelimit/redis"
	"github.com/skolldire/payout-router/dispatcher/internal/domain/payout"
)

type Settings struct {
	Instances       map[string]string `json:"instances"`
	RDSIAM          bool              `json:"rds_iam"`
	CAFile          string            `json:"ca_file"`
	RedisAddr       string            `json:"redis_addr"`
	QuotaNamespace  string            `json:"quota_namespace"`
	QuotaBurst      int               `json:"quota_burst"`
	Refill          time.Duration     `json:"refill"`
	Capacity        int               `json:"capacity"`
	DispatchTimeout time.Duration     `json:"dispatch_timeout"`
	AttemptTimeout  time.Duration     `json:"attempt_timeout"`
	Visibility      time.Duration     `json:"visibility"`
	Poll            time.Duration     `json:"poll"`
	Lease           time.Duration     `json:"lease"`
	Providers       []Provider        `json:"providers"`
	AWS             core.Config       `json:"aws"`
	snapshot        *config.Snapshot
}
type Provider struct {
	Name payout.Provider `json:"name"`
	URL  string          `json:"url"`
}

func Load(ctx context.Context, path string) (Settings, error) {
	cfg := yaml.DefaultConfig()
	cfg.Path = "payout-router"
	source, err := yaml.New(cfg, yaml.Dependencies{Reader: func(context.Context) (io.ReadCloser, error) { return os.Open(path) }})
	if err != nil {
		return Settings{}, err
	}
	loader, err := config.New(config.DefaultConfig(), config.Dependencies{Sources: []config.Source{source}})
	if err != nil {
		return Settings{}, err
	}
	snapshot, err := loader.Load(ctx)
	if err != nil {
		return Settings{}, err
	}
	settings := Settings{snapshot: snapshot, AWS: core.DefaultConfig()}
	if err := snapshot.Decode("app", &settings); err != nil {
		return Settings{}, err
	}
	return settings, nil
}
func (s Settings) Validate(role string) error {
	if _, _, err := s.database(role); err != nil {
		return err
	}
	if err := s.AWS.Validate(); err != nil {
		return err
	}
	if s.Capacity < 1 || s.Capacity > 128 || s.DispatchTimeout <= 0 || s.DispatchTimeout > time.Minute ||
		s.AttemptTimeout <= 0 || s.AttemptTimeout > s.DispatchTimeout || s.Visibility < s.AttemptTimeout+time.Second ||
		s.Lease < s.DispatchTimeout+5*time.Second || s.Poll <= 0 || len(s.Providers) == 0 {
		return errors.New("invalid worker capacity, provider list, or time budgets")
	}
	seen := map[payout.Provider]bool{}
	for _, provider := range s.Providers {
		u, err := url.Parse(provider.URL)
		if provider.Name == "" || seen[provider.Name] || err != nil || u.Hostname() == "" ||
			(u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return errors.New("invalid or duplicate simulated provider")
		}
		seen[provider.Name] = true
	}
	if s.RedisAddr == "" || s.Quota().Validate() != nil {
		return errors.New("invalid Redis quota configuration")
	}

	return nil
}
func (s Settings) Quota() redis.Config {
	return redis.Config{Namespace: s.QuotaNamespace, RefillInterval: s.Refill, Burst: s.QuotaBurst}
}
func (s Settings) database(role string) (string, pg.Config, error) {
	instance := s.Instances[role]
	if instance == "" {
		return "", pg.Config{}, fmt.Errorf("missing database instance for %s", role)
	}
	cfg := struct {
		Backend   string `mapstructure:"backend"`
		pg.Config `mapstructure:",squash"`
	}{Backend: "postgres", Config: pg.DefaultConfig()}
	if err := s.snapshot.Decode("sql.instances."+instance, &cfg); err != nil {
		return "", pg.Config{}, err
	}
	if cfg.Backend != "postgres" {
		return "", pg.Config{}, errors.New("expected a PostgreSQL instance")
	}
	if s.RDSIAM && (cfg.Password != "" || cfg.TLSMode != "verify-full" || s.CAFile == "" ||
		!strings.Contains(cfg.Host, ".rds.") || s.AWS.Endpoint != "") {
		return "", pg.Config{}, errors.New("RDS IAM requires the RDS endpoint, verify-full TLS, and a CA bundle")
	}
	return instance, cfg.Config, cfg.Validate()
}
func (s Settings) OpenDB(ctx context.Context, role string, session *core.Session) (*atomic.Pool, error) {
	instance, cfg, err := s.database(role)
	if err != nil {
		return nil, err
	}
	native, err := pgx.ParseConfig("host=localhost port=5432 user=postgres dbname=postgres sslmode=disable")
	if err != nil {
		return nil, err
	}
	deps := pg.Dependencies{ConnConfig: native}
	if !s.RDSIAM {
		return pg.Open(ctx, cfg, deps)
	}
	pem, err := os.ReadFile(s.CAFile)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New("RDS CA bundle holds no certificates")
	}
	deps.TLSConfig = &tls.Config{RootCAs: roots, ServerName: cfg.Host, MinVersion: tls.VersionTLS12}
	return rds.Open(ctx, s.snapshot, session, rds.Config{Instance: instance}, deps)
}
