package config

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"os"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/aws/queue"
	"github.com/skolldire/go-engine/config"
	yaml "github.com/skolldire/go-engine/config/yaml"
	"github.com/skolldire/go-engine/database/atomic"
	pg "github.com/skolldire/go-engine/database/postgres"
	rds "github.com/skolldire/go-engine/engine/providers/aws/rds"
)

type Settings struct {
	Instances map[string]string `json:"instances"`
	RDSIAM    bool              `json:"rds_iam"`
	CAFile    string            `json:"ca_file"`
	AWS       core.Config       `json:"aws"`
	Queue     string            `json:"queue"`

	snapshot *config.Snapshot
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
func (s Settings) Validate() error {
	if _, _, err := s.database(); err != nil {
		return err
	}
	if err := s.AWS.Validate(); err != nil {
		return err
	}
	cfg := queue.DefaultConfig()
	cfg.Name = s.Queue
	if err := cfg.Validate(); err != nil {
		return err
	}
	return nil
}
func (s Settings) database() (string, pg.Config, error) {
	instance := s.Instances["consumer"]
	if instance == "" {
		return "", pg.Config{}, errors.New("missing database instance for consumer")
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
func (s Settings) OpenDB(ctx context.Context, session *core.Session) (*atomic.Pool, error) {
	instance, cfg, err := s.database()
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
