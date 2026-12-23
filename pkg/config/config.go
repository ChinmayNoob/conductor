// Package config loads Conductor's settings from environment variables.
//
// Every component reads the same Config and uses the parts it needs, so one
// .env file can drive the whole cluster.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

// DevPrefix marks the throwaway secrets used by docker-compose.yml. Components
// warn loudly when they see one.
const DevPrefix = "insecure-dev-"

type Config struct {
	DB DB

	// Network addresses.
	// CoordinatorAddr lists where clients reach the coordinators, comma
	// separated; they find the leader among them.
	CoordinatorAddr   string
	CoordinatorListen string
	// CoordinatorAdvertiseAddr is where callers are redirected when this
	// coordinator leads; empty means this machine's IP and listen port.
	CoordinatorAdvertiseAddr string
	APIListen                string
	WorkerListen             string
	// MetricsListen serves Prometheus metrics; empty disables them.
	MetricsListen string

	Worker Worker

	// ClusterToken authenticates gRPC calls between components.
	ClusterToken string
	// APIKey is a bootstrap admin key for the HTTP API, stored hashed on startup.
	APIKey string
	TLS    TLS

	LogLevel  slog.Level
	LogFormat string // "text" or "json"

	ShutdownTimeout time.Duration
	MaxOutputBytes  int
	MaxRequestBytes int64
	// PriorityAging raises a waiting task's priority one level per interval
	// so low-priority work can't starve. Zero disables it.
	PriorityAging time.Duration
	// Retention deletes tasks and workflow runs this long after they finish.
	// Zero keeps them forever.
	Retention time.Duration
}

// MinRetention is the shortest retention period: daily model budgets add up
// what the day's tasks spent, so those must still be there.
const MinRetention = 24 * time.Hour

type DB struct {
	Host     string
	Port     string
	User     string
	Password string
	Name     string
	SSLMode  string
}

func (d DB) DSN() string {
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(d.User, d.Password),
		Host:     d.Host + ":" + d.Port,
		Path:     d.Name,
		RawQuery: "sslmode=" + url.QueryEscape(d.SSLMode),
	}
	return u.String()
}

type Worker struct {
	ID            uint32 // 0 means derive from the advertised address
	AdvertiseAddr string // host:port the coordinator dials; empty means auto-detect
	Slots         int    // tasks run at once
	Labels        map[string]string
	// Exclusive names labels a task must require to run here (a dedicated
	// worker); each must be one of Labels.
	Exclusive []string
	// TaskTypes limits the task types it runs; empty means all it can.
	TaskTypes []string
	// PassEnv names worker environment variables that tasks may see.
	PassEnv      []string
	DockerSocket string // enables container and sandbox tasks when Docker answers here
	Sandbox      Sandbox
	K8s          K8s
}

// Sandbox configures sandbox tasks.
type Sandbox struct {
	Image  string // for programs that name none; empty means the worker's default
	GVisor bool   // run every program on gVisor, or not at all
}

// K8s configures Kubernetes tasks (type k8s), which run as pods. Only
// workers running in a cluster can enable them.
type K8s struct {
	Enabled         bool
	Namespace       string   // for task pods; default the worker's own
	ServiceAccount  string   // for tasks that name none (no token mounted)
	ServiceAccounts []string // others tasks may name
	// The worker's own pod (from the downward API), which owns its tasks' pods.
	PodName string
	PodUID  string
	// Instance names the installation, scoping task pod cleanup.
	Instance string
}

// TLS secures gRPC between components. All components share one certificate
// whose SAN matches ServerName, so dynamic worker IPs still verify.
type TLS struct {
	CertFile   string
	KeyFile    string
	CAFile     string
	ServerName string
}

func (t TLS) Enabled() bool { return t.CertFile != "" }

// Load reads the configuration from the environment.
func Load() (*Config, error) {
	c := &Config{
		DB: DB{
			Host:     env("POSTGRES_HOST", "localhost"),
			Port:     env("POSTGRES_PORT", "5432"),
			User:     env("POSTGRES_USER", "postgres"),
			Password: env("POSTGRES_PASSWORD", "postgres"),
			Name:     env("POSTGRES_DB", "taskscheduler"),
			SSLMode:  env("POSTGRES_SSLMODE", "disable"),
		},
		CoordinatorAddr:          env("CONDUCTOR_COORDINATOR_ADDR", "localhost:8080"),
		CoordinatorListen:        env("CONDUCTOR_COORDINATOR_LISTEN", ":8080"),
		CoordinatorAdvertiseAddr: os.Getenv("CONDUCTOR_COORDINATOR_ADVERTISE_ADDR"),
		APIListen:                env("CONDUCTOR_API_LISTEN", ":8081"),
		WorkerListen:             env("CONDUCTOR_WORKER_LISTEN", ":9000"),
		MetricsListen:            metricsListen(env("CONDUCTOR_METRICS_LISTEN", ":9090")),
		Worker: Worker{
			AdvertiseAddr: os.Getenv("CONDUCTOR_WORKER_ADVERTISE_ADDR"),
			DockerSocket:  env("CONDUCTOR_DOCKER_SOCKET", "/var/run/docker.sock"),
			PassEnv:       splitList(os.Getenv("CONDUCTOR_WORKER_PASS_ENV")),
			Sandbox:       Sandbox{Image: os.Getenv("CONDUCTOR_SANDBOX_IMAGE")},
			K8s: K8s{
				Namespace:       os.Getenv("CONDUCTOR_K8S_NAMESPACE"),
				ServiceAccount:  os.Getenv("CONDUCTOR_K8S_SERVICE_ACCOUNT"),
				ServiceAccounts: splitList(os.Getenv("CONDUCTOR_K8S_SERVICE_ACCOUNTS")),
				PodName:         os.Getenv("CONDUCTOR_POD_NAME"),
				PodUID:          os.Getenv("CONDUCTOR_POD_UID"),
				Instance:        os.Getenv("CONDUCTOR_K8S_INSTANCE"),
			},
		},
		ClusterToken: os.Getenv("CONDUCTOR_CLUSTER_TOKEN"),
		APIKey:       os.Getenv("CONDUCTOR_API_KEY"),
		TLS: TLS{
			CertFile:   os.Getenv("CONDUCTOR_TLS_CERT"),
			KeyFile:    os.Getenv("CONDUCTOR_TLS_KEY"),
			CAFile:     os.Getenv("CONDUCTOR_TLS_CA"),
			ServerName: env("CONDUCTOR_TLS_SERVER_NAME", "conductor"),
		},
		LogFormat: env("CONDUCTOR_LOG_FORMAT", "text"),
	}

	var errs []error
	collect := func(err error) {
		if err != nil {
			errs = append(errs, err)
		}
	}

	if id := os.Getenv("CONDUCTOR_WORKER_ID"); id != "" {
		n, err := strconv.ParseUint(id, 10, 32)
		collect(wrap("CONDUCTOR_WORKER_ID", err))
		c.Worker.ID = uint32(n)
	}
	collect(wrap("CONDUCTOR_LOG_LEVEL", c.LogLevel.UnmarshalText([]byte(env("CONDUCTOR_LOG_LEVEL", "info")))))

	var err error
	c.ShutdownTimeout, err = time.ParseDuration(env("CONDUCTOR_SHUTDOWN_TIMEOUT", "25s"))
	collect(wrap("CONDUCTOR_SHUTDOWN_TIMEOUT", err))
	c.MaxOutputBytes, err = strconv.Atoi(env("CONDUCTOR_MAX_OUTPUT_BYTES", "1048576"))
	collect(wrap("CONDUCTOR_MAX_OUTPUT_BYTES", err))
	c.MaxRequestBytes, err = strconv.ParseInt(env("CONDUCTOR_MAX_REQUEST_BYTES", "1048576"), 10, 64)
	collect(wrap("CONDUCTOR_MAX_REQUEST_BYTES", err))
	c.PriorityAging, err = time.ParseDuration(env("CONDUCTOR_PRIORITY_AGING", "60s"))
	collect(wrap("CONDUCTOR_PRIORITY_AGING", err))
	c.Retention, err = parseDays(env("CONDUCTOR_RETENTION", "0"))
	collect(wrap("CONDUCTOR_RETENTION", err))
	if err == nil && c.Retention != 0 && c.Retention < MinRetention {
		collect(fmt.Errorf("CONDUCTOR_RETENTION must be 0 (keep everything) or at least %s", MinRetention))
	}
	c.Worker.Slots, err = strconv.Atoi(env("CONDUCTOR_WORKER_SLOTS", "2"))
	collect(wrap("CONDUCTOR_WORKER_SLOTS", err))
	if err == nil && c.Worker.Slots < 1 {
		collect(errors.New("CONDUCTOR_WORKER_SLOTS must be at least 1"))
	}
	c.Worker.Labels, err = parseLabels(os.Getenv("CONDUCTOR_WORKER_LABELS"))
	collect(wrap("CONDUCTOR_WORKER_LABELS", err))
	c.Worker.TaskTypes = splitList(os.Getenv("CONDUCTOR_WORKER_TASK_TYPES"))
	for _, typ := range c.Worker.TaskTypes {
		if !slices.Contains([]string{"shell", "http", "container", "k8s", "sandbox", "llm", "mcp"}, typ) {
			collect(fmt.Errorf("CONDUCTOR_WORKER_TASK_TYPES: unknown task type %q (want shell, http, container, k8s, sandbox, llm or mcp)", typ))
		}
	}
	c.Worker.Exclusive = splitList(os.Getenv("CONDUCTOR_WORKER_EXCLUSIVE"))
	for _, k := range c.Worker.Exclusive {
		if _, ok := c.Worker.Labels[k]; !ok && err == nil {
			collect(fmt.Errorf("CONDUCTOR_WORKER_EXCLUSIVE: %q is not one of the worker's labels (CONDUCTOR_WORKER_LABELS)", k))
		}
	}
	c.Worker.Sandbox.GVisor, err = strconv.ParseBool(env("CONDUCTOR_SANDBOX_GVISOR", "false"))
	collect(wrap("CONDUCTOR_SANDBOX_GVISOR", err))
	c.Worker.K8s.Enabled, err = strconv.ParseBool(env("CONDUCTOR_K8S_TASKS", "false"))
	collect(wrap("CONDUCTOR_K8S_TASKS", err))

	if c.LogFormat != "text" && c.LogFormat != "json" {
		collect(fmt.Errorf("CONDUCTOR_LOG_FORMAT must be text or json, got %q", c.LogFormat))
	}
	if c.ClusterToken == "" {
		collect(errors.New("CONDUCTOR_CLUSTER_TOKEN is required: it authenticates traffic between components"))
	}
	if (c.TLS.CertFile == "") != (c.TLS.KeyFile == "") {
		collect(errors.New("CONDUCTOR_TLS_CERT and CONDUCTOR_TLS_KEY must be set together"))
	}
	if c.TLS.CAFile != "" && !c.TLS.Enabled() {
		collect(errors.New("CONDUCTOR_TLS_CA requires CONDUCTOR_TLS_CERT and CONDUCTOR_TLS_KEY"))
	}

	if len(errs) > 0 {
		return nil, fmt.Errorf("invalid configuration: %w", errors.Join(errs...))
	}
	return c, nil
}

// WarnInsecure logs a warning for each setting that is fine for local
// development but unsafe in production.
func (c *Config) WarnInsecure(log *slog.Logger) {
	if strings.HasPrefix(c.ClusterToken, DevPrefix) {
		log.Warn("Using the development cluster token; set CONDUCTOR_CLUSTER_TOKEN in production")
	}
	if strings.HasPrefix(c.APIKey, DevPrefix) {
		log.Warn("Using the development API key; set CONDUCTOR_API_KEY in production")
	}
	if !c.TLS.Enabled() {
		log.Warn("gRPC traffic is not encrypted; set CONDUCTOR_TLS_CERT and CONDUCTOR_TLS_KEY in production")
	}
}

// metricsListen turns "off" into "" (disabled).
func metricsListen(v string) string {
	if v == "off" {
		return ""
	}
	return v
}

func env(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

// parseDays parses a duration that may also be whole days, such as "30d".
func parseDays(s string) (time.Duration, error) {
	if days, ok := strings.CutSuffix(s, "d"); ok {
		n, err := strconv.ParseUint(days, 10, 16)
		if err != nil {
			return 0, fmt.Errorf("invalid duration %q", s)
		}
		return time.Duration(n) * 24 * time.Hour, nil
	}
	return time.ParseDuration(s)
}

// parseLabels parses "k1=v1,k2=v2".
func parseLabels(s string) (map[string]string, error) {
	labels := make(map[string]string)
	for _, pair := range splitList(s) {
		k, v, ok := strings.Cut(pair, "=")
		k = strings.TrimSpace(k)
		if !ok || k == "" {
			return nil, fmt.Errorf("label %q must look like key=value", pair)
		}
		if strings.HasPrefix(k, "type.") {
			return nil, fmt.Errorf("label %q: the type. prefix is reserved", k)
		}
		labels[k] = strings.TrimSpace(v)
	}
	return labels, nil
}

// splitList splits a comma-separated list, dropping empty items.
func splitList(s string) []string {
	var out []string
	for _, item := range strings.Split(s, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

func wrap(key string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", key, err)
}
