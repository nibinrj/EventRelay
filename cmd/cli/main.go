package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"eventrelay/internal/auth"
	"eventrelay/internal/config"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func loadDefaults() config.CLIConfig {
	cfg := config.LoadCLIConfig()
	if os.Getenv("EVENTRELAY_URL") == "" {
		if v := strings.TrimSpace(os.Getenv("API_URL")); v != "" {
			cfg.BaseURL = strings.TrimRight(v, "/")
		}
	}
	if os.Getenv("EVENTRELAY_TOKEN") == "" {
		if v := strings.TrimSpace(os.Getenv("API_TOKEN")); v != "" {
			cfg.Token = v
		}
	}
	return cfg
}

func run(args []string) error {
	if len(args) == 0 {
		printUsage()
		return nil
	}

	defaults := loadDefaults()

	switch args[0] {
	case "token":
		return runToken(defaults, args[1:])
	case "dlq":
		return runDLQ(defaults, args[1:])
	case "sub":
		return runSub(defaults, args[1:])
	case "stats":
		return runStats(defaults, args[1:])
	case "-h", "--help", "help":
		printUsage()
		return nil
	default:
		printUsage()
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func printUsage() {
	fmt.Print(`EventRelay CLI

Usage:
  cli token mint --secret <jwt-secret> --tenant <id> --key <api-key-id> [--ttl 24h]
  cli dlq list [--api-url URL] [--token JWT] [--include-replayed]
  cli dlq inspect <id> [--api-url URL] [--token JWT]
  cli dlq replay <id> [--api-url URL] [--token JWT]
  cli dlq replay --all [--api-url URL] [--token JWT]
  cli sub list [--api-url URL] [--token JWT]
  cli sub create --name <n> --url <u> --patterns <a,b> [--max-in-flight 16] [--timeout-ms 5000] [--api-url URL] [--token JWT]
  cli sub rotate-secret <id> [--grace-seconds 86400] [--api-url URL] [--token JWT]
  cli stats [--api-url URL] [--token JWT]

Environment defaults:
  EVENTRELAY_URL / API_URL       API base URL (default: http://localhost:8080)
  EVENTRELAY_TOKEN / API_TOKEN   Bearer JWT token
  JWT_SECRET                     JWT signing secret for 'token mint'
`)
}

// --- token ---

func runToken(defaults config.CLIConfig, args []string) error {
	if len(args) == 0 || args[0] != "mint" {
		return fmt.Errorf("usage: cli token mint --secret <jwt-secret> --tenant <id> --key <api-key-id> [--ttl 24h]")
	}
	fs := flag.NewFlagSet("token mint", flag.ContinueOnError)
	secret := fs.String("secret", defaults.JWTSecret, "HS256 JWT signing secret")
	tenant := fs.String("tenant", defaults.TenantID, "tenant_id claim")
	keyID := fs.String("key", defaults.APIKeyID, "api_key_id claim")
	ttlStr := fs.String("ttl", "24h", "token TTL duration (e.g. 24h, 30m)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	if *secret == "" {
		return fmt.Errorf("--secret (or JWT_SECRET) is required")
	}
	if *tenant == "" {
		return fmt.Errorf("--tenant is required")
	}
	if *keyID == "" {
		return fmt.Errorf("--key is required")
	}
	ttl, err := time.ParseDuration(*ttlStr)
	if err != nil {
		return fmt.Errorf("invalid --ttl %q: %w", *ttlStr, err)
	}

	token, err := auth.MintToken(*secret, *tenant, *keyID, ttl)
	if err != nil {
		return err
	}
	fmt.Println(token)
	return nil
}

// --- dlq ---

func runDLQ(defaults config.CLIConfig, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: cli dlq <list|inspect|replay> ...")
	}
	switch args[0] {
	case "list":
		fs := flag.NewFlagSet("dlq list", flag.ContinueOnError)
		apiURL := fs.String("api-url", defaults.BaseURL, "API base URL")
		token := fs.String("token", defaults.Token, "Bearer JWT token")
		includeReplayed := fs.Bool("include-replayed", false, "include already-replayed entries")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		path := "/dlq"
		if *includeReplayed {
			path = "/dlq?include_replayed=true"
		}
		return doJSONRequest(defaults.Timeout, http.MethodGet, *apiURL, path, *token, nil)

	case "inspect":
		fs := flag.NewFlagSet("dlq inspect", flag.ContinueOnError)
		apiURL := fs.String("api-url", defaults.BaseURL, "API base URL")
		token := fs.String("token", defaults.Token, "Bearer JWT token")
		id, err := parseWithOptionalLeadingPositional(fs, args[1:])
		if err != nil {
			return err
		}
		if id == "" {
			return fmt.Errorf("usage: cli dlq inspect <id>")
		}
		return doJSONRequest(defaults.Timeout, http.MethodGet, *apiURL, "/dlq/"+id, *token, nil)

	case "replay":
		fs := flag.NewFlagSet("dlq replay", flag.ContinueOnError)
		apiURL := fs.String("api-url", defaults.BaseURL, "API base URL")
		token := fs.String("token", defaults.Token, "Bearer JWT token")
		replayAll := fs.Bool("all", false, "replay all unreplayed DLQ entries")
		id, err := parseWithOptionalLeadingPositional(fs, args[1:])
		if err != nil {
			return err
		}
		if *replayAll {
			return doJSONRequest(defaults.Timeout, http.MethodPost, *apiURL, "/dlq/replay-all", *token, nil)
		}
		if id == "" {
			return fmt.Errorf("usage: cli dlq replay <id> | cli dlq replay --all")
		}
		return doJSONRequest(defaults.Timeout, http.MethodPost, *apiURL, "/dlq/"+id+"/replay", *token, nil)

	default:
		return fmt.Errorf("unknown dlq subcommand %q (expected list, inspect, or replay)", args[0])
	}
}

// --- sub ---

func runSub(defaults config.CLIConfig, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: cli sub <list|create|rotate-secret> ...")
	}
	switch args[0] {
	case "list":
		fs := flag.NewFlagSet("sub list", flag.ContinueOnError)
		apiURL := fs.String("api-url", defaults.BaseURL, "API base URL")
		token := fs.String("token", defaults.Token, "Bearer JWT token")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		return doJSONRequest(defaults.Timeout, http.MethodGet, *apiURL, "/subscribers", *token, nil)

	case "create":
		fs := flag.NewFlagSet("sub create", flag.ContinueOnError)
		apiURL := fs.String("api-url", defaults.BaseURL, "API base URL")
		token := fs.String("token", defaults.Token, "Bearer JWT token")
		name := fs.String("name", "", "subscriber name")
		subURL := fs.String("url", "", "webhook destination URL")
		patterns := fs.String("patterns", "", "comma-separated event patterns (e.g. order.*,payment.failed)")
		maxInFlight := fs.Int("max-in-flight", 16, "max concurrent in-flight deliveries")
		timeoutMS := fs.Int("timeout-ms", 5000, "per-request timeout in milliseconds")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if *name == "" || *subURL == "" || *patterns == "" {
			return fmt.Errorf("--name, --url, and --patterns are required")
		}
		patternList := splitCSV(*patterns)
		if len(patternList) == 0 {
			return fmt.Errorf("--patterns must include at least one non-empty pattern")
		}
		body := map[string]any{
			"name":           *name,
			"url":            *subURL,
			"event_patterns": patternList,
			"max_in_flight":  *maxInFlight,
			"timeout_ms":     *timeoutMS,
		}
		return doJSONRequest(defaults.Timeout, http.MethodPost, *apiURL, "/subscribers", *token, body)

	case "rotate-secret":
		fs := flag.NewFlagSet("sub rotate-secret", flag.ContinueOnError)
		apiURL := fs.String("api-url", defaults.BaseURL, "API base URL")
		token := fs.String("token", defaults.Token, "Bearer JWT token")
		graceSeconds := fs.Int("grace-seconds", 86400, "previous secret grace window in seconds")
		id, err := parseWithOptionalLeadingPositional(fs, args[1:])
		if err != nil {
			return err
		}
		if id == "" {
			return fmt.Errorf("usage: cli sub rotate-secret <id> [--grace-seconds 86400]")
		}
		body := map[string]any{
			"grace_seconds": *graceSeconds,
		}
		return doJSONRequest(defaults.Timeout, http.MethodPost, *apiURL, "/subscribers/"+id+"/rotate-secret", *token, body)

	default:
		return fmt.Errorf("unknown sub subcommand %q (expected list, create, or rotate-secret)", args[0])
	}
}

// --- stats ---

func runStats(defaults config.CLIConfig, args []string) error {
	fs := flag.NewFlagSet("stats", flag.ContinueOnError)
	apiURL := fs.String("api-url", defaults.BaseURL, "API base URL")
	token := fs.String("token", defaults.Token, "Bearer JWT token")
	if err := fs.Parse(args); err != nil {
		return err
	}
	return doJSONRequest(defaults.Timeout, http.MethodGet, *apiURL, "/stats", *token, nil)
}

// --- helpers ---

// parseWithOptionalLeadingPositional allows both `cmd <id> --flag val` and `cmd --flag val <id>`.
func parseWithOptionalLeadingPositional(fs *flag.FlagSet, args []string) (string, error) {
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		id := args[0]
		if err := fs.Parse(args[1:]); err != nil {
			return "", err
		}
		return id, nil
	}
	if err := fs.Parse(args); err != nil {
		return "", err
	}
	if fs.NArg() > 0 {
		return fs.Arg(0), nil
	}
	return "", nil
}

func splitCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		t := strings.TrimSpace(p)
		if t != "" {
			out = append(out, t)
		}
	}
	return out
}

func doJSONRequest(timeout time.Duration, method, baseURL, path, token string, payload any) error {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		baseURL = "http://localhost:8080"
	}
	if timeout <= 0 {
		timeout = 15 * time.Second
	}

	var bodyReader io.Reader
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("marshal request body: %w", err)
		}
		bodyReader = bytes.NewReader(b)
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, method, baseURL+path, bodyReader)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if strings.TrimSpace(token) != "" {
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(token))
	}

	client := &http.Client{Timeout: timeout}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}

	var pretty bytes.Buffer
	if json.Indent(&pretty, respBody, "", "  ") == nil {
		fmt.Println(pretty.String())
	} else if len(bytes.TrimSpace(respBody)) > 0 {
		fmt.Println(string(respBody))
	}

	if resp.StatusCode >= 400 {
		return fmt.Errorf("HTTP %d from %s %s", resp.StatusCode, method, path)
	}
	return nil
}
