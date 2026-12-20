package main

import (
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const levelCritical = slog.LevelError + 4

var logLevels = map[string]slog.Level{
	"debug":    slog.LevelDebug,
	"info":     slog.LevelInfo,
	"warning":  slog.LevelWarn,
	"error":    slog.LevelError,
	"critical": levelCritical,
}

var (
	objectIDInvalid = regexp.MustCompile(`[^a-zA-Z0-9_-]`)
	errHelp         = flag.ErrHelp
)

type config struct {
	host        string
	port        int
	tls         bool
	rootCAs     *x509.CertPool // nil for the CAs of the system
	username    string
	password    string
	hasPassword bool

	hostname          string
	topicPrefix       string
	discoveryPrefix   string
	discoveryObjectID string
	haStatusTopic     string

	poweroffDelay   time.Duration
	disabledActions []string
	monitorUnits    []string
	controlUnits    []string
	logLevel        slog.Level
}

// parseConfig returns errHelp after writing the usage text to usage if help was requested.
func parseConfig(args []string, hostname string, usage io.Writer) (*config, error) {
	c := &config{hostname: hostname, tls: true, logLevel: slog.LevelInfo}

	fs := flag.NewFlagSet("systemd-mqtt", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.Usage = func() {}

	var disableTLS bool
	var caFile, passwordFile string
	var delay float64
	fs.StringVar(&c.host, "mqtt-host", "", "broker `HOST` name or address (required)")
	fs.IntVar(&c.port, "mqtt-port", 0, "broker `PORT` (default 8883, or 1883 without TLS)")
	fs.BoolVar(&disableTLS, "mqtt-disable-tls", false, "connect without TLS")
	fs.StringVar(&caFile, "mqtt-ca-file", "", "trust only the CA certificates in the PEM file at `PATH`, instead of the system's")
	fs.StringVar(&c.username, "mqtt-username", "", "login `NAME`")
	fs.StringVar(&c.password, "mqtt-password", "", "login password `VALUE`; visible to other users, prefer a file")
	fs.StringVar(&passwordFile, "mqtt-password-file", "", "read the login password from the file at `PATH`")
	fs.StringVar(&c.topicPrefix, "mqtt-topic-prefix", "systemctl/"+hostname, "`PREFIX` of all topics")
	fs.StringVar(&c.discoveryPrefix, "homeassistant-discovery-prefix", "homeassistant", "Home Assistant discovery `PREFIX`")
	fs.StringVar(&c.discoveryObjectID, "homeassistant-discovery-object-id",
		objectIDInvalid.ReplaceAllString(entityPrefix+hostname, ""), "Home Assistant discovery object `ID`")
	fs.StringVar(&c.haStatusTopic, "homeassistant-status-topic", "homeassistant/status", "`TOPIC` on which Home Assistant announces its start")
	fs.Float64Var(&delay, "poweroff-delay-seconds", delay, "`SECONDS` between a poweroff command and its execution")
	fs.Func("disable-action", "do not accept this `ACTION`: "+strings.Join(powerActions, ", ")+"; repeatable", func(s string) error {
		if !slices.Contains(powerActions, s) {
			return errors.New("must be one of " + strings.Join(powerActions, ", "))
		}
		return appendUnique(&c.disabledActions)(s)
	})
	fs.Func("monitor-system-unit", "report the state of this `UNIT`; repeatable", appendUnique(&c.monitorUnits))
	fs.Func("control-system-unit", "accept commands for this `UNIT`; repeatable", appendUnique(&c.controlUnits))
	fs.Func("log-level", "`LEVEL`: debug, info, warning, error or critical (default info)", func(s string) error {
		level, ok := logLevels[s]
		if !ok {
			return errors.New("must be debug, info, warning, error or critical")
		}
		c.logLevel = level
		return nil
	})

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printUsage(usage, fs)
		}
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}

	given := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { given[f.Name] = true })

	c.tls = !disableTLS
	if !given["mqtt-port"] {
		c.port = 1883
		if c.tls {
			c.port = 8883
		}
	}
	c.hasPassword = given["mqtt-password"] || given["mqtt-password-file"]

	switch {
	case c.host == "":
		return nil, errors.New("--mqtt-host is required")
	case c.port < 1 || c.port > 65535:
		return nil, errors.New("--mqtt-port must be between 1 and 65535")
	case given["mqtt-ca-file"] && disableTLS:
		return nil, errors.New("--mqtt-ca-file and --mqtt-disable-tls cannot be combined")
	case given["mqtt-password"] && given["mqtt-password-file"]:
		return nil, errors.New("--mqtt-password and --mqtt-password-file cannot be combined")
	case c.hasPassword && c.username == "":
		return nil, errors.New("a password requires --mqtt-username")
	case c.discoveryObjectID == "" || objectIDInvalid.MatchString(c.discoveryObjectID):
		return nil, errors.New("--homeassistant-discovery-object-id must be non-empty and use only a-z, A-Z, 0-9, _ and -")
	// The upper bound keeps the conversion to time.Duration from overflowing.
	case math.IsNaN(delay) || delay < 0 || delay > 1e9:
		return nil, errors.New("--poweroff-delay-seconds must be a finite, non-negative number")
	}
	c.poweroffDelay = time.Duration(delay * float64(time.Second))

	for _, t := range []struct{ option, value string }{
		{"mqtt-topic-prefix", c.topicPrefix},
		{"homeassistant-discovery-prefix", c.discoveryPrefix},
		{"homeassistant-status-topic", c.haStatusTopic},
	} {
		if err := checkTopic(t.value); err != nil {
			return nil, fmt.Errorf("--%s: %w", t.option, err)
		}
	}
	for _, unit := range slices.Concat(c.monitorUnits, c.controlUnits) {
		if err := checkTopic(unit); err != nil {
			return nil, fmt.Errorf("unit name %q: %w", unit, err)
		}
	}

	if given["mqtt-ca-file"] {
		data, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("--mqtt-ca-file: %w", err)
		}
		c.rootCAs = x509.NewCertPool()
		if !c.rootCAs.AppendCertsFromPEM(data) {
			return nil, fmt.Errorf("--mqtt-ca-file: no PEM certificate in %s", caFile)
		}
	}
	if passwordFile != "" {
		data, err := os.ReadFile(passwordFile)
		if err != nil {
			return nil, fmt.Errorf("--mqtt-password-file: %w", err)
		}
		c.password = trimLineEnd(string(data))
	} else if given["mqtt-password-file"] {
		return nil, errors.New("--mqtt-password-file must not be empty")
	}
	return c, nil
}

// checkTopic rejects wildcards, which would turn a command topic into a
// subscription to other topics.
func checkTopic(s string) error {
	if s == "" {
		return errors.New("must not be empty")
	}
	if strings.ContainsAny(s, "+#\x00") {
		return errors.New("must not contain '+', '#' or NUL")
	}
	return nil
}

func trimLineEnd(s string) string {
	if t, ok := strings.CutSuffix(s, "\r\n"); ok {
		return t
	}
	return strings.TrimSuffix(s, "\n")
}

func appendUnique(list *[]string) func(string) error {
	return func(s string) error {
		if !slices.Contains(*list, s) {
			*list = append(*list, s)
		}
		return nil
	}
}

func printUsage(w io.Writer, fs *flag.FlagSet) {
	_, _ = fmt.Fprint(w, "Usage: systemd-mqtt --mqtt-host HOST [OPTIONS]\n\nOptions:\n")
	fs.VisitAll(func(f *flag.Flag) {
		arg, text := flag.UnquoteUsage(f)
		// Zero values mean "none" or are explained in the text.
		if f.DefValue != "" && f.DefValue != "0" && f.DefValue != "false" {
			text += " (default " + f.DefValue + ")"
		}
		_, _ = fmt.Fprintf(w, "  --%s\n        %s\n", strings.TrimSpace(f.Name+" "+arg), text)
	})
}

func newLogger(w io.Writer, level slog.Level) *slog.Logger {
	// The journal adds its own timestamps.
	_, journal := os.LookupEnv("JOURNAL_STREAM")
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) > 0 {
				return a
			}
			if a.Key == slog.TimeKey && journal {
				return slog.Attr{}
			}
			if a.Key == slog.LevelKey && a.Value.Any() == levelCritical {
				a.Value = slog.StringValue("CRITICAL")
			}
			return a
		},
	}))
}

func (c *config) address() string { return net.JoinHostPort(c.host, strconv.Itoa(c.port)) }
