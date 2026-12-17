package telemetry

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// ParseDCGMExporter converts NVIDIA dcgm-exporter output (Prometheus text
// exposition format) into Rows - the same shape the CSV source produces, so
// everything downstream is unchanged. Only DCGM_FI_* samples are kept.
// Labels map onto Row fields the way the sample CSV's columns were derived
// from them (gpu -> GPUID, UUID, device, modelName, Hostname, container,
// pod, namespace), and the full label set is kept as LabelsRaw. Every row is
// stamped with ts. Malformed lines are skipped and counted.
func ParseDCGMExporter(r io.Reader, ts time.Time) (rows []Row, skipped int) {
	stamp := ts.UTC().Format(time.RFC3339Nano)
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || line[0] == '#' || !strings.HasPrefix(line, "DCGM_FI_") {
			continue
		}
		name, labels, raw, value, ok := parseSample(line)
		if !ok {
			skipped++
			continue
		}
		rows = append(rows, Row{
			Timestamp: stamp, MetricName: name, GPUID: labels["gpu"], Device: labels["device"],
			UUID: labels["UUID"], ModelName: labels["modelName"], Hostname: labels["Hostname"],
			Container: labels["container"], Pod: labels["pod"], Namespace: labels["namespace"],
			Value: value, LabelsRaw: raw,
		})
	}
	return rows, skipped
}

// parseSample parses `name{k="v",...} value [timestamp]`.
func parseSample(line string) (name string, labels map[string]string, raw, value string, ok bool) {
	labels = map[string]string{}
	i := strings.IndexAny(line, "{ ")
	if i <= 0 {
		return "", nil, "", "", false
	}
	name = line[:i]
	rest := line[i:]
	if rest[0] == '{' {
		end, l, ok := parseLabels(rest)
		if !ok {
			return "", nil, "", "", false
		}
		labels, raw, rest = l, rest[1:end], rest[end+1:]
	}
	fields := strings.Fields(rest)
	if len(fields) < 1 {
		return "", nil, "", "", false
	}
	if _, err := strconv.ParseFloat(fields[0], 64); err != nil {
		return "", nil, "", "", false
	}
	return name, labels, raw, fields[0], true
}

// parseLabels parses a `{...}` block starting at s[0], returning the index
// of the closing brace.
func parseLabels(s string) (int, map[string]string, bool) {
	labels := map[string]string{}
	i := 1
	for i < len(s) {
		for i < len(s) && (s[i] == ' ' || s[i] == ',') {
			i++
		}
		if i < len(s) && s[i] == '}' {
			return i, labels, true
		}
		eq := strings.IndexByte(s[i:], '=')
		if eq < 0 || i+eq+1 >= len(s) || s[i+eq+1] != '"' {
			return 0, nil, false
		}
		key := strings.TrimSpace(s[i : i+eq])
		j := i + eq + 2
		var b strings.Builder
		for ; j < len(s) && s[j] != '"'; j++ {
			if s[j] == '\\' && j+1 < len(s) {
				j++
				switch s[j] {
				case 'n':
					b.WriteByte('\n')
				default:
					b.WriteByte(s[j])
				}
				continue
			}
			b.WriteByte(s[j])
		}
		if j >= len(s) {
			return 0, nil, false
		}
		labels[key] = b.String()
		i = j + 1
	}
	return 0, nil, false
}

// ScrapeDCGMExporter fetches and parses one dcgm-exporter scrape.
func ScrapeDCGMExporter(ctx context.Context, client *http.Client, url string) ([]Row, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, 0, fmt.Errorf("telemetry: scrape %s: %s", url, resp.Status)
	}
	rows, skipped := ParseDCGMExporter(io.LimitReader(resp.Body, 64<<20), time.Now())
	return rows, skipped, nil
}

// NewScrapeClient returns an HTTP client for exporter scrapes (optionally
// TLS).
func NewScrapeClient(timeout time.Duration, cfg *tls.Config) *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	if cfg != nil {
		t.TLSClientConfig = cfg.Clone()
	}
	return &http.Client{Timeout: timeout, Transport: t}
}
