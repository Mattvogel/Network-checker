package main

import (
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

// LogRecordType marks what kind of row this is
type LogRecordType string

const (
	RecordPingFail    LogRecordType = "PING_FAIL"
	RecordOutageStart LogRecordType = "OUTAGE_START"
	RecordOutageEnd   LogRecordType = "OUTAGE_END"
)

type Recorder struct {
	mu   sync.Mutex
	f    *os.File
	w    *csv.Writer
	host string
}

func NewRecorder(path, host string) (*Recorder, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	r := &Recorder{f: f, host: host}
	r.w = csv.NewWriter(f)

	// If file is empty, write header
	if fi, err := f.Stat(); err == nil && fi.Size() == 0 {
		r.w.Write([]string{"type", "timestamp", "host", "details"})
		r.w.Flush()
	}

	return r, nil
}

func (r *Recorder) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.w.Flush()
	return r.f.Close()
}

func (r *Recorder) Write(recordType LogRecordType, details string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	row := []string{string(recordType), time.Now().UTC().Format(time.RFC3339), r.host, details}
	r.w.Write(row)
	r.w.Flush()
}

func main() {
	host := flag.String("host", "8.8.8.8", "host or IP to ping")
	interval := flag.Duration("interval", time.Second, "time between pings")
	timeout := flag.Duration("timeout", 2*time.Second, "ping timeout for each attempt")
	logfile := flag.String("log", "ping_log.csv", "path to CSV log file")
	flag.Parse()

	rec, err := NewRecorder(*logfile, *host)
	if err != nil {
		log.Fatalf("failed to open log: %v", err)
	}
	defer func() {
		if err := rec.Close(); err != nil {
			log.Printf("error closing recorder: %v", err)
		}
	}()

	// handle shutdown
	sigc := make(chan os.Signal, 1)
	signal.Notify(sigc, syscall.SIGINT, syscall.SIGTERM)

	log.Printf("Pinging %s every %s (timeout %s). Logging to %s", *host, interval, timeout, *logfile)

	ticker := time.NewTicker(*interval)
	defer ticker.Stop()

	up := true
	var outageStart time.Time

	// perform an immediate first ping, then loop on ticker
	doPing := func() {
		ctx, cancel := context.WithTimeout(context.Background(), *timeout)
		defer cancel()
		cmd := exec.CommandContext(ctx, "ping", "-c", "1", *host)
		out, err := cmd.CombinedOutput()
		if ctx.Err() == context.DeadlineExceeded {
			log.Printf("ping timeout to %s", *host)
			rec.Write(RecordPingFail, "timeout")
			if up {
				up = false
				outageStart = time.Now()
				rec.Write(RecordOutageStart, "")
			}
			return
		}
		if err != nil {
			details := strings.TrimSpace(string(out))
			log.Printf("ping failed to %s: %v (%s)", *host, err, details)
			rec.Write(RecordPingFail, details)
			if up {
				up = false
				outageStart = time.Now()
				rec.Write(RecordOutageStart, "")
			}
			return
		}

		// success
		if !up {
			up = true
			dur := time.Since(outageStart)
			rec.Write(RecordOutageEnd, fmt.Sprintf("duration=%s", dur))
			log.Printf("outage ended after %s", dur)
		}
	}

	// first ping
	doPing()

	for {
		select {
		case <-sigc:
			log.Println("shutting down")
			if !up {
				dur := time.Since(outageStart)
				rec.Write(RecordOutageEnd, fmt.Sprintf("duration=%s", dur))
			}
			return
		case <-ticker.C:
			doPing()
		}
	}
}
