// Package portability moves a project between ABAXUS instances (open source
// to open source, or open source to Cloud) as one versioned file.
//
// The bundle is newline-delimited JSON: a header, one record per line, and a
// footer that carries counts and a SHA-256 of every line before it. Import is
// all-or-nothing inside one transaction, safe to run twice (existing rows are
// kept), and has no side effects: it sends no webhook, issues and emails no
// invoice and charges no card.
package portability

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"time"
)

// FormatVersion is the bundle format written by this build. A reader accepts
// its own version and older ones, and refuses newer ones.
const FormatVersion = 1

// Format identifies the file type.
const Format = "abaxus-bundle"

// Kinds of record, in the order they are written and imported (parents first).
const (
	KindMetric       = "metric"
	KindPlan         = "price_plan"
	KindEntitlement  = "entitlement_definition"
	KindCustomer     = "customer"
	KindSubscription = "subscription"
	KindAmendment    = "subscription_amendment"
	KindBudget       = "budget"
	KindBudgetAlert  = "budget_alert"
	KindWallet       = "wallet_ledger"
	KindInvoice      = "invoice"
	KindInvoiceEvent = "invoice_event"
	KindCreditNote   = "credit_note"
	KindCounter      = "invoice_counter"
	KindEvent        = "event"
)

// Header is the first line.
type Header struct {
	Kind          string    `json:"kind"`
	Format        string    `json:"format"`
	Version       int       `json:"version"`
	ExportedAt    time.Time `json:"exported_at"`
	SourceProject string    `json:"source_project"`
}

// Record is one data line.
type Record struct {
	Kind string          `json:"kind"`
	Data json.RawMessage `json:"data"`
}

// Footer is the last line.
type Footer struct {
	Kind   string         `json:"kind"`
	Counts map[string]int `json:"counts"`
	SHA256 string         `json:"sha256"`
}

// Writer writes a bundle and keeps the running checksum and counts.
type Writer struct {
	w      io.Writer
	hash   hash.Hash
	counts map[string]int
}

type hashWriter struct {
	h interface {
		Write([]byte) (int, error)
		Sum([]byte) []byte
	}
}

// NewWriter starts a bundle: it writes the header.
func NewWriter(w io.Writer, sourceProject string, now time.Time) (*Writer, error) {
	bw := &Writer{w: w, hash: sha256.New(), counts: map[string]int{}}
	return bw, bw.line(Header{Kind: "header", Format: Format, Version: FormatVersion, ExportedAt: now.UTC(), SourceProject: sourceProject})
}

func (bw *Writer) line(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	_, _ = bw.hash.Write(b)
	_, err = bw.w.Write(b)
	return err
}

// Add writes one record. data is already JSON.
func (bw *Writer) Add(kind string, data json.RawMessage) error {
	bw.counts[kind]++
	return bw.line(Record{Kind: kind, Data: data})
}

// Close writes the footer.
func (bw *Writer) Close() error {
	f := Footer{Kind: "footer", Counts: bw.counts, SHA256: hex.EncodeToString(bw.hash.Sum(nil))}
	b, err := json.Marshal(f)
	if err != nil {
		return err
	}
	_, err = bw.w.Write(append(b, '\n'))
	return err
}

// Bundle is a parsed, verified file.
type Bundle struct {
	Header  Header
	Records []Record
	Footer  Footer
}

// Errors from reading a bundle.
var (
	ErrNotABundle  = errors.New("not an ABAXUS bundle")
	ErrNewer       = errors.New("bundle was written by a newer version; upgrade this instance first")
	ErrCorrupt     = errors.New("bundle is damaged: checksum does not match")
	ErrIncomplete  = errors.New("bundle is incomplete: the footer is missing")
	ErrCountsWrong = errors.New("bundle is damaged: record counts do not match")
)

// Read parses and verifies a bundle. Nothing is trusted before the checksum
// and the counts agree with the footer.
func Read(r io.Reader) (*Bundle, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	h := sha256.New()
	b := &Bundle{}
	counts := map[string]int{}
	first, footer := true, false

	for sc.Scan() {
		line := sc.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		if footer {
			return nil, fmt.Errorf("%w: data after the footer", ErrCorrupt)
		}
		var probe struct {
			Kind string `json:"kind"`
		}
		if err := json.Unmarshal(line, &probe); err != nil {
			return nil, fmt.Errorf("%w: line is not JSON", ErrNotABundle)
		}
		switch {
		case first:
			if probe.Kind != "header" {
				return nil, ErrNotABundle
			}
			if err := json.Unmarshal(line, &b.Header); err != nil || b.Header.Format != Format {
				return nil, ErrNotABundle
			}
			if b.Header.Version > FormatVersion {
				return nil, fmt.Errorf("%w (bundle v%d, this instance reads up to v%d)", ErrNewer, b.Header.Version, FormatVersion)
			}
			first = false
		case probe.Kind == "footer":
			if err := json.Unmarshal(line, &b.Footer); err != nil {
				return nil, ErrNotABundle
			}
			footer = true
			continue // the footer is not part of its own checksum
		default:
			var rec Record
			if err := json.Unmarshal(line, &rec); err != nil {
				return nil, ErrNotABundle
			}
			counts[rec.Kind]++
			b.Records = append(b.Records, rec)
		}
		_, _ = h.Write(append(append([]byte{}, line...), '\n'))
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if first {
		return nil, ErrNotABundle
	}
	if !footer {
		return nil, ErrIncomplete
	}
	if hex.EncodeToString(h.Sum(nil)) != b.Footer.SHA256 {
		return nil, ErrCorrupt
	}
	for k, n := range b.Footer.Counts {
		if counts[k] != n {
			return nil, fmt.Errorf("%w (%s: file has %d, footer says %d)", ErrCountsWrong, k, counts[k], n)
		}
	}
	for k, n := range counts {
		if b.Footer.Counts[k] != n {
			return nil, fmt.Errorf("%w (%s)", ErrCountsWrong, k)
		}
	}
	return b, nil
}
