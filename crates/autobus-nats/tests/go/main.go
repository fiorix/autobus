package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"
)

type apiErrorBody struct {
	Code          int    `json:"code"`
	ErrCode       int    `json:"err_code"`
	Description   string `json:"description"`
	Retryable     bool   `json:"retryable"`
	Reason        string `json:"reason"`
	RequiredBytes uint64 `json:"required_bytes"`
}

type errorEnvelope struct {
	Error *apiErrorBody `json:"error"`
}

type pubAckEnvelope struct {
	Stream    string        `json:"stream"`
	Seq       uint64        `json:"seq"`
	Cursor    string        `json:"cursor"`
	Duplicate bool          `json:"duplicate"`
	Error     *apiErrorBody `json:"error"`
}

type pubInfoReply struct {
	Generation    string        `json:"generation"`
	DedupWindowMs uint64        `json:"dedup_window_ms"`
	MaxPayload    uint32        `json:"max_payload"`
	Error         *apiErrorBody `json:"error"`
}

type batchItem struct {
	Type      string
	Subject   string
	Seq       string
	Timestamp string
	Cursor    string
	MsgID     string
	XPart     string
	XSeq      string
	Headers   nats.Header
	Payload   string
	Raw       []byte
	Gap       string
	NextAfter string
	Reason    string
}

type batchEOB struct {
	NextAfter  string
	BatchCount int
}

type readBatchError struct {
	Kind         string // "API_ERROR", "MISSING_EOB", "INCOMPLETE_BATCH"
	APIError     *apiErrorBody
	PartialCount int
	Message      string
}

func (e *readBatchError) Error() string {
	return e.Message
}

func reqEnv(name string) string {
	v := os.Getenv(name)
	if v == "" {
		fatalf("missing env var %s", name)
	}
	return v
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "foreign-go: "+format+"\n", args...)
	os.Exit(1)
}

func assertf(cond bool, format string, args ...any) {
	if !cond {
		fatalf(format, args...)
	}
}

func appendLine(path, line string) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		fatalf("open %s: %v", path, err)
	}
	defer f.Close()
	if _, err := fmt.Fprintln(f, line); err != nil {
		fatalf("write %s: %v", path, err)
	}
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func headerGetCI(h nats.Header, key string) string {
	if h == nil {
		return ""
	}
	if v := h.Get(key); v != "" {
		return v
	}
	for k, vals := range h {
		if strings.EqualFold(k, key) && len(vals) > 0 {
			return vals[0]
		}
	}
	return ""
}

func nkeyOption(seed string) nats.Option {
	kp, err := nkeys.FromSeed([]byte(seed))
	if err != nil {
		fatalf("parse nkey seed: %v", err)
	}
	pub, err := kp.PublicKey()
	if err != nil {
		fatalf("derive nkey public key: %v", err)
	}
	return nats.Nkey(pub, func(nonce []byte) ([]byte, error) {
		return kp.Sign(nonce)
	})
}

func cursorFromPubAck(ack *jetstream.PubAck) (string, error) {
	idx := strings.LastIndex(ack.Stream, "-")
	if idx < 0 || idx+1 >= len(ack.Stream) {
		return "", fmt.Errorf("unexpected stream name %q", ack.Stream)
	}
	gen := ack.Stream[idx+1:]
	if len(gen) != 32 {
		return "", fmt.Errorf("unexpected generation %q in stream %q", gen, ack.Stream)
	}
	epoch := ack.Sequence >> 40
	offset := ack.Sequence & ((uint64(1) << 40) - 1)
	if epoch == 0 || offset == 0 {
		return "", fmt.Errorf("invalid packed sequence %d in stream %q", ack.Sequence, ack.Stream)
	}
	return fmt.Sprintf("%s:%d:%d", gen, epoch, offset), nil
}

// readVerifiedBatch reads one complete batch from $AB.API.READ.<queue>,
// buffering every record and gap until a valid NATS/1.0 204 EOB arrives with
// matching Autobus-Batch-Count. On any error, timeout, disconnect, or count
// mismatch, nothing is returned so the caller never advances its cursor on an
// unverified batch.
func readVerifiedBatch(nc *nats.Conn, queue string, reqBody map[string]any, timeout time.Duration) ([]batchItem, batchEOB, error) {
	inbox := nats.NewInbox()
	sub, err := nc.SubscribeSync(inbox)
	if err != nil {
		return nil, batchEOB{}, err
	}
	defer func() {
		_ = sub.Unsubscribe()
	}()

	var body []byte
	if reqBody != nil {
		body, err = json.Marshal(reqBody)
		if err != nil {
			return nil, batchEOB{}, err
		}
	}
	if err := nc.PublishRequest("$AB.API.READ."+queue, inbox, body); err != nil {
		return nil, batchEOB{}, err
	}
	if err := nc.FlushTimeout(timeout); err != nil {
		return nil, batchEOB{}, &readBatchError{
			Kind:         "MISSING_EOB",
			PartialCount: 0,
			Message:      fmt.Sprintf("flush failed before EOB: %v", err),
		}
	}

	var items []batchItem
	for {
		msg, err := sub.NextMsg(timeout)
		if err != nil {
			return nil, batchEOB{}, &readBatchError{
				Kind:         "MISSING_EOB",
				PartialCount: len(items),
				Message:      fmt.Sprintf("read ended without 204 EOB after %d item(s): %v", len(items), err),
			}
		}

		h := msg.Header
		if headerGetCI(h, "Status") == "204" {
			nextAfter := headerGetCI(h, "Autobus-Next-After")
			countText := headerGetCI(h, "Autobus-Batch-Count")
			batchCount, convErr := strconv.Atoi(countText)
			if nextAfter == "" || convErr != nil || batchCount != len(items) {
				return nil, batchEOB{}, &readBatchError{
					Kind:         "INCOMPLETE_BATCH",
					PartialCount: len(items),
					Message:      fmt.Sprintf("invalid 204 EOB: nextAfter=%q count=%q items=%d", nextAfter, countText, len(items)),
				}
			}
			return items, batchEOB{NextAfter: nextAfter, BatchCount: batchCount}, nil
		}

		if gapKind := headerGetCI(h, "Autobus-Gap"); gapKind != "" {
			items = append(items, batchItem{
				Type:      "gap",
				Gap:       gapKind,
				NextAfter: headerGetCI(h, "Autobus-Next-After"),
				Reason:    headerGetCI(h, "Autobus-Gap-Reason"),
			})
			continue
		}

		if len(h) > 0 {
			rawCopy := append([]byte(nil), msg.Data...)
			items = append(items, batchItem{
				Type:      "record",
				Subject:   headerGetCI(h, "Nats-Subject"),
				Seq:       headerGetCI(h, "Nats-Sequence"),
				Timestamp: headerGetCI(h, "Nats-Time-Stamp"),
				Cursor:    headerGetCI(h, "Autobus-Cursor"),
				MsgID:     headerGetCI(h, "Nats-Msg-Id"),
				XPart:     headerGetCI(h, "X-Part"),
				XSeq:      headerGetCI(h, "X-Seq"),
				Headers:   h,
				Payload:   string(rawCopy),
				Raw:       rawCopy,
			})
			continue
		}

		var env errorEnvelope
		if json.Unmarshal(msg.Data, &env) == nil && env.Error != nil {
			return nil, batchEOB{}, &readBatchError{
				Kind:         "API_ERROR",
				APIError:     env.Error,
				PartialCount: len(items),
				Message: fmt.Sprintf(
					"read error %d/%d (%s): %s",
					env.Error.Code, env.Error.ErrCode, env.Error.Reason, env.Error.Description,
				),
			}
		}

		return nil, batchEOB{}, &readBatchError{
			Kind:         "API_ERROR",
			PartialCount: len(items),
			Message:      fmt.Sprintf("unexpected non-HMSG reply: %s", string(msg.Data)),
		}
	}
}

func isRetryablePublishErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, nats.ErrTimeout) ||
		errors.Is(err, nats.ErrDisconnected) ||
		errors.Is(err, nats.ErrNoResponders) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, jetstream.ErrNoStreamResponse) ||
		errors.Is(err, jetstream.ErrAsyncPublishTimeout) {
		return true
	}
	var apiErr *jetstream.APIError
	if errors.As(err, &apiErr) {
		return apiErr.Code == 503 || apiErr.Code == 504
	}
	return false
}

// Part 1: connected to node 1 only, alternating ordinary js.Publish and
// js.PublishAsync with jetstream.WithMsgID(...) while following the queue
// across SIGTERM of node 1 and SIGKILL of another node.
func runPart1() {
	url1 := reqEnv("FOREIGN_URL1")
	rwSeed := reqEnv("FOREIGN_RW_SEED")
	queue := reqEnv("FOREIGN_QUEUE")
	eventsPath := reqEnv("FOREIGN_EVENTS")
	stopFile := reqEnv("FOREIGN_STOP_FILE")
	ackedOut := reqEnv("FOREIGN_ACKED_OUT")
	readOut := reqEnv("FOREIGN_READ_OUT")

	var pubReconnects atomic.Int64
	var subReconnects atomic.Int64

	pubNc, err := nats.Connect(
		url1,
		nkeyOption(rwSeed),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(100*time.Millisecond),
		nats.ReconnectJitter(50*time.Millisecond, 50*time.Millisecond),
		nats.PingInterval(5*time.Second),
		nats.MaxPingsOutstanding(2),
		nats.ReconnectHandler(func(c *nats.Conn) {
			pubReconnects.Add(1)
			appendLine(eventsPath, "reconnected:pub:"+c.ConnectedUrl())
		}),
	)
	if err != nil {
		fatalf("connect pub: %v", err)
	}
	defer pubNc.Close()

	subNc, err := nats.Connect(
		url1,
		nkeyOption(rwSeed),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(100*time.Millisecond),
		nats.ReconnectJitter(50*time.Millisecond, 50*time.Millisecond),
		nats.PingInterval(5*time.Second),
		nats.MaxPingsOutstanding(2),
		nats.ReconnectHandler(func(c *nats.Conn) {
			subReconnects.Add(1)
			appendLine(eventsPath, "reconnected:sub:"+c.ConnectedUrl())
		}),
	)
	if err != nil {
		fatalf("connect sub: %v", err)
	}
	defer subNc.Close()

	assertf(
		len(pubNc.Servers()) >= 3 && len(pubNc.DiscoveredServers()) >= 2,
		"expected >=3 servers (>=2 discovered) from INFO.connect_urls, got servers=%v discovered=%v",
		pubNc.Servers(), pubNc.DiscoveredServers(),
	)

	appendLine(eventsPath, "connected:pub:"+pubNc.ConnectedUrl())
	appendLine(eventsPath, "connected:sub:"+subNc.ConnectedUrl())

	js, err := jetstream.New(pubNc, jetstream.WithPublishAsyncMaxPending(64))
	if err != nil {
		fatalf("jetstream.New: %v", err)
	}

	type recordEntry struct {
		Cursor  string
		MsgID   string
		Payload string
	}

	var mu sync.Mutex
	var acked []recordEntry
	var readItems []recordEntry
	var pubDone atomic.Bool
	var syncPubs, asyncPubs, dupHits, transientRetries, asyncDisconnects atomic.Int64

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		defer pubDone.Store(true)

		seq := 0
		initialSignaled := false
		for !fileExists(stopFile) {
			seq++
			msgID := fmt.Sprintf("p1-%d", seq)
			payload := fmt.Sprintf("p1-msg-%d", seq)
			useAsync := (seq % 2) == 0
			deadline := time.Now().Add(90 * time.Second)

			var ack *jetstream.PubAck
			for ack == nil {
				if time.Now().After(deadline) {
					fatalf("publish %s (async=%v) did not succeed within 90s", msgID, useAsync)
				}
				if !useAsync {
					ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
					pa, perr := js.Publish(ctx, queue, []byte(payload), jetstream.WithMsgID(msgID))
					cancel()
					if perr != nil {
						assertf(isRetryablePublishErr(perr), "non-retryable js.Publish error for %s: %v", msgID, perr)
						transientRetries.Add(1)
						time.Sleep(150 * time.Millisecond)
						continue
					}
					ack = pa
				} else {
					paf, perr := js.PublishAsync(queue, []byte(payload), jetstream.WithMsgID(msgID))
					if perr != nil {
						assertf(isRetryablePublishErr(perr), "non-retryable js.PublishAsync submit error for %s: %v", msgID, perr)
						transientRetries.Add(1)
						time.Sleep(150 * time.Millisecond)
						continue
					}
					timer := time.NewTimer(3 * time.Second)
					select {
					case pa := <-paf.Ok():
						timer.Stop()
						ack = pa
					case aerr := <-paf.Err():
						timer.Stop()
						if errors.Is(aerr, nats.ErrDisconnected) {
							asyncDisconnects.Add(1)
						}
						assertf(isRetryablePublishErr(aerr), "non-retryable js.PublishAsync ack error for %s: %v", msgID, aerr)
						transientRetries.Add(1)
						time.Sleep(150 * time.Millisecond)
					case <-timer.C:
						transientRetries.Add(1)
						time.Sleep(150 * time.Millisecond)
					}
				}
			}

			cursor, cerr := cursorFromPubAck(ack)
			if cerr != nil {
				fatalf("decode PubAck cursor for %s: %v", msgID, cerr)
			}
			if useAsync {
				asyncPubs.Add(1)
			} else {
				syncPubs.Add(1)
			}
			if ack.Duplicate {
				dupHits.Add(1)
			}

			mu.Lock()
			acked = append(acked, recordEntry{Cursor: cursor, MsgID: msgID, Payload: payload})
			ackedLen := len(acked)
			mu.Unlock()
			appendLine(ackedOut, fmt.Sprintf("%s\t%s\t%s", cursor, msgID, payload))

			if !initialSignaled && ackedLen >= 5 {
				initialSignaled = true
				appendLine(eventsPath, "initial_pub_done")
			}
			time.Sleep(80 * time.Millisecond)
		}
	}()

	go func() {
		defer wg.Done()
		var after string
		seenCursors := make(map[string]struct{})
		initialSignaled := false
		var stopDeadline time.Time

		for {
			req := map[string]any{
				"batch":     20,
				"max_bytes": 512 * 1024,
				"wait_ms":   1500,
			}
			if after != "" {
				req["after"] = after
			}
			items, eob, rerr := readVerifiedBatch(subNc, queue, req, 5*time.Second)
			if rerr == nil {
				for _, item := range items {
					assertf(item.Type == "record", "part 1 expected no gaps, got %+v", item)
					if _, dup := seenCursors[item.Cursor]; dup {
						fatalf("duplicate cursor received by follower: %s", item.Cursor)
					}
					seenCursors[item.Cursor] = struct{}{}
					readItems = append(readItems, recordEntry{
						Cursor:  item.Cursor,
						MsgID:   item.MsgID,
						Payload: item.Payload,
					})
				}
				after = eob.NextAfter
				if !initialSignaled && len(readItems) >= 5 {
					initialSignaled = true
					appendLine(eventsPath, "initial_read_done")
				}
			} else {
				time.Sleep(150 * time.Millisecond)
			}

			if pubDone.Load() {
				if stopDeadline.IsZero() {
					stopDeadline = time.Now().Add(60 * time.Second)
				}
				mu.Lock()
				want := len(acked)
				mu.Unlock()
				if len(readItems) >= want {
					break
				}
				if time.Now().After(stopDeadline) {
					fatalf("follower did not catch up: read=%d acked=%d", len(readItems), want)
				}
			}
		}
	}()

	wg.Wait()

	assertf(pubReconnects.Load() >= 2, "expected publisher to reconnect >=2 times, got %d", pubReconnects.Load())
	assertf(subReconnects.Load() >= 1, "expected follower to reconnect >=1 time, got %d", subReconnects.Load())
	assertf(syncPubs.Load() >= 5 && asyncPubs.Load() >= 5, "expected both sync and async publishes >=5, got sync=%d async=%d", syncPubs.Load(), asyncPubs.Load())
	assertf(len(readItems) == len(acked), "follower count %d != publisher acked count %d", len(readItems), len(acked))
	for i := range acked {
		assertf(readItems[i] == acked[i], "mismatch at record %d: read=%+v acked=%+v", i, readItems[i], acked[i])
	}

	var buf bytes.Buffer
	for _, r := range readItems {
		fmt.Fprintf(&buf, "%s\t%s\t%s\n", r.Cursor, r.MsgID, r.Payload)
	}
	if err := os.WriteFile(readOut, buf.Bytes(), 0o600); err != nil {
		fatalf("write readOut: %v", err)
	}

	fmt.Printf(
		"part 1 (go): acked=%d (js.Publish=%d js.PublishAsync=%d) read=%d dup_retries=%d async_disconnects=%d transient_retries=%d reconnects=pub:%d,sub:%d\n",
		len(acked), syncPubs.Load(), asyncPubs.Load(), len(readItems),
		dupHits.Load(), asyncDisconnects.Load(), transientRetries.Load(),
		pubReconnects.Load(), subReconnects.Load(),
	)
}

func runPart2Pieces() {
	url1 := reqEnv("FOREIGN_URL1")
	rwSeed := reqEnv("FOREIGN_RW_SEED")
	queue := reqEnv("FOREIGN_QUEUE")
	cursorFile := reqEnv("FOREIGN_CURSOR_FILE")
	outPath := reqEnv("FOREIGN_READ_OUT")
	eobStartFile := reqEnv("FOREIGN_EOB_START_FILE")

	nc, err := nats.Connect(url1, nkeyOption(rwSeed), nats.NoReconnect())
	if err != nil {
		fatalf("connect 2-pieces: %v", err)
	}
	defer nc.Close()

	var after string
	var collected []batchItem
	for b := 0; b < 2; b++ {
		req := map[string]any{"batch": 3, "max_bytes": 512 * 1024}
		if after != "" {
			req["after"] = after
		}
		items, eob, rerr := readVerifiedBatch(nc, queue, req, 5*time.Second)
		if rerr != nil {
			fatalf("batch %d failed: %v", b+1, rerr)
		}
		assertf(len(items) == 3, "expected 3 records in batch %d, got %d", b+1, len(items))
		for _, it := range items {
			assertf(it.Type == "record", "unexpected non-record item: %+v", it)
			collected = append(collected, it)
		}
		after = eob.NextAfter
		if b == 0 {
			if err := os.WriteFile(eobStartFile, []byte(after), 0o600); err != nil {
				fatalf("write eobStartFile: %v", err)
			}
		}
		if err := os.WriteFile(cursorFile, []byte(after), 0o600); err != nil {
			fatalf("write cursorFile: %v", err)
		}
	}

	var buf bytes.Buffer
	for _, r := range collected {
		fmt.Fprintf(&buf, "%s\t%s\t%s\n", r.Cursor, r.Payload, r.XPart)
	}
	if err := os.WriteFile(outPath, buf.Bytes(), 0o600); err != nil {
		fatalf("write outPath: %v", err)
	}
	fmt.Printf("part 2a (go): read %d records in 2 batches of 3, saved cursor %s\n", len(collected), after)
}

func runPart2Resume() {
	url2 := reqEnv("FOREIGN_URL2")
	rwSeed := reqEnv("FOREIGN_RW_SEED")
	queue := reqEnv("FOREIGN_QUEUE")
	cursorFile := reqEnv("FOREIGN_CURSOR_FILE")
	outPath := reqEnv("FOREIGN_READ_OUT")

	nc, err := nats.Connect(url2, nkeyOption(rwSeed), nats.NoReconnect())
	if err != nil {
		fatalf("connect 2-resume: %v", err)
	}
	defer nc.Close()

	rawCursor, err := os.ReadFile(cursorFile)
	if err != nil {
		fatalf("read cursorFile: %v", err)
	}
	after := strings.TrimSpace(string(rawCursor))
	assertf(after != "", "empty saved cursor")

	var collected []batchItem
	batches := 0
	for {
		items, eob, rerr := readVerifiedBatch(nc, queue, map[string]any{
			"after":     after,
			"batch":     3,
			"max_bytes": 512 * 1024,
		}, 5*time.Second)
		if rerr != nil {
			fatalf("resume read failed: %v", rerr)
		}
		batches++
		if len(items) == 0 {
			assertf(eob.BatchCount == 0, "expected empty batch count 0, got %d", eob.BatchCount)
			break
		}
		for _, it := range items {
			assertf(it.Type == "record", "unexpected non-record item: %+v", it)
			collected = append(collected, it)
		}
		after = eob.NextAfter
		if err := os.WriteFile(cursorFile, []byte(after), 0o600); err != nil {
			fatalf("update cursorFile: %v", err)
		}
	}

	f, err := os.OpenFile(outPath, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		fatalf("open outPath: %v", err)
	}
	for _, r := range collected {
		if _, err := fmt.Fprintf(f, "%s\t%s\t%s\n", r.Cursor, r.Payload, r.XPart); err != nil {
			_ = f.Close()
			fatalf("append outPath: %v", err)
		}
	}
	_ = f.Close()
	fmt.Printf("part 2a-resume (go): resumed after break on node 2, read %d more records across %d batch(es)\n", len(collected), batches)
}

func runPart2DropEob() {
	proxyURL := reqEnv("FOREIGN_PROXY_URL")
	rwSeed := reqEnv("FOREIGN_RW_SEED")
	queue := reqEnv("FOREIGN_QUEUE")
	startBytes, err := os.ReadFile(reqEnv("FOREIGN_EOB_START_FILE"))
	if err != nil {
		fatalf("read eob start cursor: %v", err)
	}
	startCursor := strings.TrimSpace(string(startBytes))
	outPath := reqEnv("FOREIGN_EOB_OUT")

	reconnectedCh := make(chan struct{}, 1)
	nc, err := nats.Connect(
		proxyURL,
		nkeyOption(rwSeed),
		nats.DontRandomize(),
		nats.MaxReconnects(20),
		nats.ReconnectWait(100*time.Millisecond),
		nats.ReconnectJitter(25*time.Millisecond, 25*time.Millisecond),
		// Pin reconnects back to the fault proxy rather than discovered nodes.
		nats.ReconnectToServer(func(servers []nats.Server, _ nats.ServerInfo) (*nats.Server, time.Duration) {
			for i := range servers {
				if servers[i].URL != nil && servers[i].URL.String() == proxyURL {
					return &servers[i], 100 * time.Millisecond
				}
			}
			return &servers[0], 100 * time.Millisecond
		}),
		nats.ReconnectHandler(func(_ *nats.Conn) {
			select {
			case reconnectedCh <- struct{}{}:
			default:
			}
		}),
	)
	if err != nil {
		fatalf("connect drop-eob proxy: %v", err)
	}
	defer nc.Close()

	savedCursor := startCursor
	_, _, rerr := readVerifiedBatch(nc, queue, map[string]any{
		"after":     savedCursor,
		"batch":     5,
		"max_bytes": 512 * 1024,
	}, 2500*time.Millisecond)
	assertf(rerr != nil, "expected first batch through drop-EOB proxy to fail without 204 EOB")
	var rbErr *readBatchError
	assertf(errors.As(rerr, &rbErr), "expected readBatchError, got %T: %v", rerr, rerr)
	assertf(rbErr.Kind == "MISSING_EOB", "expected MISSING_EOB, got %s: %v", rbErr.Kind, rbErr)
	assertf(rbErr.PartialCount > 0, "expected partial records before EOB drop, got %d", rbErr.PartialCount)
	discarded := rbErr.PartialCount
	assertf(savedCursor == startCursor, "savedCursor changed on failed batch")

	select {
	case <-reconnectedCh:
	case <-time.After(10 * time.Second):
		fatalf("proxy reconnect timeout")
	}

	items, eob, rerr := readVerifiedBatch(nc, queue, map[string]any{
		"after":     savedCursor,
		"batch":     5,
		"max_bytes": 512 * 1024,
	}, 5*time.Second)
	if rerr != nil {
		fatalf("retry after dropped EOB failed: %v", rerr)
	}
	assertf(len(items) == 5 && eob.BatchCount == 5, "expected 5 records on retry, got len=%d count=%d", len(items), eob.BatchCount)

	var buf bytes.Buffer
	for _, r := range items {
		fmt.Fprintf(&buf, "%s\t%s\t%s\n", r.Cursor, r.Payload, r.XPart)
	}
	if err := os.WriteFile(outPath, buf.Bytes(), 0o600); err != nil {
		fatalf("write eob out: %v", err)
	}
	fmt.Printf("part 2b (go): discarded %d unverified record(s) when 204 EOB dropped, retried from saved cursor and verified %d records\n", discarded, len(items))
}

func runPart2Trim() {
	url1 := reqEnv("FOREIGN_URL1")
	rwSeed := reqEnv("FOREIGN_RW_SEED")
	queue := reqEnv("FOREIGN_QUEUE")
	afterCursor := reqEnv("FOREIGN_AFTER_CURSOR")
	outPath := reqEnv("FOREIGN_TRIM_OUT")

	nc, err := nats.Connect(url1, nkeyOption(rwSeed), nats.NoReconnect())
	if err != nil {
		fatalf("connect 2-trim: %v", err)
	}
	defer nc.Close()

	items, eob, rerr := readVerifiedBatch(nc, queue, map[string]any{
		"after":     afterCursor,
		"batch":     20,
		"max_bytes": 512 * 1024,
	}, 5*time.Second)
	if rerr != nil {
		fatalf("read 2-trim failed: %v", rerr)
	}
	assertf(len(items) >= 3, "expected trimmed gap + 2 surviving records, got %d items", len(items))
	assertf(items[0].Type == "gap" && items[0].Gap == "trimmed", "expected leading trimmed gap, got %+v", items[0])
	assertf(items[0].NextAfter != "", "trimmed gap missing Autobus-Next-After")
	assertf(eob.BatchCount == len(items), "EOB count %d != items %d", eob.BatchCount, len(items))

	var buf bytes.Buffer
	for _, it := range items {
		if it.Type == "gap" {
			fmt.Fprintf(&buf, "gap\t%s\t%s\n", it.Gap, it.NextAfter)
		} else {
			fmt.Fprintf(&buf, "record\t%s\t%s\n", it.Cursor, it.Payload)
		}
	}
	if err := os.WriteFile(outPath, buf.Bytes(), 0o600); err != nil {
		fatalf("write trim out: %v", err)
	}
	fmt.Printf("part 2c (go): received trimmed gap (next_after=%s) + %d surviving records\n", items[0].NextAfter, len(items)-1)
}

func runPart3Ro() {
	url1 := reqEnv("FOREIGN_URL1")
	roSeed := reqEnv("FOREIGN_RO_SEED")
	queue := reqEnv("FOREIGN_QUEUE")

	// Token auth (no NKey) must be rejected with Authorization Violation.
	badNc, err := nats.Connect(url1, nats.Token("not-a-valid-token"), nats.NoReconnect())
	if err == nil {
		badNc.Close()
		fatalf("expected token auth to be rejected")
	}
	assertf(
		errors.Is(err, nats.ErrAuthorization) || strings.Contains(err.Error(), "Authorization Violation"),
		"unexpected error for token auth: %v", err,
	)

	var errMu sync.Mutex
	var asyncErrs []string
	nc, err := nats.Connect(
		url1,
		nkeyOption(roSeed),
		nats.NoReconnect(),
		nats.PermissionErrOnSubscribe(true),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, aerr error) {
			errMu.Lock()
			asyncErrs = append(asyncErrs, aerr.Error())
			errMu.Unlock()
		}),
	)
	if err != nil {
		fatalf("connect RO: %v", err)
	}
	defer nc.Close()

	// Publish with reply -> 403 JSON error envelope.
	reply, err := nc.Request(queue, []byte("ro-nope"), 3*time.Second)
	if err != nil {
		fatalf("RO request publish: %v", err)
	}
	var env errorEnvelope
	if err := json.Unmarshal(reply.Data, &env); err != nil || env.Error == nil {
		fatalf("expected error envelope, got %s", string(reply.Data))
	}
	assertf(env.Error.Code == 403 && env.Error.Reason == "permission_denied", "expected 403 permission_denied, got %+v", env.Error)

	// JetStream publish with RO key -> *jetstream.APIError (Code=403, ErrorCode=40006).
	js, err := jetstream.New(nc)
	if err != nil {
		fatalf("jetstream.New on RO: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	_, jsErr := js.Publish(ctx, queue, []byte("ro-js-nope"))
	cancel()
	var apiErr *jetstream.APIError
	assertf(errors.As(jsErr, &apiErr), "expected jetstream.APIError on RO js.Publish, got %v", jsErr)
	assertf(apiErr.Code == 403 && apiErr.ErrorCode == 40006, "expected 403/40006, got %+v", apiErr)

	// Non-inbox subscription -> non-fatal Permissions Violation, socket stays open.
	badSub, err := nc.SubscribeSync(queue)
	if err != nil {
		fatalf("RO subscribe: %v", err)
	}
	if err := nc.Flush(); err != nil {
		fatalf("flush after RO sub: %v", err)
	}
	_, subErr := badSub.NextMsg(500 * time.Millisecond)
	assertf(
		subErr != nil && (strings.Contains(subErr.Error(), "Permissions Violation") || errors.Is(subErr, nats.ErrPermissionViolation)),
		"expected non-fatal subscription permission violation, got %v", subErr,
	)

	// Publish without reply -> non-fatal Permissions Violation, socket stays open.
	if err := nc.Publish(queue, []byte("ro-noreply")); err != nil {
		fatalf("RO noreply publish: %v", err)
	}
	if err := nc.Flush(); err != nil {
		fatalf("flush after RO noreply publish: %v", err)
	}
	// Give async error handler a moment to receive the -ERR callback.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		errMu.Lock()
		n := len(asyncErrs)
		errMu.Unlock()
		if n >= 2 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	errMu.Lock()
	gotAsync := append([]string(nil), asyncErrs...)
	errMu.Unlock()
	assertf(len(gotAsync) >= 2, "expected >=2 async Permissions Violation errors, got %v", gotAsync)
	for _, msg := range gotAsync {
		assertf(strings.Contains(msg, "Permissions Violation"), "unexpected async error: %s", msg)
	}
	assertf(!nc.IsClosed(), "RO connection must stay open after non-fatal -ERR")

	// Same connection can still read after both non-fatal -ERR responses.
	items, _, rerr := readVerifiedBatch(nc, queue, map[string]any{"batch": 10, "max_bytes": 512 * 1024}, 5*time.Second)
	if rerr != nil {
		fatalf("RO read failed: %v", rerr)
	}
	assertf(len(items) >= 1 && items[0].Payload == "ref-seed-1", "expected ref-seed-1 readable by RO key, got %+v", items)

	fmt.Printf("part 3a (go): token auth refused, RO key got 403 (raw+JS), kept socket open on pub/sub -ERR (%d async), and read %d record(s)\n", len(gotAsync), len(items))
}

func runPart3Revoke() {
	url1 := reqEnv("FOREIGN_URL1")
	url2 := reqEnv("FOREIGN_URL2")
	revSeed := reqEnv("FOREIGN_REV_SEED")
	queue := reqEnv("FOREIGN_QUEUE")
	eventsPath := reqEnv("FOREIGN_EVENTS")

	closedCh := make(chan struct{}, 1)
	nc, err := nats.Connect(
		url1,
		nkeyOption(revSeed),
		nats.NoReconnect(),
		nats.ClosedHandler(func(_ *nats.Conn) {
			select {
			case closedCh <- struct{}{}:
			default:
			}
		}),
	)
	if err != nil {
		fatalf("connect rev key: %v", err)
	}
	defer nc.Close()

	before, err := nc.Request(queue, []byte("rev-before"), 3*time.Second)
	if err != nil {
		fatalf("publish before revoke: %v", err)
	}
	var ack pubAckEnvelope
	assertf(json.Unmarshal(before.Data, &ack) == nil && ack.Cursor != "" && ack.Error == nil, "bad pre-revoke ack: %s", string(before.Data))

	start := time.Now()
	appendLine(eventsPath, "rev_connected")

	select {
	case <-closedCh:
	case <-time.After(10 * time.Second):
		fatalf("live connection was not closed within 10s after key revocation")
	}
	closedMs := time.Since(start).Milliseconds()

	for _, target := range []string{url1, url2} {
		refused := false
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			again, cerr := nats.Connect(target, nkeyOption(revSeed), nats.NoReconnect())
			if cerr == nil {
				again.Close()
				time.Sleep(100 * time.Millisecond)
				continue
			}
			assertf(
				errors.Is(cerr, nats.ErrAuthorization) || strings.Contains(cerr.Error(), "Authorization Violation"),
				"unexpected reconnect error on %s after revoke: %v", target, cerr,
			)
			refused = true
			break
		}
		assertf(refused, "revoked key was not refused on %s", target)
	}

	fmt.Printf("part 3b (go): active socket closed %dms after key revoke; reconnect refused on nodes 1 and 2\n", closedMs)
}

func runPart3Conditions() {
	url1 := reqEnv("FOREIGN_URL1")
	rwSeed := reqEnv("FOREIGN_RW_SEED")
	queue := reqEnv("FOREIGN_QUEUE")

	nc, err := nats.Connect(url1, nkeyOption(rwSeed), nats.NoReconnect())
	if err != nil {
		fatalf("connect 3-conditions: %v", err)
	}
	defer nc.Close()

	infoMsg, err := nc.Request("$AB.API.PUB.INFO."+queue, nil, 3*time.Second)
	if err != nil {
		fatalf("PUB.INFO failed: %v", err)
	}
	var pubInfo pubInfoReply
	assertf(json.Unmarshal(infoMsg.Data, &pubInfo) == nil && pubInfo.Generation != "" && pubInfo.DedupWindowMs > 0, "bad pub info: %s", string(infoMsg.Data))

	// Wrong Autobus-Expected-Generation -> 409/40001 generation_changed.
	reqErrEnvelope := func(subj string, hdrs map[string]string, payload []byte) *apiErrorBody {
		m := &nats.Msg{Subject: subj, Data: payload, Header: nats.Header{}}
		for k, v := range hdrs {
			m.Header.Set(k, v)
		}
		resp, rerr := nc.RequestMsg(m, 3*time.Second)
		if rerr != nil {
			fatalf("request %s failed: %v", subj, rerr)
		}
		var env errorEnvelope
		assertf(json.Unmarshal(resp.Data, &env) == nil && env.Error != nil, "expected error envelope for %s, got %s", subj, string(resp.Data))
		return env.Error
	}

	wrongGen := reqErrEnvelope(queue, map[string]string{
		"Autobus-Expected-Generation": "00000000000000000000000000000000",
	}, []byte("bad-gen"))
	assertf(wrongGen.Code == 409 && wrongGen.ErrCode == 40001 && wrongGen.Reason == "generation_changed", "bad wrongGen: %+v", wrongGen)
	assertf(strings.Contains(wrongGen.Description, pubInfo.Generation), "expected active generation in %+v", wrongGen)

	badMin := reqErrEnvelope(queue, map[string]string{
		"Autobus-Min-Dedup-Ms": strconv.FormatUint(pubInfo.DedupWindowMs+60_000, 10),
	}, []byte("bad-min-dedup"))
	assertf(badMin.Code == 409 && badMin.ErrCode == 40002 && badMin.Reason == "dedup_window_too_short", "bad badMin: %+v", badMin)
	assertf(strings.Contains(badMin.Description, strconv.FormatUint(pubInfo.DedupWindowMs, 10)), "expected dedup window in %+v", badMin)

	unsup := reqErrEnvelope(queue, map[string]string{
		"Nats-Expected-Stream": "other",
	}, []byte("bad-expected"))
	assertf(unsup.Code == 400 && unsup.Reason == "unsupported_condition", "bad unsup: %+v", unsup)

	for _, pair := range [][2]string{
		{"Autobus-Cursor", "fake"},
		{"Nats-Subject", "fake"},
		{"status", "200"},
	} {
		e := reqErrEnvelope(queue, map[string]string{pair[0]: pair[1]}, []byte("bad-hdr"))
		assertf(e.Code == 400, "expected 400 for reserved header %s, got %+v", pair[0], e)
	}

	// Stock JetStream API probe ($JS.API.INFO) -> 403; unknown $AB.API.* -> 501.
	jsProbe := reqErrEnvelope("$JS.API.INFO", nil, nil)
	assertf(jsProbe.Code == 403 && jsProbe.Reason == "permission_denied", "bad $JS.API.INFO reply: %+v", jsProbe)

	abUnknown := reqErrEnvelope("$AB.API.NO_SUCH_ENDPOINT", nil, nil)
	assertf(abUnknown.Code == 501, "expected 501 for unknown $AB.API, got %+v", abUnknown)

	// Go jetstream.New + Stream(...) + AccountInfo(...) must give a clear refusal promptly (no hang).
	js, err := jetstream.New(nc)
	if err != nil {
		fatalf("jetstream.New failed unexpectedly: %v", err)
	}
	t0 := time.Now()
	sCtx, sCancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, streamErr := js.Stream(sCtx, "orders")
	sCancel()
	streamDur := time.Since(t0)
	var streamAPI *jetstream.APIError
	assertf(streamErr != nil && errors.As(streamErr, &streamAPI), "expected jetstream.APIError from js.Stream, got %T: %v", streamErr, streamErr)
	assertf(streamAPI.Code == 403 && streamAPI.ErrorCode == 40006, "expected 403/40006 from js.Stream, got %+v", streamAPI)
	assertf(streamDur < 2*time.Second, "js.Stream took too long (%v), expected fast refusal", streamDur)

	t1 := time.Now()
	aCtx, aCancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, acctErr := js.AccountInfo(aCtx)
	aCancel()
	acctDur := time.Since(t1)
	var acctAPI *jetstream.APIError
	assertf(acctErr != nil && errors.As(acctErr, &acctAPI), "expected jetstream.APIError from js.AccountInfo, got %T: %v", acctErr, acctErr)
	assertf(acctAPI.Code == 403 && acctAPI.ErrorCode == 40006, "expected 403/40006 from js.AccountInfo, got %+v", acctAPI)
	assertf(acctDur < 2*time.Second, "js.AccountInfo took too long (%v), expected fast refusal", acctDur)

	// Matching conditions + user header succeed, and request-only headers are stripped on readback.
	goodMsg := &nats.Msg{
		Subject: queue,
		Data:    []byte("good-cond"),
		Header: nats.Header{
			"Autobus-Expected-Generation": []string{pubInfo.Generation},
			"Autobus-Min-Dedup-Ms":        []string{"1000"},
			"X-Keep":                      []string{"kept-value"},
		},
	}
	goodResp, err := nc.RequestMsg(goodMsg, 3*time.Second)
	if err != nil {
		fatalf("valid condition publish failed: %v", err)
	}
	var goodAck pubAckEnvelope
	assertf(json.Unmarshal(goodResp.Data, &goodAck) == nil && goodAck.Cursor != "" && goodAck.Error == nil, "bad goodAck: %s", string(goodResp.Data))

	var found *batchItem
	var after string
	deadline := time.Now().Add(5 * time.Second)
	for found == nil && time.Now().Before(deadline) {
		req := map[string]any{"batch": 20, "max_bytes": 512 * 1024, "wait_ms": 1000}
		if after != "" {
			req["after"] = after
		}
		items, eob, rerr := readVerifiedBatch(nc, queue, req, 5*time.Second)
		if rerr != nil {
			fatalf("readback after good-cond failed: %v", rerr)
		}
		for i := range items {
			if items[i].Type == "record" && items[i].Cursor == goodAck.Cursor {
				it := items[i]
				found = &it
				break
			}
		}
		after = eob.NextAfter
	}
	assertf(found != nil, "could not find published record %s", goodAck.Cursor)
	assertf(headerGetCI(found.Headers, "X-Keep") == "kept-value", "missing X-Keep header: %+v", found.Headers)
	assertf(headerGetCI(found.Headers, "Autobus-Expected-Generation") == "", "Autobus-Expected-Generation was not stripped")
	assertf(headerGetCI(found.Headers, "Autobus-Min-Dedup-Ms") == "", "Autobus-Min-Dedup-Ms was not stripped")

	fmt.Printf(
		"part 3c (go): conditions/headers verified; js.Stream refused in %dms (%v); js.AccountInfo refused in %dms (%v)\n",
		streamDur.Milliseconds(), streamErr, acctDur.Milliseconds(), acctErr,
	)
}

func runPart3NoNodes() {
	url1 := reqEnv("FOREIGN_URL1")
	rwSeed := reqEnv("FOREIGN_RW_SEED")
	queue := reqEnv("FOREIGN_QUEUE")

	nc, err := nats.Connect(url1, nkeyOption(rwSeed), nats.NoReconnect())
	if err != nil {
		fatalf("connect 3-no-nodes: %v", err)
	}
	defer nc.Close()

	reply, err := nc.Request(queue, []byte("no-nodes"), 5*time.Second)
	if err != nil {
		fatalf("raw publish without nodes: %v", err)
	}
	var env errorEnvelope
	assertf(json.Unmarshal(reply.Data, &env) == nil && env.Error != nil, "expected error envelope, got %s", string(reply.Data))
	assertf(env.Error.Code == 503 && env.Error.ErrCode == 10008 && env.Error.Retryable, "expected 503/10008 retryable, got %+v", env.Error)

	js, err := jetstream.New(nc)
	if err != nil {
		fatalf("jetstream.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, jsErr := js.Publish(ctx, queue, []byte("no-nodes-js"))
	cancel()
	var apiErr *jetstream.APIError
	assertf(errors.As(jsErr, &apiErr) && apiErr.Code == 503 && apiErr.ErrorCode == 10008, "expected JS 503/10008, got %v", jsErr)

	items, _, rerr := readVerifiedBatch(nc, queue, map[string]any{"batch": 20, "max_bytes": 512 * 1024}, 5*time.Second)
	if rerr != nil {
		fatalf("read while node 3 down failed: %v", rerr)
	}
	assertf(len(items) >= 1, "expected committed records still readable, got %d", len(items))

	fmt.Printf("part 3d (go): shard without nodes returned 503/10008 (%s) on raw+JS publish while reads still returned %d record(s)\n", env.Error.Reason, len(items))
}

func wsWriteMaskedBinary(w io.Writer, payload []byte) error {
	var hdr []byte
	hdr = append(hdr, 0x82) // FIN + binary opcode
	n := len(payload)
	switch {
	case n <= 125:
		hdr = append(hdr, 0x80|byte(n))
	case n <= 65535:
		hdr = append(hdr, 0x80|126, byte(n>>8), byte(n))
	default:
		hdr = append(hdr, 0x80|127)
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(n))
		hdr = append(hdr, b[:]...)
	}
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return err
	}
	hdr = append(hdr, mask[:]...)
	masked := make([]byte, n)
	for i := range payload {
		masked[i] = payload[i] ^ mask[i&3]
	}
	if _, err := w.Write(hdr); err != nil {
		return err
	}
	_, err := w.Write(masked)
	return err
}

func wsReadServerFrame(r *bufio.Reader) (byte, []byte, error) {
	b0, err := r.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	b1, err := r.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	opcode := b0 & 0x0f
	masked := (b1 & 0x80) != 0
	length := uint64(b1 & 0x7f)
	switch length {
	case 126:
		var b [2]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(b[:]))
	case 127:
		var b [8]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return 0, nil, err
		}
		length = binary.BigEndian.Uint64(b[:])
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(r, mask[:]); err != nil {
			return 0, nil, err
		}
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i&3]
		}
	}
	return opcode, payload, nil
}

// Raw WebSocket check that the server itself rejects max_payload + 1 with
// -ERR 'Maximum Payload Violation' and closes the connection when a client
// bypasses nats.go's client-side payload check.
func rawOverPayloadServerCheck(wsURL, seedStr, queue string, overLen int) {
	u, err := url.Parse(wsURL)
	if err != nil {
		fatalf("parse wsURL: %v", err)
	}
	kp, err := nkeys.FromSeed([]byte(seedStr))
	if err != nil {
		fatalf("parse seed: %v", err)
	}
	pubKey, err := kp.PublicKey()
	if err != nil {
		fatalf("pub key: %v", err)
	}

	conn, err := net.DialTimeout("tcp", u.Host, 5*time.Second)
	if err != nil {
		fatalf("raw WS dial %s: %v", u.Host, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	var keyBytes [16]byte
	if _, err := rand.Read(keyBytes[:]); err != nil {
		fatalf("ws key rand: %v", err)
	}
	wsKey := base64.StdEncoding.EncodeToString(keyBytes[:])
	reqStr := fmt.Sprintf(
		"GET / HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n\r\n",
		u.Host, wsKey,
	)
	if _, err := io.WriteString(conn, reqStr); err != nil {
		fatalf("write WS upgrade: %v", err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		fatalf("read WS upgrade response: %v", err)
	}
	_ = resp.Body.Close()
	sum := sha1.Sum([]byte(wsKey + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	wantAccept := base64.StdEncoding.EncodeToString(sum[:])
	assertf(resp.StatusCode == http.StatusSwitchingProtocols && resp.Header.Get("Sec-WebSocket-Accept") == wantAccept,
		"bad WS handshake: status=%d accept=%q", resp.StatusCode, resp.Header.Get("Sec-WebSocket-Accept"))

	var textBuf string
	readUntil := func(substr string) {
		for !strings.Contains(textBuf, substr) {
			op, data, rerr := wsReadServerFrame(br)
			if rerr != nil {
				fatalf("raw WS read waiting for %q failed: %v (buf=%q)", substr, rerr, textBuf)
			}
			if op == 1 || op == 2 {
				textBuf += string(data)
			}
		}
	}

	readUntil("\r\n")
	crlf := strings.Index(textBuf, "\r\n")
	infoLine := textBuf[:crlf]
	textBuf = textBuf[crlf+2:]
	assertf(strings.HasPrefix(infoLine, "INFO "), "expected INFO, got %q", infoLine)
	var info struct {
		Nonce string `json:"nonce"`
	}
	assertf(json.Unmarshal([]byte(infoLine[5:]), &info) == nil && info.Nonce != "", "missing nonce in %q", infoLine)

	sigRaw, err := kp.Sign([]byte(info.Nonce))
	if err != nil {
		fatalf("sign nonce: %v", err)
	}
	connectJSON, _ := json.Marshal(map[string]any{
		"verbose":  false,
		"pedantic": false,
		"headers":  true,
		"protocol": 1,
		"nkey":     pubKey,
		"sig":      base64.RawURLEncoding.EncodeToString(sigRaw),
	})
	if err := wsWriteMaskedBinary(conn, []byte("CONNECT "+string(connectJSON)+"\r\nPING\r\n")); err != nil {
		fatalf("write CONNECT: %v", err)
	}
	readUntil("PONG\r\n")
	textBuf = strings.Replace(textBuf, "PONG\r\n", "", 1)

	if err := wsWriteMaskedBinary(conn, []byte(fmt.Sprintf("PUB %s _INBOX.over %d\r\n", queue, overLen))); err != nil {
		fatalf("write oversized PUB: %v", err)
	}

	sawErr := false
	for {
		op, data, rerr := wsReadServerFrame(br)
		if rerr != nil {
			break
		}
		if op == 1 || op == 2 {
			textBuf += string(data)
			if strings.Contains(textBuf, "Maximum Payload Violation") {
				sawErr = true
			}
		} else if op == 8 {
			break
		}
	}
	assertf(sawErr, "raw WS closed without Maximum Payload Violation (buf=%q)", textBuf)
}

func runPart4() {
	url1 := reqEnv("FOREIGN_URL1")
	rwSeed := reqEnv("FOREIGN_RW_SEED")
	queue := reqEnv("FOREIGN_QUEUE")
	outPath := reqEnv("FOREIGN_SIZE_OUT")

	nc, err := nats.Connect(url1, nkeyOption(rwSeed), nats.NoReconnect())
	if err != nil {
		fatalf("connect 4: %v", err)
	}
	defer nc.Close()

	maxPayload := int(nc.MaxPayload())
	assertf(maxPayload == 1024*1024, "expected max_payload=1048576, got %d", maxPayload)

	exactBuf := make([]byte, maxPayload)
	for i := range exactBuf {
		exactBuf[i] = byte((i*31 + 7) & 0xff)
	}
	expectedSha := sha256Hex(exactBuf)

	pubReply, err := nc.Request(queue, exactBuf, 10*time.Second)
	if err != nil {
		fatalf("exact max_payload publish failed: %v", err)
	}
	var ack pubAckEnvelope
	assertf(json.Unmarshal(pubReply.Data, &ack) == nil && ack.Cursor != "" && ack.Error == nil, "bad 1 MiB ack: %s", string(pubReply.Data))

	// Explicit max_bytes == max_payload must still return 413 too_large.
	_, _, rerr := readVerifiedBatch(nc, queue, map[string]any{
		"batch":     2,
		"max_bytes": maxPayload,
		"wait_ms":   3000,
	}, 10*time.Second)
	var rbErr *readBatchError
	assertf(errors.As(rerr, &rbErr) && rbErr.Kind == "API_ERROR" && rbErr.APIError != nil, "expected API_ERROR at 1 MiB max_bytes, got %v", rerr)
	assertf(rbErr.APIError.Code == 413 && rbErr.APIError.Reason == "too_large", "expected 413 too_large, got %+v", rbErr.APIError)
	requiredBytes := rbErr.APIError.RequiredBytes
	assertf(requiredBytes > uint64(maxPayload), "expected required_bytes > %d, got %d", maxPayload, requiredBytes)

	// Omitting max_bytes (server default) reads the exact 1 MiB record intact.
	defItems, defEob, defErr := readVerifiedBatch(nc, queue, map[string]any{
		"batch":   2,
		"wait_ms": 3000,
	}, 10*time.Second)
	if defErr != nil {
		fatalf("default read (omitting max_bytes) of 1 MiB record failed: %v", defErr)
	}
	assertf(len(defItems) == 1 && defEob.BatchCount == 1, "expected 1 record on default read, got len=%d count=%d", len(defItems), defEob.BatchCount)
	assertf(defItems[0].Cursor == ack.Cursor && len(defItems[0].Raw) == maxPayload && sha256Hex(defItems[0].Raw) == expectedSha, "default read SHA/len mismatch")

	// Reading with explicit max_bytes = 2 MiB also returns the exact 1 MiB record intact.
	items, eob, rerr := readVerifiedBatch(nc, queue, map[string]any{
		"batch":     2,
		"max_bytes": 2 * 1024 * 1024,
		"wait_ms":   3000,
	}, 10*time.Second)
	if rerr != nil {
		fatalf("2 MiB read failed: %v", rerr)
	}
	assertf(len(items) == 1 && eob.BatchCount == 1, "expected 1 record at 2 MiB, got len=%d count=%d", len(items), eob.BatchCount)
	assertf(items[0].Cursor == ack.Cursor && len(items[0].Raw) == maxPayload && sha256Hex(items[0].Raw) == expectedSha, "2 MiB read SHA/len mismatch")

	// One byte more: nats.go client-side enforcement returns ErrMaxPayload and keeps socket open.
	overBuf := make([]byte, maxPayload+1)
	_, overErr := nc.Request(queue, overBuf, 5*time.Second)
	assertf(errors.Is(overErr, nats.ErrMaxPayload), "expected nats.ErrMaxPayload for max_payload+1, got %v", overErr)
	assertf(!nc.IsClosed(), "connection must stay open after client-side ErrMaxPayload")
	if err := nc.Flush(); err != nil {
		fatalf("flush after client-side ErrMaxPayload: %v", err)
	}
	nc.Close()

	// Server-side check bypassing nats.go client limit.
	rawOverPayloadServerCheck(url1, rwSeed, queue, maxPayload+1)

	line := fmt.Sprintf("%s\t%d\t%s\n", ack.Cursor, maxPayload, expectedSha)
	if err := os.WriteFile(outPath, []byte(line), 0o600); err != nil {
		fatalf("write p4 out: %v", err)
	}
	fmt.Printf(
		"part 4 (go): exact %dB published & read back (sha256=%s, 1MiB read got 413 required=%d, omitted max_bytes succeeded); %dB rejected client-side and server-side\n",
		maxPayload, expectedSha[:12], requiredBytes, maxPayload+1,
	)
}

func runPart5Untrusted() {
	url1 := reqEnv("FOREIGN_URL1")
	rwSeed := reqEnv("FOREIGN_RW_SEED")

	nc, err := nats.Connect(url1, nkeyOption(rwSeed), nats.NoReconnect(), nats.Timeout(3*time.Second))
	if err == nil {
		nc.Close()
		fatalf("expected wss:// without private CA to fail against %s", url1)
	}
	fmt.Printf("part 5a (go): untrusted wss:// rejected (%v)\n", err)
}

func runPart5Tls() {
	url1 := reqEnv("FOREIGN_URL1")
	rwSeed := reqEnv("FOREIGN_RW_SEED")
	caFile := reqEnv("FOREIGN_CA_FILE")
	queue := reqEnv("FOREIGN_QUEUE")
	eventsPath := reqEnv("FOREIGN_EVENTS")
	goFile := reqEnv("FOREIGN_GO_FILE")
	outPath := reqEnv("FOREIGN_READ_OUT")

	var reconnects atomic.Int64
	nc, err := nats.Connect(
		url1,
		nkeyOption(rwSeed),
		nats.RootCAs(caFile),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(100*time.Millisecond),
		nats.ReconnectJitter(50*time.Millisecond, 50*time.Millisecond),
		nats.PingInterval(5*time.Second),
		nats.MaxPingsOutstanding(2),
		nats.ReconnectHandler(func(c *nats.Conn) {
			reconnects.Add(1)
			appendLine(eventsPath, "reconnected:tls:"+c.ConnectedUrl())
		}),
	)
	if err != nil {
		fatalf("connect wss with RootCAs: %v", err)
	}
	defer nc.Close()

	discovered := nc.DiscoveredServers()
	servers := nc.Servers()
	assertf(len(servers) >= 3 && len(discovered) >= 2,
		"expected >=3 servers (>=2 discovered) over wss://, got servers=%v discovered=%v",
		servers, discovered)
	for _, s := range discovered {
		assertf(strings.HasPrefix(s, "wss://"), "expected discovered server to preserve wss:// scheme, got %q", s)
	}

	appendLine(eventsPath, "connected:tls:"+nc.ConnectedUrl())

	publishOne := func(i int) {
		msgID := fmt.Sprintf("tls-%d", i)
		payload := fmt.Sprintf("tls-msg-%d", i)
		m := &nats.Msg{
			Subject: queue,
			Data:    []byte(payload),
			Header:  nats.Header{"Nats-Msg-Id": []string{msgID}},
		}
		resp, perr := nc.RequestMsg(m, 5*time.Second)
		if perr != nil {
			fatalf("wss publish %s failed: %v", msgID, perr)
		}
		var ack pubAckEnvelope
		assertf(json.Unmarshal(resp.Data, &ack) == nil && ack.Cursor != "" && ack.Error == nil, "bad wss ack: %s", string(resp.Data))
	}

	readAllCount := func(want int) []batchItem {
		var items []batchItem
		var after string
		deadline := time.Now().Add(8 * time.Second)
		for len(items) < want && time.Now().Before(deadline) {
			req := map[string]any{"batch": 20, "max_bytes": 512 * 1024, "wait_ms": 1000}
			if after != "" {
				req["after"] = after
			}
			batch, eob, rerr := readVerifiedBatch(nc, queue, req, 5*time.Second)
			if rerr != nil {
				time.Sleep(100 * time.Millisecond)
				continue
			}
			items = append(items, batch...)
			after = eob.NextAfter
		}
		return items
	}

	for i := 1; i <= 3; i++ {
		publishOne(i)
	}
	initialItems := readAllCount(3)
	assertf(len(initialItems) == 3, "expected 3 initial records over wss://, got %d", len(initialItems))

	appendLine(eventsPath, "tls_ready")

	failoverDeadline := time.Now().Add(20 * time.Second)
	for reconnects.Load() < 1 {
		if time.Now().After(failoverDeadline) {
			fatalf("nats.go did not reconnect over wss:// via INFO.connect_urls (%v) within 20s", servers)
		}
		time.Sleep(100 * time.Millisecond)
	}
	assertf(strings.HasPrefix(nc.ConnectedUrl(), "wss://"), "reconnected URL is not wss://: %s", nc.ConnectedUrl())

	whileDown := readAllCount(3)
	assertf(len(whileDown) == 3, "expected 3 records readable over wss:// on surviving node, got %d", len(whileDown))
	appendLine(eventsPath, "tls_read_while_down")

	goDeadline := time.Now().Add(45 * time.Second)
	for !fileExists(goFile) {
		if time.Now().After(goDeadline) {
			fatalf("timed out waiting for cluster recovery go signal in part 5")
		}
		time.Sleep(100 * time.Millisecond)
	}

	for i := 4; i <= 6; i++ {
		publishOne(i)
	}

	// Also verify JetStream publish helper over wss:// with private CA preserved.
	js, err := jetstream.New(nc)
	if err != nil {
		fatalf("jetstream.New over wss: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	jsAck, err := js.Publish(ctx, queue, []byte("tls-msg-7"), jetstream.WithMsgID("tls-7"))
	cancel()
	if err != nil {
		fatalf("js.Publish over wss failed: %v", err)
	}
	assertf(!jsAck.Duplicate && jsAck.Sequence > 0, "unexpected jsAck over wss: %+v", jsAck)

	finalItems := readAllCount(7)
	assertf(len(finalItems) == 7, "expected 7 records over wss://, got %d", len(finalItems))

	var buf bytes.Buffer
	for _, r := range finalItems {
		fmt.Fprintf(&buf, "%s\t%s\t%s\n", r.Cursor, r.MsgID, r.Payload)
	}
	if err := os.WriteFile(outPath, buf.Bytes(), 0o600); err != nil {
		fatalf("write tls read out: %v", err)
	}

	fmt.Printf(
		"part 5b (go): connected over wss:// to node 1 only with RootCAs, discovered %d connect_urls (%v), failed over keeping CA (reconnects=%d, now=%s), read while down, and verified 7 records\n",
		len(discovered), discovered, reconnects.Load(), nc.ConnectedUrl(),
	)
}

func main() {
	if len(os.Args) < 2 {
		fatalf("usage: foreign-go <part>")
	}
	switch os.Args[1] {
	case "1":
		runPart1()
	case "2-pieces":
		runPart2Pieces()
	case "2-resume":
		runPart2Resume()
	case "2-drop-eob":
		runPart2DropEob()
	case "2-trim":
		runPart2Trim()
	case "3-ro":
		runPart3Ro()
	case "3-revoke":
		runPart3Revoke()
	case "3-conditions":
		runPart3Conditions()
	case "3-no-nodes":
		runPart3NoNodes()
	case "4":
		runPart4()
	case "5-untrusted":
		runPart5Untrusted()
	case "5-tls":
		runPart5Tls()
	default:
		fatalf("unknown part: %s", os.Args[1])
	}
}
