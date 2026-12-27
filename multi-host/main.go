// Synthetic Loki push load: steady phase, backlog catch-up, tail. Stdlib only.
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	neturl "net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	url      = flag.String("url", "http://127.0.0.1:3100", "")
	scenario = flag.String("scenario", "concurrent", "concurrent|rolling|none")
	streams  = flag.Int("streams", 800, "")
	steady   = flag.Float64("steady-mb", 0.8, "steady MB/s, runs through all phases")
	steadyS  = flag.Int("steady-s", 30, "")
	backlog  = flag.Float64("backlog-mb", 1800, "")
	rate     = flag.Float64("rate-mb", 15, "catch-up MB/s")
	hot      = flag.Int("hot", 3, "hot streams (concurrent) / parallel file readers (rolling)")
	hotShare = flag.Float64("hot-share", 0.9, "concurrent: share of the backlog in hot streams")
	fileMB   = flag.Float64("file-mb", 15, "rolling: backlog per stream")
	tailS    = flag.Int("tail-s", 240, "")
	retry    = flag.Bool("retry", false, "retry 429/5xx with backoff (whole batch, like Vector)")
	seed     = flag.Int64("seed", 1, "")
	uneven   = flag.Bool("uneven", false, "stream rates between 0.5 and 1.5 of the average instead of equal ones; the total stays the same")
	batchB   = flag.Int("batch", 1<<20, "")
	qurl     = flag.String("query-url", "", "comma separated query endpoints")
	qconc    = flag.Int("query-conc", 0, "query workers")
	qrate    = flag.Float64("query-rate", 0, "open loop: start this many queries per minute, whatever the response time")
	qdelay   = flag.Int("query-delay-s", 0, "start queries this long after the burst starts")
	qdur     = flag.Int("query-dur-s", 60, "")
	offset   = flag.Duration("ts-offset", 0, "shift all log timestamps into the past (preload of historical data)")
	qfrom    = flag.Duration("query-from", 55*time.Minute, "query range start, ago")
	qto      = flag.Duration("query-to", 0, "query range end, ago")
)

type ctr struct{ sent, sentBytes, acked, ackedBytes, r429, r5xx, r4xx, errs atomic.Int64 }

var c, sc ctr
var rr, qn atomic.Int64

type lat struct {
	T  float64 `json:"t"`
	Ms float64 `json:"ms"`
	C  int     `json:"code"`
}

var lmu sync.Mutex
var pushes, queries []lat

func rec(d *[]lat, t time.Time, code int) {
	lmu.Lock()
	*d = append(*d, lat{float64(t.UnixMilli()) / 1e3, float64(time.Since(t).Microseconds()) / 1e3, code})
	lmu.Unlock()
}

func pick(u string, n *atomic.Int64) string {
	p := strings.Split(u, ",")
	return p[int(n.Add(1))%len(p)]
}

// full scan with a line filter and json parsing: deliberately heavy
func query() {
	q := neturl.Values{"query": {`sum by (level) (count_over_time({job="bench"} |= "a1" | json | duration_ms > 100 [1m]))`}, "start": {fmt.Sprint(time.Now().Add(-*qfrom).Unix())}, "end": {fmt.Sprint(time.Now().Add(-*qto).Unix())}, "step": {"60"}}
	t := time.Now()
	resp, err := qclient.Get(pick(*qurl, &qn) + "/loki/api/v1/query_range?" + q.Encode())
	code := 0
	if err == nil {
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		code = resp.StatusCode
	}
	rec(&queries, t, code)
	if code != 200 {
		time.Sleep(500 * time.Millisecond)
	}
}

var qclient = &http.Client{Timeout: 60 * time.Second}
var client = &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 64}}

func lbl(i int) string {
	return fmt.Sprintf(`{app="app-%d", container="c%d", job="bench", namespace="ns-%d", pod="app-%d-7d9f8b6c5-x%04d"}`, i%80, i%3, i%20, i%80, i)
}

var lv = []string{"info", "info", "info", "warn", "error", "debug"}
var paths = []string{"/api/v1/users", "/api/v1/orders", "/healthz", "/api/v2/search", "/internal/sync"}

// sent lines per ID prefix: every line carries "id":"<prefix>-<n>"
var ids sync.Map

func line(r *rand.Rand, i int, pre string) []byte {
	v, _ := ids.LoadOrStore(pre, new(atomic.Int64))
	id := v.(*atomic.Int64).Add(1) - 1
	return []byte(fmt.Sprintf(`{"level":"%s","msg":"request completed","method":"GET","path":"%s/%d","status":%d,"duration_ms":%d,"trace_id":"%016x%016x","client":"10.%d.%d.%d","user_agent":"synthetic-client/1.0","component":"http-server-%d","id":"%s-%d"}`,
		lv[r.Intn(len(lv))], paths[r.Intn(len(paths))], r.Intn(100000), 200+r.Intn(5)*100, r.Intn(3000), r.Uint64(), r.Uint64(), r.Intn(256), r.Intn(256), r.Intn(256), i%80, pre, id))
}

// weights: 1 for every stream, or evenly spaced from 0.5 to 1.5 in a fixed random order
func weights(n int) []float64 {
	w := make([]float64, n)
	for i, k := range rand.New(rand.NewSource(20261227)).Perm(n) {
		w[i] = 1
		if *uneven && n > 1 {
			w[i] = 0.5 + float64(k)/float64(n-1)
		}
	}
	return w
}

func pv(b []byte, f int, p []byte) []byte {
	b = append(b, byte(f<<3|2))
	b = binary.AppendUvarint(b, uint64(len(p)))
	return append(b, p...)
}

type strm struct {
	idx  int
	ents []byte
}

func (s *strm) add(ts time.Time, l []byte) {
	t := append([]byte{8}, binary.AppendUvarint(nil, uint64(ts.Unix()))...)
	t = append(t, 16)
	t = binary.AppendUvarint(t, uint64(ts.Nanosecond()))
	e := pv(nil, 1, t)
	e = pv(e, 2, l)
	s.ents = pv(s.ents, 2, e)
}

// snappy block format using literals only: valid, and cheap for the client.
func snappy(b []byte) []byte {
	o := binary.AppendUvarint(make([]byte, 0, len(b)+len(b)/65536*3+16), uint64(len(b)))
	for len(b) > 0 {
		n := min(len(b), 65536)
		o = append(o, 61<<2, byte(n-1), byte((n-1)>>8))
		o = append(o, b[:n]...)
		b = b[n:]
	}
	return o
}

func push(k *ctr, ss []*strm, lines, raw int) {
	var body []byte
	for _, s := range ss {
		if len(s.ents) == 0 {
			continue
		}
		body = pv(body, 1, append(pv(nil, 1, []byte(lbl(s.idx))), s.ents...))
	}
	body = snappy(body)
	k.sent.Add(int64(lines))
	k.sentBytes.Add(int64(raw))
	back := 500 * time.Millisecond
	for {
		req, _ := http.NewRequest("POST", pick(*url, &rr)+"/loki/api/v1/push", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/x-protobuf")
		req.Header.Set("Content-Encoding", "snappy")
		ts := time.Now()
		resp, err := client.Do(req)
		code := 0
		if err == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			code = resp.StatusCode
		}
		rec(&pushes, ts, code)
		switch {
		case code/100 == 2:
			k.acked.Add(int64(lines))
			k.ackedBytes.Add(int64(raw))
			return
		case code == 429:
			k.r429.Add(1)
		case code >= 500:
			k.r5xx.Add(1)
		case code >= 400:
			k.r4xx.Add(1)
			return
		default:
			k.errs.Add(1)
		}
		if !*retry {
			return
		}
		time.Sleep(back)
		back = min(back*2, 10*time.Second)
	}
}

func main() {
	flag.Parse()
	t0 := time.Now()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	// steady: one push per second touching every stream
	wg.Add(1)
	go func() {
		defer wg.Done()
		r := rand.New(rand.NewSource(*seed))
		per := *steady * 1e6 / float64(*streams)
		debt := make([]float64, *streams)
		w := weights(*streams)
		tk := time.NewTicker(time.Second)
		defer tk.Stop()
		for {
			ss := make([]*strm, *streams)
			n, raw := 0, 0
			for i := range ss {
				ss[i] = &strm{idx: i}
				debt[i] += per * w[i]
				for debt[i] > 0 {
					l := line(r, i, "s")
					ss[i].add(time.Now().Add(-*offset), l)
					debt[i] -= float64(len(l))
					n++
					raw += len(l)
				}
			}
			push(&sc, ss, n, raw)
			select {
			case <-stop:
				return
			case <-tk.C:
			}
		}
	}()
	time.Sleep(time.Duration(*steadyS) * time.Second)
	bs := time.Now()
	var qw sync.WaitGroup
	for i := 0; i < *qconc; i++ {
		qw.Add(1)
		go func() {
			defer qw.Done()
			time.Sleep(time.Duration(*qdelay) * time.Second)
			for e := time.Now().Add(time.Duration(*qdur) * time.Second); time.Now().Before(e); {
				query()
			}
		}()
	}
	if *qrate > 0 {
		qw.Add(1)
		go func() {
			defer qw.Done()
			st := bs.Add(time.Duration(*qdelay) * time.Second)
			for k := 0; float64(k) < *qrate*float64(*qdur)/60; k++ {
				time.Sleep(time.Until(st.Add(time.Duration(float64(k) * 60e9 / *qrate))))
				qw.Add(1)
				go func() { defer qw.Done(); query() }()
			}
		}()
	}
	if *scenario != "none" {
		var mu sync.Mutex
		next := bs
		pace := func(n int) { // global token pacing; a slow server delays, never bursts >1s
			mu.Lock()
			if d := time.Now().Add(-time.Second); next.Before(d) {
				next = d
			}
			next = next.Add(time.Duration(float64(n) / (*rate * 1e6) * 1e9))
			w := time.Until(next)
			mu.Unlock()
			time.Sleep(w)
		}
		// backlog timestamps cover the 40 minutes before the burst
		total := *backlog * 1e6
		send := func(r *rand.Rand, pre string, ids []int, bytesTotal float64) {
			done := 0.0
			w, credit := weights(len(ids)), make([]float64, len(ids))
			for done < bytesTotal {
				ss := make([]*strm, len(ids))
				for i, id := range ids {
					ss[i] = &strm{idx: id}
				}
				n, raw, j := 0, 0, len(ids)-1
				lim := min(float64(*batchB), bytesTotal-done)
				for float64(raw) < lim {
					// weighted round robin: every visit adds the weight, every line costs 1
					for credit[j] < 1 {
						j = (j + 1) % len(ids)
						credit[j] += w[j]
					}
					credit[j]--
					l := line(r, ids[j], pre)
					frac := (done + float64(raw)) / bytesTotal
					ss[j].add(bs.Add(-*offset-time.Duration((1-frac)*40*60*1e9)), l)
					n++
					raw += len(l)
				}
				pace(raw)
				push(&c, ss, n, raw)
				done += float64(raw)
			}
		}
		var bw sync.WaitGroup
		if *scenario == "concurrent" {
			for h := 0; h < *hot; h++ {
				bw.Add(1)
				go func() {
					defer bw.Done()
					send(rand.New(rand.NewSource(*seed+int64(h)+100)), fmt.Sprintf("h%d", h), []int{h}, total**hotShare/float64(*hot))
				}()
			}
			bw.Add(1)
			go func() {
				defer bw.Done()
				ids := make([]int, 0)
				for i := *hot; i < *streams; i++ {
					ids = append(ids, i)
				}
				send(rand.New(rand.NewSource(*seed+99)), "o", ids, total*(1-*hotShare))
			}()
		} else {
			q := make(chan int, *streams)
			for f := 0; f < int(*backlog / *fileMB); f++ {
				q <- f % *streams
			}
			close(q)
			for w := 0; w < *hot; w++ {
				bw.Add(1)
				go func() {
					defer bw.Done()
					for f := range q {
						send(rand.New(rand.NewSource(*seed+int64(f)+100)), fmt.Sprintf("f%d", f), []int{f}, *fileMB*1e6)
					}
				}()
			}
		}
		bw.Wait()
	}
	qw.Wait()
	be := time.Now()
	fmt.Fprintln(os.Stderr, "BURST_DONE")
	time.Sleep(time.Duration(*tailS) * time.Second)
	close(stop)
	wg.Wait()
	d := func(k *ctr) map[string]int64 {
		return map[string]int64{"lines": k.sent.Load(), "bytes": k.sentBytes.Load(), "acked_lines": k.acked.Load(), "acked_bytes": k.ackedBytes.Load(), "r429": k.r429.Load(), "r5xx": k.r5xx.Load(), "r4xx": k.r4xx.Load(), "neterr": k.errs.Load()}
	}
	sentIDs := map[string]int64{}
	ids.Range(func(k, v any) bool { sentIDs[k.(string)] = v.(*atomic.Int64).Load(); return true })
	json.NewEncoder(os.Stdout).Encode(map[string]any{"ids": sentIDs, "query_dur": *qdur, "t0": t0.Unix(), "burst_start": float64(bs.UnixMilli()) / 1e3, "burst_end": float64(be.UnixMilli()) / 1e3, "end": time.Now().Unix(), "burst_s": be.Sub(bs).Seconds(), "backlog": d(&c), "steady": d(&sc), "pushes": pushes, "queries": queries, "query_start": float64(bs.UnixMilli())/1e3 + float64(*qdelay)})
}
