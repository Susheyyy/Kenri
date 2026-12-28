package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestResolveRequestIDValidationAndReplacement(t *testing.T) {
	validCases := []string{
		"req-123_abc.XYZ",
		strings.Repeat("a", maxRequestIDLen),
	}
	for _, tc := range validCases {
		if got := ResolveRequestID(tc); got != tc {
			t.Fatalf("ResolveRequestID(%q) = %q, want unchanged", tc, got)
		}
	}

	invalidCases := []struct {
		name string
		raw  string
	}{
		{name: "empty", raw: ""},
		{name: "whitespace", raw: "   "},
		{name: "oversized", raw: strings.Repeat("x", maxRequestIDLen+1)},
		{name: "crlf_injection", raw: "abc\r\nroute=/evil"},
		{name: "space_injection", raw: "abc status=200"},
		{name: "non_ascii", raw: "req-héllo"},
		{name: "quotes", raw: `req-"bad"`},
	}
	for _, tc := range invalidCases {
		got := ResolveRequestID(tc.raw)
		if got == tc.raw || !isValidRequestID(got) {
			t.Fatalf("%s: ResolveRequestID(%q) = %q, want fresh valid bounded ASCII ID", tc.name, tc.raw, got)
		}
	}
}

func TestRequestIDEchoLoggingAndWorkerForwarding(t *testing.T) {
	var workerReqID string
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		workerReqID = r.Header.Get("X-Request-Id")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer worker.Close()

	var logs bytes.Buffer
	metrics := &Metrics{}
	mux := NewMuxWithConfig(APIConfig{
		Metrics: metrics,
		Worker: PacketWorkerConfig{
			URL:       worker.URL,
			AuthToken: "test-worker-token",
		},
	})
	handler := WrapWithMiddleware(mux, nil, metrics, &logs)

	// 1. Valid client X-Request-Id is echoed, logged, and forwarded to worker-packet.
	body := `{"scheme_id":"in.example.merit-scholarship","version":"0.2.0","as_of":"2026-12-10","consent":true,"inputs":{}}`
	req := httptest.NewRequest(http.MethodPost, "/v1/packets", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-Id", "client-trace-42")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("valid packet request status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("X-Request-Id"); got != "client-trace-42" {
		t.Fatalf("response X-Request-Id = %q, want client-trace-42", got)
	}
	if workerReqID != "client-trace-42" {
		t.Fatalf("worker X-Request-Id = %q, want client-trace-42", workerReqID)
	}
	if !strings.Contains(logs.String(), "request_id=client-trace-42") {
		t.Fatalf("log line missing request_id=client-trace-42: %q", logs.String())
	}

	// 2. Oversized / invalid X-Request-Id is replaced cleanly in response, log, and worker call.
	logs.Reset()
	workerReqID = ""
	badID := strings.Repeat("Z", maxRequestIDLen+10) + "\r\ninjected"
	reqBad := httptest.NewRequest(http.MethodPost, "/v1/packets", strings.NewReader(body))
	reqBad.Header.Set("Content-Type", "application/json")
	reqBad.Header.Set("X-Request-Id", badID)
	recBad := httptest.NewRecorder()
	handler.ServeHTTP(recBad, reqBad)

	if recBad.Code != http.StatusOK {
		t.Fatalf("packet request with replaced ID status = %d, want 200", recBad.Code)
	}
	replaced := recBad.Header().Get("X-Request-Id")
	if replaced == "" || replaced == badID || !isValidRequestID(replaced) {
		t.Fatalf("response X-Request-Id = %q, want fresh valid ID", replaced)
	}
	if workerReqID != replaced {
		t.Fatalf("worker X-Request-Id = %q, want replaced ID %q", workerReqID, replaced)
	}
	if !strings.Contains(logs.String(), "request_id="+replaced) {
		t.Fatalf("log line missing replaced request_id=%s: %q", replaced, logs.String())
	}
	if strings.Contains(logs.String(), "injected") {
		t.Fatalf("log line leaked injected content: %q", logs.String())
	}
}

func TestPrometheusLatencyHistogramMetrics(t *testing.T) {
	m := &Metrics{}
	m.RecordDuration(http.MethodGet, "/v1/schemes", 4*time.Millisecond)
	m.RecordDuration(http.MethodGet, "/v1/schemes", 80*time.Millisecond)
	m.RecordDuration("CUSTOM_METHOD", "", 2*time.Second)

	out := m.Render()

	wantSnippets := []string{
		"# HELP kenri_http_request_duration_seconds ",
		"# TYPE kenri_http_request_duration_seconds histogram",
		`kenri_http_request_duration_seconds_bucket{method="GET",route="/v1/schemes",le="0.005"} 1`,
		`kenri_http_request_duration_seconds_bucket{method="GET",route="/v1/schemes",le="0.05"} 1`,
		`kenri_http_request_duration_seconds_bucket{method="GET",route="/v1/schemes",le="0.1"} 2`,
		`kenri_http_request_duration_seconds_bucket{method="GET",route="/v1/schemes",le="+Inf"} 2`,
		`kenri_http_request_duration_seconds_sum{method="GET",route="/v1/schemes"} 0.084`,
		`kenri_http_request_duration_seconds_count{method="GET",route="/v1/schemes"} 2`,
		`kenri_http_request_duration_seconds_bucket{method="OTHER",route="unknown",le="1"} 0`,
		`kenri_http_request_duration_seconds_bucket{method="OTHER",route="unknown",le="2.5"} 1`,
		`kenri_http_request_duration_seconds_count{method="OTHER",route="unknown"} 1`,
	}
	for _, s := range wantSnippets {
		if !strings.Contains(out, s) {
			t.Errorf("metrics output missing %q\nfull output:\n%s", s, out)
		}
	}
}

func TestMiddlewareRecordsDurationHistogramOnMetricsEndpoint(t *testing.T) {
	metrics := &Metrics{}
	var logs bytes.Buffer
	handler := WrapWithMiddleware(NewMuxWithMetrics(metrics, ""), nil, metrics, &logs)

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", rec.Code)
	}

	mReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	mRec := httptest.NewRecorder()
	handler.ServeHTTP(mRec, mReq)
	if mRec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", mRec.Code)
	}
	body := mRec.Body.String()
	if !strings.Contains(body, `kenri_http_request_duration_seconds_count{method="GET",route="/healthz"} 1`) {
		t.Fatalf("/metrics missing /healthz histogram count:\n%s", body)
	}
}
