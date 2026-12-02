-- wrk script for bench/compare: optional POST body (BENCH_METHOD=POST) and a
-- machine-readable result line with P50/P95/P99/P99.9 in microseconds.
-- wrk is closed-loop, so these percentiles omit queueing a fixed-rate
-- client would see (coordinated omission); compare them across gateways at
-- the same connection count, not as absolute SLO numbers.
if os.getenv("BENCH_METHOD") == "POST" then
  wrk.method = "POST"
  wrk.body = '{"id":12345,"name":"benchmark-item","tags":["a","b"],"qty":3}  '
  wrk.headers["Content-Type"] = "application/json"
end

function done(summary, latency, requests)
  local e = summary.errors
  io.write(string.format(
    'BENCH {"requests":%d,"duration_us":%d,"bytes":%d,' ..
    '"p50_us":%d,"p95_us":%d,"p99_us":%d,"p999_us":%d,"max_us":%d,' ..
    '"err_connect":%d,"err_read":%d,"err_write":%d,"err_status":%d,"err_timeout":%d}\n',
    summary.requests, summary.duration, summary.bytes,
    latency:percentile(50), latency:percentile(95), latency:percentile(99),
    latency:percentile(99.9), latency.max,
    e.connect, e.read, e.write, e.status, e.timeout))
end
