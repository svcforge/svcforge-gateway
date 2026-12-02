-- wrk script for bench/compare. Environment:
--   BENCH_METHOD=POST   send POST with a body
--   BENCH_BODY_BYTES=N  POST body size (default: a 64-byte JSON document)
--   BENCH_STATUS=1      also count responses per status code (slower: wrk
--                       then parses every response in Lua)
-- done() prints one machine-readable line, `BENCH {json}`, with P50/P95/P99/
-- P99.9 in microseconds. wrk is closed-loop, so these percentiles omit
-- queueing a fixed-rate client would see (coordinated omission); compare them
-- across gateways at the same connection count, not as absolute SLO numbers.
if os.getenv("BENCH_METHOD") == "POST" then
  wrk.method = "POST"
  local size = tonumber(os.getenv("BENCH_BODY_BYTES") or "0") or 0
  if size > 0 then
    wrk.body = string.rep("x", size)
    wrk.headers["Content-Type"] = "application/octet-stream"
  else
    wrk.body = '{"id":12345,"name":"benchmark-item","tags":["a","b"],"qty":3}  '
    wrk.headers["Content-Type"] = "application/json"
  end
end

local threads = {}
function setup(thread)
  table.insert(threads, thread)
end

local count_status = (os.getenv("BENCH_STATUS") or "") ~= ""
if count_status then
  function init()
    statuses = {}
  end
  function response(status)
    statuses[status] = (statuses[status] or 0) + 1
  end
end

local function status_json()
  local total = {}
  for _, thread in ipairs(threads) do
    local counts = thread:get("statuses")
    if counts then
      for code, n in pairs(counts) do total[code] = (total[code] or 0) + n end
    end
  end
  local parts = {}
  for code, n in pairs(total) do table.insert(parts, string.format('"%d":%d', code, n)) end
  table.sort(parts)
  return "{" .. table.concat(parts, ",") .. "}"
end

function done(summary, latency, requests)
  local e = summary.errors
  io.write(string.format(
    'BENCH {"requests":%d,"duration_us":%d,"bytes":%d,' ..
    '"p50_us":%d,"p95_us":%d,"p99_us":%d,"p999_us":%d,"max_us":%d,' ..
    '"err_connect":%d,"err_read":%d,"err_write":%d,"err_status":%d,"err_timeout":%d,"statuses":%s}\n',
    summary.requests, summary.duration, summary.bytes,
    latency:percentile(50), latency:percentile(95), latency:percentile(99),
    latency:percentile(99.9), latency.max,
    e.connect, e.read, e.write, e.status, e.timeout,
    count_status and status_json() or "{}"))
end
