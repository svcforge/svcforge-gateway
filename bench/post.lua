-- POST a fixed 64-byte JSON body for the http_*_post benchmark scenarios.
wrk.method = "POST"
wrk.body = '{"id":12345,"name":"benchmark-item","tags":["a","b"],"qty":3}  '
wrk.headers["Content-Type"] = "application/json"
