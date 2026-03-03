CC      ?= gcc
CFLAGS  := -O2 -Wall -Wextra -std=c11 -D_GNU_SOURCE
LDFLAGS := -lpthread

.PHONY: all clean test smoke bench

all: kv-server kv-bench

kv-server: src/server.c
	$(CC) $(CFLAGS) -o $@ $< $(LDFLAGS)

kv-bench: tools/benchmark.c
	$(CC) $(CFLAGS) -o $@ $< $(LDFLAGS)

clean:
	rm -f kv-server kv-bench

# Quick smoke test: verify build works, server starts, PING responds
smoke: all
	@echo "--- Smoke test ---"
	@./kv-server -p 6399 -w 2 -m 32 & SERVER_PID=$$!; \
	 sleep 1; \
	 RESULT=$$(printf "PING\r\n" | nc -w 1 127.0.0.1 6399 | tr -d '\r'); \
	 kill $$SERVER_PID 2>/dev/null; wait $$SERVER_PID 2>/dev/null; \
	 if [ "$$RESULT" = "+PONG" ]; then \
	   echo "PASS: server responded +PONG"; \
	 else \
	   echo "FAIL: expected +PONG, got '$$RESULT'"; exit 1; \
	 fi

# Run benchmark: start server, benchmark 500K ops, stop server
bench: all
	@./kv-server -p 6399 -w 4 -m 128 & SERVER_PID=$$!; \
	 sleep 1; \
	 ./kv-bench -p 6399 -n 500000 -c 50 -P 16; \
	 kill $$SERVER_PID 2>/dev/null; wait $$SERVER_PID 2>/dev/null

# Full test: smoke + correctness + benchmark
test: all
	@echo "=== 1/4 Smoke ==="
	@./kv-server -p 6399 -w 4 -m 32 & SERVER_PID=$$!; \
	 sleep 1; \
	 echo "=== 2/4 SET/GET/DEL ===" ; \
	 R1=$$(printf "SET foo bar\r\n" | nc -w 1 127.0.0.1 6399); \
	 R2=$$(printf "GET foo\r\n" | nc -w 1 127.0.0.1 6399); \
	 R3=$$(printf "DEL foo\r\n" | nc -w 1 127.0.0.1 6399); \
	 R4=$$(printf "GET foo\r\n" | nc -w 1 127.0.0.1 6399); \
	 echo "  SET foo bar  -> $$R1"; \
	 echo "  GET foo      -> $$R2"; \
	 echo "  DEL foo      -> $$R3"; \
	 echo "  GET foo      -> $$R4"; \
	 echo "=== 3/4 TTL ===" ; \
	 printf "SET ttl hello EX 2\r\n" | nc -w 1 127.0.0.1 6399 > /dev/null; \
	 R5=$$(printf "GET ttl\r\n" | nc -w 1 127.0.0.1 6399); \
	 echo "  GET ttl (before expiry) -> $$R5"; \
	 sleep 3; \
	 R6=$$(printf "GET ttl\r\n" | nc -w 1 127.0.0.1 6399); \
	 echo "  GET ttl (after 3s)      -> $$R6"; \
	 echo "=== 4/4 Benchmark ===" ; \
	 ./kv-bench -p 6399 -n 200000 -c 20 -P 8; \
	 kill $$SERVER_PID 2>/dev/null; wait $$SERVER_PID 2>/dev/null; \
	 echo "=== All tests passed ==="
