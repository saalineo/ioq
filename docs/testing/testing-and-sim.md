# Testing & Deterministic Simulation

Everything above the `Backend` trait runs identically against `SimBackend` ([src/ioq/sim_backend.mojo](file:///home/oxide/Desktop/ioq/src/ioq/sim_backend.mojo)), allowing cancellation races, short I/O, buffer-ring exhaustion, and shutdown timeouts to be fuzzed deterministically before touching kernel rings.

---

## 1. Configuring `SimBackend`

`SimBackend.__init__` accepts:
- `capacity`, `num_leases`, `lease_size`, `num_recv_chunks`, `recv_chunk_size`
- `seed` — SplitMix64-seeded PCG32 PRNG (`SimRng`)
- `simulate_zc` — emit `SEND_ZC` `F_MORE` / `F_NOTIF` pairs
- `max_delay` — maximum virtual-time CQE delay ticks
- `max_recv_chunks` — maximum chunks delivered per multishot recv
- `cancel_all_sq_full_retries` — simulated SQ-full retries during `try_cancel_all()`

Or construct `Shard[SimBackend](num_buffers=16, buffer_size=4096, op_capacity=64, seed=...)` directly.

---

## 2. Running the Test Suites

### Simulator & Core Unit Tests (No `liburing` Required)
```bash
for f in \
  tests/test_token_and_errors.mojo \
  tests/test_lease_and_recv_pool.mojo \
  tests/test_op_table.mojo \
  tests/test_ownership.mojo \
  tests/test_sim_backend.mojo \
  tests/test_shard_and_timer.mojo \
  tests/test_shutdown.mojo; do
  pixi run mojo -I . "$f"
done
```

### 1,000,000-Seed Simulator Fuzzer
```bash
pixi run mojo build -I . tests/sim_fuzz.mojo -o build/sim_fuzz
./build/sim_fuzz
./build/sim_fuzz --seed 42   # replay a specific seed
```

### Compile-Fail & Runtime Abort-Guard Suites
```bash
bash scripts/test_compile_fail.sh       # 16 cases in tests/compile_fail/
pixi run test-compile-fail              # 18 cases in tests/test_compile_fail.py
python3 tests/test_pool_aborts.py       # 11 LeasePool / RecvRingTracker abort checks
python3 tests/test_sim_backend_aborts.py # 9 SimBackend abort checks
```

### Real-Kernel `UringBackend`, Networking, File I/O & Coordinator Tests
Requires `liburing-ffi` and Linux `>= 6.1`:

```bash
for f in \
  tests/test_net.mojo \
  tests/test_file_short_io.mojo \
  tests/test_uring_backend.mojo \
  tests/test_uring_file_and_crash.mojo \
  tests/test_pthread_affinity.mojo \
  tests/test_msg_ring.mojo \
  tests/test_coordinator.mojo \
  tests/test_kqueue_backend.mojo \
  tests/m2_echo_test.mojo \
  tests/test_echo_stress.mojo; do
  name="$(basename "$f" .mojo)"
  pixi run bash scripts/build_mojo.sh "$f" "build/$name"
  "./build/$name"
done
python3 tests/test_crash_and_shutdown.py
pixi run build-tests && ./build/test_uring
```

### Chaos Soak Test (`tests/stress_m2.py`)
```bash
pixi run bash scripts/build_mojo.sh tests/stress_server.mojo build/stress_server
./scripts/run_m2_soak.sh --30m-only
```
