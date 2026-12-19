# Goal evaluation on hya-bus

The built-in `hya/goal` can send one goal condition and the complete transcript to an independent evaluator. The public `hya goal` command still runs the worker loop. Only the evaluation step uses the new binary contract. A host with a prepared transcript can also call the binary driver directly.

## Contracts

Both revisions use namespace `goal/evaluation`, operation `evaluate`, major 1. The exact SHA-256 covers each linked file's UTF-8 bytes including the final newline. The [shared Rust library](../../shared/goal-evaluation/src/lib.rs) depends on neither plugin implementation.

| Revision | Request | Response |
|---|---|---|
| [1](../../shared/goal-evaluation/v1.json) | JSON object with string fields `condition` and `transcript` | JSON object with boolean `met` and optional string `reason` |
| [2](../../shared/goal-evaluation/v2.json) | Four-byte little-endian condition byte count, condition, transcript | One byte for `met` (0 or 1), reason |

Revision 2 strings are strict UTF-8. The last string extends to the end of the message. See the [borrowed codec](../../shared/goal-evaluation/src/binary.rs). Each complete request and response is bounded by 24 KiB including headers. Truncation changes the judgment and is forbidden.

## Authorization and upgrade order

For the CLI, set `HYA_BUS_DRIVER_POLICY` to the absolute path of the driver policy. The server policy alone does not grant the driver access. The [sample policy](policy.json) only authorizes a test fixture. The transcript includes user and assistant messages, tool names and phases. Only authorize a reviewed native provider trusted with this session data.

1. Keep the existing revision 1 rule while upgrading the provider. Add a separate exact rule for revision 2, using its own digest. To test both, use a dual-revision provider.
2. Upgrade the consumer. Each evaluation discovers the allowed exact contracts for the current session. The unique highest matching revision wins. Providers tied at the highest revision cause an error. The invocation names the selected provider and exact spec.
3. Remove revision 1 only after upgrading all consumers. With a dual provider but only revision 2 authorized, a revision 1 consumer sees an incompatible contract and fails. With an old provider and only revision 2 authorized there is no visible provider. Restore the revision 1 rule before rolling back a consumer.
4. With no session, no directory grant, no visible evaluator, a retired caller generation (discovery returns Unavailable), or a pre-directory SDK, the original hook and model fallback remain available. The evaluator model still comes from CLI, bundle configuration or the worker model. Incompatibility, ambiguity, other discovery errors and `discover_only` execution failures do not trigger fallback. After selection, failure, cancellation, a malformed response, a provider mismatch or a size violation ends that evaluation. Nothing retries via another revision, hook or model.

## Two host entry points

- `Driver.Run` remains asynchronous. Layout 4 SDKs expose the directory API. The normal Goal loop uses discovery and a single invocation per evaluation when authorized. Its revision 2 payload uses the binary codec independently of the direct binary route.
- For a single independent verdict, get the registered driver `hya/goal:goal` and call `NativeDriver::run_binary` with the current session, the revision 2 digest, `binary::Request { condition, transcript }.encode()?` and the desired monotonic deadline. Decode the returned bytes with `binary::Verdict::decode`. Check the returned provider and revision. This path validates both byte slices on the host task, uses exactly one revision 2 directory invocation, and never starts a worker or falls back. It does not run the full goal loop.

The packaged SDK must provide layout 4 and advertise `binary_driver` in the `sdk_features` list of `abi-manifest.json`. Older archives with the same version can lack this marker. A live host grant is still required. Older hosts can use the ordinary Driver through the existing ABI prefix.

## Reproduce the test

The [fixture](goal-evaluator/native/src/lib.rs) recognizes a fixed goal and assistant response plus a JSON-only test prompt for detecting unintended retries. It cannot evaluate general completion. It lives outside the release inventory. It needs the host and the layout 4 SDK built from this checkout; follow the setup in the [bundle guide](../../README.md). From the `bundle/` directory of this checkout, run the following commands on macOS or Linux.

```sh
export HOST="$(cd .. && pwd)"
export HYA_BIN="$HOST/target/debug/hya"
export PACKAGES="$PWD/target/goal-bus-test"
bash tests/hya-bus/build.sh "$HOST/target/debug/xtask" "$PACKAGES"
python3 scripts/test-goal-bus.py "$HYA_BIN" "$PACKAGES"
```

The test starts a local scripted model, uses a temporary home and database, and checks worker and judge request counts on each launch. Add `--legacy-goal /path/to/revision-1-goal.hyabundle --legacy-evaluator /path/to/revision-1-evaluator.hyabundle` to test both upgrade orders. Use `--parent /path/to/previous/hya --pinned-goal /path/to/legacy-sdk-goal.hyabundle` to reopen the same store with both hosts and both SDK builds. It removes the new provider before downgrading.

For a single-session test, use a host checkout containing the external driver harness. Build the host peer and run the ignored test explicitly. Use only local packages you trust.

```sh
cd "$HOST"
cargo build --locked -p hya-app --example test_v3_host_peer
HYA_BUS_CONSUMER="$PACKAGES/goal.hyabundle" \
HYA_BUS_PROVIDER="$PACKAGES/evaluator.hyabundle" \
HYA_BUS_SCENARIO="$PACKAGES/scenario.json" \
cargo test --locked -p hya-app --lib hya_bus_external_driver -- --ignored --nocapture
```

When the archive advertises the binary driver, the generated scenario also exercises a separate direct call before each worker run. The host checks the provider, revision and exact independent test vectors. With the grant withdrawn a direct call must fail with NotFound. The same driver and session must report the provider verdict, then the fallback verdict after policy withdrawal, then the provider verdict after restoration. No installed package is replaced in this test.
