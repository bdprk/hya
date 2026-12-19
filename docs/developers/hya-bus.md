# hya-bus

Use **hya-bus** when one native extension needs a capability another extension can provide. A driver can call a text normalizer implemented by a bundle that also owns a hook or runs a service. Both authors share the contract. Neither needs to know which other interfaces the peer implements.

## What changes for authors

Install and sign the bundle as described in [Building bundles](bundles.md). Keep the [Native v3](native-abi.md) entry point. For new inter-plugin calls, publish a contract and use the directory in place of probing bundle names and manually invoking matching hooks. Existing hooks keep their ordering, return and authorization semantics. Session mutations, event reducers, provider streams and permission decisions continue to use the corresponding host interfaces.

Use the [independent SDK release](native-abi.md#1-get-hya-bundle-sdk) (layout 4). Depend on `hya-bus` for the public interface. It shares native types and registration macros with `hya-bundle-sdk`, which remains available for existing plugins. Import one entry point per crate. Older archives (layouts 1–3) do not supply the directory facade.

```toml
[dependencies]
hya-bus = { version = "1", path = "../sdk/crates/hya-bus" }
```

The SDK major is a source compatibility boundary, **not** a bus contract or a grant. A consumer built with a newer 1.x SDK can still run without the directory if it declares `16@1` optional and checks `bus::available(ctx)` before use. A required interface must be granted. Discovery still matches an exact operation major, revision and schema digest. Do not infer any of these from the SDK version.

Only trusted native libraries should be loaded. They share the host process. Protocol checks restrict host-mediated operations and cannot sandbox native code.

## Enable authorized routes

Set `HYA_BUS_POLICY` to the absolute path of a JSON file **before starting the server**. Both server and driver policies must be regular files of at most 1 MiB. Invalid or oversized files grant no routes, including after a reload. The bus has no routes by default. Each rule names an exact caller and provider, operation, major, revision and SHA-256 digest. An optional `session` restricts that rule to one session ID. The caller and provider must both be present in the bound session view. The following policy permits only the first revision of the sample operation.

```json
{
  "rules": [
    {
      "caller": "test/bus-client",
      "provider": "test/bus-a",
      "namespace": "test/text",
      "operation": "normalize",
      "major": 1,
      "revision": 1,
      "schema_sha256": "902bef3ca7ef6f2aad163a43ffa460e2879f7666602af2c6474305fd01b95212"
    }
  ]
}
```

This sample hashes the UTF-8 bytes of `UTF-8 String -> UTF-8 String, trim` without a newline. Use a versioned contract file covering both request and reply in a real integration. Its bytes must match at both ends. Transport encoding is independent of the contract. The host checks the digest and envelope, and each peer validates the application bytes it decodes.

Set `"discover_only": true` next to `"rules"` to allow discovery without execution. It defaults to false. Edit the configured file and explicitly refresh the installed bundle catalog with `hya bundle refresh` to replace the rule set. An unreadable or invalid file clears all routes. The path must name a regular file of at most 1 MiB. Anything else, such as a FIFO, a device or a larger file, counts as unreadable and is never read. To withdraw access use `{"rules":[]}` and refresh. Calls already admitted may complete. A change to the environment variable itself requires a server restart. A newly enabled interface requires a fresh negotiation. Unconfigured and offline hosts keep their original interface set.

Installing, disabling or replacing a plugin updates the global catalog. An existing session keeps its pinned view until a session reload (for example, `/reload`) can take effect. New sessions see the published view. Revoking access in the policy applies to pinned sessions too. A retired provider rejects fresh execution even when its metadata remains pinned.

### Opt in a headless driver

A bundle command that launches a session driver can opt in with its own absolute `HYA_BUS_DRIVER_POLICY` path. Use the same JSON format as the server policy. Prefix the driver command with `HYA_BUS_DRIVER_POLICY="$PWD/normalize-policy.json"` to apply the sample rule to a single launch.

The scope is the driver launch. Set this variable for the intended command only. The server reads `HYA_BUS_POLICY` independently. A server policy alone never grants access to a CLI driver. A relative path, an unset variable or pure mode leaves the driver without a directory grant. An invalid file at an absolute path grants no routes. Offline database commands and ordinary CLI operations retain their previous interfaces. CLI service startup rules still apply, so a server-only service cannot supply a driver process.

To roll back a driver, omit the variable at the next launch. A consumer that requires the directory must be downgraded or removed before running on a host without that interface. Optional consumers should exercise the legacy path on an older host before deployment.

## Publish

Include `apis` in `runtime.capabilities` alongside your existing roles. In `BundleAuthor::describe` call `hya_bus::offer(&mut description, 42, "normalize", false, [spec])`. The arguments select the export handle, name, service startup requirement and supported exact revisions. Register `hya_bus::register_interface!(router, provider)` after importing `hya_bus::provider`. Implement `provider::Handler` for your bundle. Check the handle and contract in `ExecuteCapabilityRequest`, decode the payload, and return the same exact contract and the encoded response in `ExecuteCapabilityResponse`.

Use nonzero handles and one row per supported revision. Namespace and operation are each at most 64 bytes, use lower-case ASCII letters, digits, underscores, dots, hyphens or slashes, and cannot contain empty, dot or parent path segments. The first namespace segment cannot be `hya` or `host`. Major and revision numbers are positive. Each bundle can advertise up to 64 rows. Offering a capability does not publish an HTTP route or require a directory grant. A native service must successfully finish START before its capability can run.

## Consume

For optional support, add the interface to `runtime` in `bundle.yaml`, keeping any other declarations.

```yaml
optional_interfaces:
  - { interface_id: 16, min_revision: 1 }
```

Add `bus::requirement()` to `DescribeResponse.optional`. For a mandatory dependency use `required_interfaces` and `DescribeResponse.requires` instead. The two lists cannot contain the same interface. Use `bus::available(ctx)` for a pre-call fallback to older hosts. Do not replay a failed invocation via another path.

```rust
use hya_bus::{CallContext, CallError, Spec, discover, invoke, status::STATUS_FAILED_PRECONDITION};

async fn normalize(ctx: &CallContext<'_>, spec: Spec, text: &str)
    -> Result<Vec<u8>, CallError>
{
    let result = discover(ctx, &[spec], None).await?;
    let row = result.selected().ok_or(STATUS_FAILED_PRECONDITION)?;
    let reply = invoke(ctx, &row.spec, Some(&row.provider), text.as_bytes().to_vec()).await?;
    Ok(reply.payload)
}
```

Discover accepts one to eight distinct revisions of one operation and major. It reports up to 32 compatible visible rows. If there are more, narrow the request to a provider. The highest compatible revision wins. When multiple providers tie, `selected()` returns `None`. Use `matches()` to present the choices, then select explicitly. A missing or hidden provider returns NOT_FOUND. Visible but incompatible contracts and ambiguous invocations return FAILED_PRECONDITION.

If the caller already knows the exact revision it can invoke directly. Each invocation binds once and resolves afresh. Supplying a provider fixes its logical identity. Omitting it allows substitution only for the same exact revision and digest. No response contains a native handle. A provider cannot forward the Execute context to another host call. Cancellation propagates from the parent call.

### Payload sizes

`bus::MAX_PAYLOAD` is **16 MiB per request or reply**. Pass the complete byte vector to `bus::invoke`. The SDK restores it before calling the provider and returns the complete reply to the consumer. Each direction chooses its representation independently, for both Protobuf and ProtoJSON.

| Business payload | Ordinary Invoke and Execute RPCs |
| --- | --- |
| 0 through 24 KiB | Bytes in the message's `payload` field |
| Over 24 KiB through 16 MiB | Empty `payload` field and one `MEDIA_OPAQUE` attachment containing all bytes |
| Over 16 MiB | `RESOURCE_EXHAUSTED` |

The encoded control message still has a 64 KiB limit. Keep routing metadata small. Leave attachment handling to the SDK. The provider's `bus::offer` sets `DescribeResponse.bus_attachments` (field 13). The host checks the live provider's declaration before sending an attached request. A provider without that flag can still serve inline requests. A larger request fails with `FAILED_PRECONDITION` before Execute. Older consumers can reject a large reply after execution, so upgrade both peers before relying on this feature and never replay a failed invocation.

### Repeated calls

When the business protocol fixes the revision and digest and permits any unique compatible provider, use one call per operation.

```rust
let reply = hya_bus::bus::invoke(ctx, &spec, None, payload).await?;
```

Use discovery when you need to choose a revision, present a choice, or distinguish an empty directory before deciding whether to use another route. A missing response after dispatch does not establish that the operation had no effect. Never automatically retry a write through a second provider.

A session driver can make multiple calls during its existing run. Keep each call within its own live parent context. Reusing a value such as the contract digest is safe. Caching permissions, native handles or a previous session binding can route work to a retired instance.

The host checks the current project roots and pins the work view for each invocation. It skips skill enumeration for capability calls, since Execute cannot access skills. Lookup walks only the operation bucket, with at most eight accepted revisions per row. It retains the first match inline and continues checking for ties and overflow. A loaded provider without services still passes the retirement, policy, deadline and cancellation checks before Execute. Service providers keep their START barrier.

The wait graph tracks physical instances across sessions. While A waits for B, a reverse B → A call between those same instances returns `Unavailable`, even in an unrelated session. Advisory cancellation cancels borrowed bus calls without expiring the tool's own cleanup scope before its terminal callback.

### Call one exact capability with binary input and output

A native session driver can opt in when it knows the exact business contract and needs only one provider operation. Keep the regular Driver export, its Run handler and the optional directory requirement. In the consumer's `BundleAuthor::route`, register the same nonzero handle and the agreed spec. For example, this driver handles a UTF-8 contract.

```rust
hya_bus::register_interface!(router, driver);
router.binary_driver(
    1,
    spec(1),
    None,
    |input| {
        std::str::from_utf8(input).map_err(|_| hya_bus::status::STATUS_INVALID_ARGUMENT)?;
        Ok(input.into())
    },
    |_provider, output| {
        std::str::from_utf8(output).map_err(|_| hya_bus::status::STATUS_DATA_LOSS)?;
        Ok(output.into())
    },
);
```

The third argument optionally pins a provider by name. The two functions run synchronously on the host task. They must be bounded, stateless and free of side effects. They can overlap across requests. Do not block, do I/O, use a runtime, or retain a borrowed slice. Return the entire original slice to keep its allocation, or supply an owned value for a transformation. Each step borrows up to 16 MiB directly. The host handles any attachment needed for Execute. The contract chooses the codec. Raw binary data need not be UTF-8.

A Rust host that holds the session and driver binding opts in explicitly.

```rust
let request = BinaryDriverRequest {
    session,
    schema_sha256, // 32-byte digest of the shared contract
    payload: input,
    deadline_mono_ns: 0,
};
let report = driver.run_binary(request, cancel).await?;
let output = report.payload;
```

The session, deadline and cancellation come from the host. A zero deadline inherits the current run budget. The consumer's first step supplies an exact invocation and its payload. The host checks the schema digest and uses the same authenticated directory, session binding, provider selection and Execute operation as ordinary Invoke. Only a successful response reaches the consumer's second step. The host returns the actual provider and revision alongside the output bytes. The consumer cannot substitute its own identity for either participant.

Existing CLI commands continue to use Run. A peer without the optional binary slot or registered handle rejects an explicit binary request. Never retry through Run on an arbitrary error. Use Run for workflows that need discovery, chained calls, I/O or access to a CallContext. A provider can keep its existing Execute implementation. See the [consumer fixture](../../crates/hya-abi-v3-conformance/tests/fixtures/bus/client.rs) and [host integration test](../../crates/hya-app/tests/fixtures/bus/roundtrip.rs).

### Ordinary JSON drivers

The public entry point is still `Driver.Run`. A caller supplies JSON arguments and gets a normal report. If some requests amount to one exact Invoke, the consumer can register `Router::json_driver` alongside its regular handler. Check for `json_driver` in the packaged SDK features. The [normalize example](../../crates/hya-abi-v3-conformance/tests/fixtures/bus/client.rs) uses one formatter for both paths.

```rust
router.json_driver(
    1,
    spec(1),
    None,
    |args| {
        if args.boolean("exact_v1") != Some(true) || args.contains_key("provider") {
            return None;
        }
        let text = args.text("text")?;
        (text.len() <= bus::MAX_PAYLOAD).then(|| text.as_bytes().into())
    },
    finish_v1,
);
```

The first function borrows top-level fields from the host's decoded object. It can distinguish a missing key from an explicit null. Returning `None` leaves the original arguments intact for Run. Returning bytes selects the registered contract. The host still checks the live generation, session binding and policy, invokes the provider once and passes its identity and bytes or a directory status to the formatter. A failed transform or invocation never triggers a second Run. Cancellation can skip the formatter. See the [ABI contract](native-abi.md) for callback lifetimes.

Both functions must be synchronous, bounded and free of side effects. Different calls can overlap. Only accept inputs whose results are independent of the agent, model, workdir and other handler state. The formatter must reproduce the full stdout, including error reports, with empty stderr and exit code zero. Use `bus::push_json_string` for quoted UTF-8 fields. The selected request and provider reply each allow up to 16 MiB. The encoded Run response still has a 64 KiB limit after escaping. For a large reply, validate or process it inside the driver and return a short result.

### Measuring a JSON driver call

Measure the caller's ordinary JSON API, including construction and parsing of stdout. A registered single call avoids serializing the entire argument object and scheduling a reverse request on the consumer runtime. The caller still pays for the directory, the real provider, the reply and JSON formatting. Compare calls that require discovery, multiple operations, context or side effects separately. Those use the asynchronous handler, as do older peers and drivers without a matching registration or directory grant.

For asynchronous Run, the host keeps the argument buffer alive until the terminal callback. Read attachments according to their descriptor and copy any data needed beyond that lifetime. The wire codec decodes owned protobuf messages from their original frame. A generated byte vector still owns its contents, and a receiver can still copy data at the native boundary.

While a session driver waits for its reply on the host runtime, its task can poll one reverse directory request. The native callback only queues work. Concurrent callers and calls without a waiting driver use independent tasks. If the driver ends or its waiter is dropped, the runtime continues any queued or pending request through its terminal callback. A request must still pass the live scope and policy checks.

## Observe changes

Use `bus::watch(ctx, &accepted, preferred, interval).await?` and `watch.next_change().await?` for a long-running consumer. `watch.current()` reports the initial state. The SDK checks on demand at intervals clamped to 100 ms through 60 s. The watcher shares the original call lifetime. It creates no background subscription and records only the latest visible result. Intermediate changes can coalesce. Replacing an instance with an identical public contract does not produce a change. A pinned session continues to see its bound view. Always revalidate through Invoke.

## How the host routes a call

1. **Catalog**. The runtime catalog indexes active source slots in each effective snapshot, including composite session views. It preserves source order and only inspects the requested operation bucket for discovery.
2. **Selection**. The application host in `hya-app` applies the current policy. The engine filters by provider and exact accepted contract, using the same session binding throughout each operation.
3. **Execution**. The native adapter shares an activation attempt, checks service readiness, retirement, policy and cancellation, and targets one physical instance. A per-host wait graph rejects cyclic dependencies. It records physical instances, not sessions or call chains: while any call from instance A to instance B is in flight, every call that would lead from B back to A returns `unavailable`, even from an unrelated session. Two bundles that provide capabilities to each other must expect this status under concurrency and may retry a read after the opposite call completes. The loader checks the negotiated revision and live parent scope. A retiring generation accepts no new executions and drains its current calls before stopping its services. If a plugin fails to acknowledge cancellation within the teardown budget, cleanup waits in the background while the generation stays alive.
4. **Compatibility**. Handshake 100 revision 2 adds field 12 to DescribeResponse. Host CapabilityDirectory 16 revision 1 provides Discover and Invoke. Bundle CapabilityProvider 112 revision 1 provides Execute. ExtensionRegistry 7 remains at revision 1. The optional binary driver slot extends the bundle table after the existing v3 fields. The host table and existing method IDs are unchanged.

A cached service linked by a Hook registration's `health_service_handle` to an Observe interest loads during preparation. Its normal START runs before publication so that its conduit can receive the first event. Unbound observers and unrelated services keep their existing lazy loading behavior.

## Verify a large cross-plugin call

Use the independent text normalizer to test transport. It exercises the bus without depending on any application workflow.

The [integration test](../../crates/hya-app/tests/fixtures/bus/execute_bounds.rs) loads a [consumer](../../crates/hya-abi-v3-conformance/tests/fixtures/bus/client.rs) and a [provider](../../crates/hya-abi-v3-conformance/tests/fixtures/bus/b.rs) as separate libraries. Ordinary `Driver.Run` discovers revision 2 and calls `bus::invoke` with over 256 KiB of UTF-8 including a NUL. The provider trims the text and the consumer compares the full result before returning a short receipt. The test runs with both Protobuf and ProtoJSON and checks that switching to discovery-only access stops execution. Run these checks with a matching host toolchain.

```sh
cargo build --locked -p hya-app -p hya-abi-v3-conformance --example test_v3_host_peer --example test_bus_client --example test_bus_a --example test_bus_b
cargo test --locked -p hya-app --lib hya_bus_driver_discovers_then_invokes_across_refresh
cargo test --locked -p hya-app --lib hya_bus_large_invoke_roundtrips_through_both_ordinary_rpc_encodings
cargo test --locked -p hya-app --lib hya_bus_legacy_provider_receives_only_inline_requests
```
