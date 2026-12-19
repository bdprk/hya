//! Single-target routing for the session's independent evaluator.
use hya_bundle_goal_evaluation::{self as contract, binary};
use hya_bundle_native_v3::error;
use hya_bus::status::{
    STATUS_DATA_LOSS, STATUS_FAILED_PRECONDITION, STATUS_INTERNAL, STATUS_INVALID_ARGUMENT,
    STATUS_NOT_FOUND, STATUS_RESOURCE_EXHAUSTED, STATUS_UNAVAILABLE,
};
use hya_bus::{CallContext, CallError, bus};

use super::{EvaluateHookInput, EvaluateHookReply, Verdict};

fn spec(revision: u32, digest: [u8; 32]) -> bus::Spec {
    bus::Spec {
        namespace: contract::NAMESPACE.into(),
        operation: contract::OPERATION.into(),
        major: contract::MAJOR,
        revision,
        schema_sha256: digest.to_vec(),
    }
}

fn binary_spec() -> bus::Spec {
    spec(binary::REVISION, binary::SCHEMA_SHA256)
}

fn bad_request(err: binary::Error) -> CallError {
    match err {
        binary::Error::TooLarge => STATUS_RESOURCE_EXHAUSTED.into(),
        binary::Error::Invalid => STATUS_INVALID_ARGUMENT.into(),
    }
}

fn bad_verdict() -> CallError {
    error(STATUS_DATA_LOSS, "invalid hya-bus goal verdict")
}

// An explicit binary call judges an existing transcript. It never runs a
// worker, discovers a different revision or calls a fallback model.
#[cfg(hya_binary_driver)]
pub(crate) fn register_binary(router: &mut hya_bus::Router<crate::Goal>, handle: u64) {
    router.binary_driver(
        handle,
        binary_spec(),
        None,
        |payload| {
            binary::Request::decode(payload).map_err(bad_request)?;
            Ok(payload.into())
        },
        |_, payload| {
            binary::Verdict::decode(payload).map_err(|_| bad_verdict())?;
            Ok(payload.into())
        },
    );
}

/// Only an ungranted interface, an empty discovery or a retired caller
/// generation permits legacy routing.
pub(super) async fn evaluate(
    runtime: &CallContext<'_>,
    input: &EvaluateHookInput<'_>,
) -> Result<Option<Verdict>, CallError> {
    if !bus::available(runtime) {
        return Ok(None);
    }
    let accept = [
        binary_spec(),
        spec(contract::REVISION, contract::SCHEMA_SHA256),
    ];
    // The host refuses discovery with UNAVAILABLE for a retired caller
    // generation. No route was selected yet, so the original path still applies.
    let found = match bus::discover(runtime, &accept, None).await {
        Err(err) if matches!(err.code, STATUS_NOT_FOUND | STATUS_UNAVAILABLE) => return Ok(None),
        result => result?,
    };
    let target = found.selected().ok_or_else(|| {
        error(
            STATUS_FAILED_PRECONDITION,
            "multiple hya-bus goal evaluators match, authorize exactly one",
        )
    })?;

    // The SDK validates both the selected digest and the identity in the reply.
    // Choose the codec once. A failed call must never trigger a second attempt.
    let revision = target.spec.revision;
    let payload = match revision {
        binary::REVISION => binary::Request {
            condition: input.condition,
            transcript: input.transcript,
        }
        .encode()
        .map_err(bad_request)?,
        contract::REVISION => {
            if input.condition.len().saturating_add(input.transcript.len()) > bus::MAX_PAYLOAD {
                return Err(STATUS_RESOURCE_EXHAUSTED.into());
            }
            serde_json::to_vec(input).map_err(|_| STATUS_INTERNAL)?
        }
        _ => return Err(STATUS_DATA_LOSS.into()),
    };
    let reply = bus::invoke(runtime, &target.spec, Some(&target.provider), payload).await?;
    let verdict = match revision {
        binary::REVISION => {
            let value = binary::Verdict::decode(&reply.payload).map_err(|_| bad_verdict())?;
            Verdict {
                met: value.met,
                reason: value.reason.to_owned(),
            }
        }
        contract::REVISION => {
            // Serde also accepts positional arrays, which the JSON schema forbids.
            if !reply.payload.trim_ascii_start().starts_with(b"{") {
                return Err(bad_verdict());
            }
            let EvaluateHookReply { met, reason } =
                serde_json::from_slice(&reply.payload).map_err(|_| bad_verdict())?;
            Verdict { met, reason }
        }
        _ => return Err(STATUS_DATA_LOSS.into()),
    };
    Ok(Some(verdict))
}
