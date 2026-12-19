use std::sync::{Arc, Mutex};

use hya_domain::domain::{FinishReason, MessageId, Role, SessionId, ToolCallId, ToolName};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use super::admission::text_message_events;
use super::locks::lock;
use super::turn::{TurnActivation, TurnRequestContext, UserCall};
use super::{AgentSpec, SessionEngine, TurnLease};
use crate::core_kernel::CoreError;
use crate::engine::hooks::{
    NativeCommandBeforeInput as CmdIn, NativeCommandBeforeOutcome as CmdOut,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClaimedUserTool {
    pub tool: ToolName,
    pub input: Value,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShellTurnOutcome {
    pub message: MessageId,
    pub finish: FinishReason,
    pub error: Option<String>,
}

impl SessionEngine {
    pub async fn claim_shell_command(
        &self,
        s: SessionId,
        cmd: String,
    ) -> Result<ClaimedUserTool, CoreError> {
        self.ensure_external_turn_allowed(s).await?;
        if let Some((tools, revoked)) = &self.visitor {
            if revoked.is_cancelled() || tools.resolve_tool("bash").is_none() {
                return Err(CoreError::Invalid("command execution is disabled".into()));
            }
            return Ok(ClaimedUserTool {
                tool: ToolName::new("bash"),
                input: serde_json::json!({"command":cmd}),
            });
        }
        let (b, sid) = self.admission_binding(s).await?;
        let inp = CmdIn {
            session: s,
            command: crate::tool::host_runtime::SHELL_COMMAND.into(),
            arguments: cmd.clone(),
            text: cmd,
        };
        match self.command_execute_before(&b, &sid, inp).await {
            CmdOut::ExecuteUserTool { tool, input } if !tool.trim().is_empty() => {
                Ok(ClaimedUserTool {
                    tool: ToolName::new(tool),
                    input,
                })
            }
            CmdOut::ExecuteUserTool { .. } => Err(CoreError::Invalid(
                "the `!` command's hook returned an empty tool name".into(),
            )),
            CmdOut::Continue { .. } => Err(CoreError::Invalid(
                "no enabled bundle runs `!` shell commands; enable `hya/direct-shell`".into(),
            )),
        }
    }

    pub async fn run_claimed_shell(
        &self,
        s: SessionId,
        m: MessageId,
        agent: &AgentSpec,
        claimed: ClaimedUserTool,
        cancel: CancellationToken,
        lease: Option<TurnLease>,
    ) -> Result<ShellTurnOutcome, CoreError> {
        self.ensure_external_turn_allowed(s).await?;
        let lease = match lease {
            Some(l) => l,
            None => self.try_begin_session_turn(s).await?,
        };
        lease.set_message(m, false);
        if cancel.is_cancelled() {
            return Ok(ShellTurnOutcome {
                message: m,
                finish: FinishReason::Cancelled,
                error: None,
            });
        }
        let note = MessageId::new();
        let evs = text_message_events(
            s,
            note,
            Role::User,
            "The following tool was executed by the user".into(),
            None,
        );
        self.emit_batch_for_actor(None, s, evs).await?;
        let err_slot = Arc::new(Mutex::new(None));
        let mut req = TurnRequestContext::new(cancel, &[], None, None, None)
            .with_lease(lease)
            .with_admitted_prompt(Some(note));
        req.user_call = Some(UserCall {
            message: m,
            call: ToolCallId::new(),
            name: claimed.tool,
            input: claimed.input,
            error: Arc::clone(&err_slot),
        });
        let finish = self
            .run_turn_with_external_dirs_and_claim(s, agent, TurnActivation::Root, req)
            .await?;
        Ok(ShellTurnOutcome {
            message: m,
            finish,
            error: lock(&err_slot).take(),
        })
    }

    pub async fn run_shell(
        &self,
        s: SessionId,
        agent: &AgentSpec,
        cmd: String,
        cancel: CancellationToken,
    ) -> Result<ShellTurnOutcome, CoreError> {
        let lease = self.try_begin_session_turn(s).await?;
        self.prepare_turn_runtime(&lease).await?;
        let claimed = self.claim_shell_command(s, cmd).await?;
        self.run_claimed_shell(s, MessageId::new(), agent, claimed, cancel, Some(lease))
            .await
    }
}
