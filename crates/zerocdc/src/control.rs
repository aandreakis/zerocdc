//! Local Unix-socket control plane (`owner.sock` + payload-free `hints.sock`).
//! Live `status`, `plan`, `refresh`, `wait_job`, `reload`, `route drop`, and `recover`
//! flow directly to the owner process with zero out-of-process `SQLITE_BUSY` contention.

use crate::binding::PlanDiff;
use crate::config::Config;
use crate::runtime::{AuditContext, HubRuntime};
use crate::store::{JobStatus, StatusSnapshot};
use crate::{AuditReport, Error, Request, Result, Scope};
use serde::{Deserialize, Serialize};
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::os::unix::net::UnixDatagram as StdUnixDatagram;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixDatagram, UnixListener, UnixStream};
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;

const FRAME_LIMIT: usize = 1024 * 1024;
const HINT_BATCH_DRAIN: usize = 64;
const IO_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HintPacket {
    pub table: String,
    pub keys: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ControlRequest {
    Status,
    Plan {
        config_path: Option<PathBuf>,
    },
    Refresh {
        request: Request,
    },
    WaitJob {
        id: String,
        timeout_ms: u64,
    },
    Reload {
        config_path: PathBuf,
    },
    DropRoute {
        route: String,
    },
    Recover {
        route: String,
        renew_allowance: bool,
    },
    Audit {
        table: String,
        #[serde(default)]
        routes: Vec<String>,
        scope: Scope,
        #[serde(default)]
        exact_keys: Option<Vec<crate::codec::Key>>,
    },
    Pause {
        #[serde(default)]
        table: Option<String>,
        #[serde(default)]
        route: Option<String>,
        #[serde(default)]
        all: bool,
    },
    Resume {
        #[serde(default)]
        table: Option<String>,
        #[serde(default)]
        route: Option<String>,
        #[serde(default)]
        all: bool,
    },
    Shutdown,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ControlResponse {
    Status(StatusSnapshot),
    Plan(PlanDiff),
    Refresh { inserted: bool },
    Job(JobStatus),
    Audit(AuditReport),
    Count { count: usize },
    Ok,
    Err { code: String, message: String },
}

fn clear_socket(p: &Path) -> Result<()> {
    match std::fs::symlink_metadata(p) {
        Ok(info) if info.file_type().is_socket() => {
            std::fs::remove_file(p)?;
            Ok(())
        }
        Ok(_) => Err(Error::Hold("control socket path is not a socket".into())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

fn chmod_0600(p: &Path) -> Result<()> {
    std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o600))?;
    Ok(())
}

async fn read_frame(s: &mut UnixStream) -> Result<Vec<u8>> {
    let len = s.read_u32().await? as usize;
    if len == 0 || len > FRAME_LIMIT {
        return Err(Error::Capacity("invalid control frame length".into()));
    }
    let mut buf = vec![0u8; len];
    s.read_exact(&mut buf).await?;
    Ok(buf)
}

async fn write_frame(s: &mut UnixStream, bytes: &[u8]) -> Result<()> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| Error::Capacity("control frame exceeds 1 MiB".into()))?;
    if bytes.len() > FRAME_LIMIT {
        return Err(Error::Capacity("control frame exceeds 1 MiB".into()));
    }
    s.write_u32(len).await?;
    s.write_all(bytes).await?;
    s.flush().await?;
    Ok(())
}

/// Best-effort key-only hint datagram submission to `hints.sock`.
pub fn send_hints(state_dir: &Path, table: &str, keys: &[String]) -> bool {
    if table.is_empty() || table.len() > 127 || keys.is_empty() {
        return false;
    }
    let Ok(sock) = StdUnixDatagram::unbound() else {
        return false;
    };
    if sock.set_nonblocking(true).is_err() {
        return false;
    }
    let Ok(payload) = serde_json::to_vec(&HintPacket {
        table: table.to_owned(),
        keys: keys.to_vec(),
    }) else {
        return false;
    };
    if payload.len() > 60_000 {
        return false;
    }
    sock.send_to(&payload, state_dir.join("hints.sock")).is_ok()
}

/// Outcome distinguishing absent daemon from post-connect reply loss.
pub enum CallResult {
    NoOwner,
    Response(ControlResponse),
    PostConnectError(Error),
}

/// Send one framed control request, distinguishing absent `owner.sock` from lost replies.
pub async fn try_control_call(state_dir: &Path, req: ControlRequest) -> Result<CallResult> {
    let mut stream = match UnixStream::connect(state_dir.join("owner.sock")).await {
        Ok(s) => s,
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
            ) =>
        {
            return Ok(CallResult::NoOwner);
        }
        Err(e) => return Err(e.into()),
    };
    let body = serde_json::to_vec(&req)?;
    if let Err(e) = write_frame(&mut stream, &body).await {
        return Ok(CallResult::PostConnectError(e));
    }
    let reply_timeout = match &req {
        ControlRequest::WaitJob { timeout_ms, .. } => {
            Duration::from_millis(timeout_ms.saturating_add(30_000))
        }
        ControlRequest::Audit { .. } => Duration::from_secs(300),
        _ => Duration::from_secs(30),
    };
    let raw = match timeout(reply_timeout, read_frame(&mut stream)).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(e)) => return Ok(CallResult::PostConnectError(e)),
        Err(_) => {
            return Ok(CallResult::PostConnectError(Error::Unavailable {
                msg: "owner control reply timed out".into(),
                retry_after_ms: None,
            }));
        }
    };
    match serde_json::from_slice::<ControlResponse>(&raw) {
        Ok(resp) => Ok(CallResult::Response(resp)),
        Err(e) => Ok(CallResult::PostConnectError(e.into())),
    }
}

/// Send one framed control request to a running Hub over `owner.sock`.
pub async fn control_call(state_dir: &Path, req: ControlRequest) -> Result<ControlResponse> {
    match try_control_call(state_dir, req).await? {
        CallResult::NoOwner => Err(Error::Unavailable {
            msg: "no running Hub owner.sock found".into(),
            retry_after_ms: None,
        }),
        CallResult::Response(resp) => Ok(resp),
        CallResult::PostConnectError(e) => Err(e),
    }
}

async fn handle_request(runtime: &mut HubRuntime, req: ControlRequest) -> (ControlResponse, bool) {
    let mut stop = false;
    let resp = match req {
        ControlRequest::Status => match runtime.status().await {
            Ok(s) => ControlResponse::Status(s),
            Err(e) => ControlResponse::Err {
                code: e.code().into(),
                message: e.to_string(),
            },
        },
        ControlRequest::Plan { config_path } => {
            let candidate = match config_path {
                Some(p) => Config::load(&p),
                None => Ok(runtime.config().clone()),
            };
            match candidate {
                Ok(cfg) => match runtime.plan(&cfg).await {
                    Ok(diff) => ControlResponse::Plan(diff),
                    Err(e) => ControlResponse::Err {
                        code: e.code().into(),
                        message: e.to_string(),
                    },
                },
                Err(e) => ControlResponse::Err {
                    code: e.code().into(),
                    message: e.to_string(),
                },
            }
        }
        ControlRequest::Refresh { request } => match runtime.submit_refresh(request).await {
            Ok(inserted) => ControlResponse::Refresh { inserted },
            Err(e) => ControlResponse::Err {
                code: e.code().into(),
                message: e.to_string(),
            },
        },
        ControlRequest::WaitJob { id, timeout_ms } => {
            match runtime.wait_job(&id, timeout_ms).await {
                Ok(job) => ControlResponse::Job(job),
                Err(e) => ControlResponse::Err {
                    code: e.code().into(),
                    message: e.to_string(),
                },
            }
        }
        ControlRequest::Reload { config_path } => match Config::load(&config_path) {
            Ok(cfg) => match runtime.reload(cfg).await {
                Ok(()) => ControlResponse::Ok,
                Err(e) => ControlResponse::Err {
                    code: e.code().into(),
                    message: e.to_string(),
                },
            },
            Err(e) => ControlResponse::Err {
                code: e.code().into(),
                message: e.to_string(),
            },
        },
        ControlRequest::DropRoute { route } => match runtime.drop_route(&route).await {
            Ok(()) => ControlResponse::Ok,
            Err(e) => ControlResponse::Err {
                code: e.code().into(),
                message: e.to_string(),
            },
        },
        ControlRequest::Recover {
            route,
            renew_allowance,
        } => match runtime.recover(&route, renew_allowance).await {
            Ok(()) => ControlResponse::Ok,
            Err(e) => ControlResponse::Err {
                code: e.code().into(),
                message: e.to_string(),
            },
        },
        ControlRequest::Audit {
            table,
            routes,
            scope,
            exact_keys,
        } => match runtime
            .audit(&table, &routes, &scope, exact_keys.as_deref())
            .await
        {
            Ok(report) => ControlResponse::Audit(report),
            Err(e) => ControlResponse::Err {
                code: e.code().into(),
                message: e.to_string(),
            },
        },
        ControlRequest::Pause { table, route, all } => {
            match runtime
                .set_paused(table.as_deref(), route.as_deref(), all, true)
                .await
            {
                Ok(count) => ControlResponse::Count { count },
                Err(e) => ControlResponse::Err {
                    code: e.code().into(),
                    message: e.to_string(),
                },
            }
        }
        ControlRequest::Resume { table, route, all } => {
            match runtime
                .set_paused(table.as_deref(), route.as_deref(), all, false)
                .await
            {
                Ok(count) => ControlResponse::Count { count },
                Err(e) => ControlResponse::Err {
                    code: e.code().into(),
                    message: e.to_string(),
                },
            }
        }
        ControlRequest::Shutdown => {
            stop = true;
            ControlResponse::Ok
        }
    };
    (resp, stop)
}

fn ingest_hint_bytes(runtime: &HubRuntime, bytes: &[u8]) {
    if let Ok(pkt) = serde_json::from_slice::<HintPacket>(bytes) {
        runtime.enqueue_hint_strings(&pkt.table, &pkt.keys);
    }
}

/// Event-driven owner server listening on `owner.sock` and `hints.sock`.
/// Every `owner.sock` connection is spawned independently so slow or stalled clients
/// never head-of-line block `hints.sock` intake or sibling control requests.
pub async fn serve(mut runtime: HubRuntime) -> Result<()> {
    let dir = runtime.state_dir().to_path_buf();
    let owner_path = dir.join("owner.sock");
    let hints_path = dir.join("hints.sock");
    clear_socket(&owner_path)?;
    clear_socket(&hints_path)?;
    let listener = UnixListener::bind(&owner_path)?;
    let hints = UnixDatagram::bind(&hints_path)?;
    chmod_0600(&owner_path)?;
    chmod_0600(&hints_path)?;
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut buf = vec![0u8; 65_536];
    let (req_tx, mut req_rx) =
        mpsc::channel::<(ControlRequest, oneshot::Sender<ControlResponse>)>(64);
    let (wait_store, wait_notify) = runtime.job_wait_context();
    let audit_ctx = Arc::new(Mutex::new(runtime.audit_context()));

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = sigterm.recv() => break,
            recv = hints.recv(&mut buf) => {
                if let Ok(n) = recv && let Some(slice) = buf.get(..n) {
                    ingest_hint_bytes(&runtime, slice);
                }
                for _ in 0..HINT_BATCH_DRAIN {
                    let Ok(n) = hints.try_recv(&mut buf) else {
                        break;
                    };
                    if let Some(slice) = buf.get(..n) {
                        ingest_hint_bytes(&runtime, slice);
                    }
                }
            }
            Some((req, reply_tx)) = req_rx.recv() => {
                let refresh_audit = matches!(
                    req,
                    ControlRequest::Reload { .. } | ControlRequest::DropRoute { .. }
                );
                let (resp, stop) = handle_request(&mut runtime, req).await;
                if refresh_audit {
                    let next_ctx: AuditContext = runtime.audit_context();
                    *audit_ctx
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = next_ctx;
                }
                let _ = reply_tx.send(resp);
                if stop {
                    break;
                }
            }
            accepted = listener.accept() => {
                let Ok((mut stream, _)) = accepted else {
                    continue;
                };
                let tx = req_tx.clone();
                let store = wait_store.clone();
                let notify = wait_notify.clone();
                let audit_ctx_shared = audit_ctx.clone();
                tokio::spawn(async move {
                    let raw = match timeout(IO_TIMEOUT, read_frame(&mut stream)).await {
                        Ok(Ok(bytes)) => bytes,
                        Err(_) => {
                            if let Ok(err_body) = serde_json::to_vec(&ControlResponse::Err {
                                code: "unavailable".into(),
                                message: "control request timeout".into(),
                            }) {
                                let _ = timeout(IO_TIMEOUT, write_frame(&mut stream, &err_body)).await;
                            }
                            return;
                        }
                        Ok(Err(_)) => return,
                    };
                    let Ok(req) = serde_json::from_slice::<ControlRequest>(&raw) else {
                        if let Ok(err_body) = serde_json::to_vec(&ControlResponse::Err {
                            code: "invalid_request".into(),
                            message: "malformed control request".into(),
                        }) {
                            let _ = timeout(IO_TIMEOUT, write_frame(&mut stream, &err_body)).await;
                        }
                        return;
                    };
                    let resp = match req {
                        ControlRequest::WaitJob { id, timeout_ms } => {
                            match HubRuntime::wait_job_on(store, notify, &id, timeout_ms).await {
                                Ok(job) => ControlResponse::Job(job),
                                Err(e) => ControlResponse::Err {
                                    code: e.code().into(),
                                    message: e.to_string(),
                                },
                            }
                        }
                        ControlRequest::Audit {
                            table,
                            routes,
                            scope,
                            exact_keys,
                        } => {
                            let ctx = audit_ctx_shared
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .clone();
                            match HubRuntime::audit_with_context(
                                ctx,
                                &table,
                                &routes,
                                &scope,
                                exact_keys.as_deref(),
                            )
                            .await
                            {
                                Ok(report) => ControlResponse::Audit(report),
                                Err(e) => ControlResponse::Err {
                                    code: e.code().into(),
                                    message: e.to_string(),
                                },
                            }
                        }
                        other => {
                            let (reply_tx, reply_rx) = oneshot::channel();
                            if tx.send((other, reply_tx)).await.is_err() {
                                ControlResponse::Err {
                                    code: "unavailable".into(),
                                    message: "owner shutting down".into(),
                                }
                            } else {
                                reply_rx.await.unwrap_or(ControlResponse::Err {
                                    code: "unavailable".into(),
                                    message: "owner dropped reply".into(),
                                })
                            }
                        }
                    };
                    if let Ok(encoded) = serde_json::to_vec(&resp) {
                        let _ = timeout(IO_TIMEOUT, write_frame(&mut stream, &encoded)).await;
                    }
                });
            }
        }
    }
    let _ = clear_socket(&owner_path);
    let _ = clear_socket(&hints_path);
    runtime.shutdown().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn framed_control_round_trip_and_hint_packet_parse() -> Result<()> {
        let (mut client, mut server) = UnixStream::pair()?;
        let req = ControlRequest::Status;
        let payload = serde_json::to_vec(&req)?;
        write_frame(&mut client, &payload).await?;
        let received = read_frame(&mut server).await?;
        let decoded: ControlRequest = serde_json::from_slice(&received)?;
        assert!(matches!(decoded, ControlRequest::Status));

        let pkt = HintPacket {
            table: "public.orders".into(),
            keys: vec!["7".into(), "42".into()],
        };
        let encoded = serde_json::to_vec(&pkt)?;
        let back: HintPacket = serde_json::from_slice(&encoded)?;
        assert_eq!(back, pkt);
        // Reject payload-bearing hint objects.
        assert!(
            serde_json::from_slice::<HintPacket>(
                br#"{"table":"public.orders","keys":["7"],"row":{"status":"paid"}}"#
            )
            .is_err()
        );
        Ok(())
    }
}
