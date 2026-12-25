//! Saga Execution Coordinator
//!
//! The Saga Execution Coordinator ("SEC") manages the execution of a group of
//! sagas, providing interfaces for running new sagas, recovering sagas that
//! were running in a previous lifetime, listing sagas, querying the state of a
//! saga, and providing some control over sagas (e.g., to inject errors).
//!
//! The implementation is grouped into
//!
//! * [`sec()`], a function to start up an SEC
//! * an `SecClient`, which Steno consumers use to interact with the SEC
//! * an `Sec`: a background task that owns the list of sagas and their overall
//!   runtime state.  (The detailed runtime state is owned by a separate
//!   `SagaExecutor` type internally.)
//! * a number of `SecExecClient` objects, which individual saga executors use
//!   to communicate back to the Sec (to communicate progress, record persistent
//!   state, etc.)
//!
//! The control flow of these components and their messages is shown in the
//! below diagram:
//!
//!  +---------+
//!  |  Saga   |
//!  |Consumer |--+
//!  +---------+  |
//!               |
//!           Saga API
//!               |
//!               |   +-------------+                  +-------------+
//!               |   |             |                  |             |
//!               |   |     SEC     |                  |     SEC     |
//!               +-->|   Client    |----------------->|   (task)    |
//!                   |             |   SecClientMsg   |             |
//!                   |             |                  |             |
//!                   +-------------+                  +-------------+
//!                                                           ^
//!                                                           |
//!                                                           |
//!                                                       SecExecMsg
//!                                                           |
//!                                                           |
//!                                                    +-------------+
//!                                                    |             |
//!                                                    | SagaExecutor|
//!                                                    |  (future)   |
//!                                                    |             |
//!                                                    |             |
//!                                                    +-------------+
//!
//! The Steno consumer is responsible for implementing an `SecStore` to store
//! persistent state.  There's an [`crate::InMemorySecStore`] to play around
//! with.

#![allow(clippy::large_enum_variant)]

use crate::dag::SagaDag;
use crate::saga_exec::SagaExecManager;
use crate::saga_exec::SagaExecutor;
use crate::store::SagaCachedState;
use crate::store::SagaCreateParams;
use crate::store::SecStore;
use crate::ActionError;
use crate::ActionRegistry;
use crate::SagaExecStatus;
use crate::SagaId;
use crate::SagaLog;
use crate::SagaNodeEvent;
use crate::SagaResult;
use crate::SagaResultErr;
use crate::SagaResultOk;
use crate::SagaType;
use anyhow::anyhow;
use anyhow::Context;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use futures::FutureExt;
use futures::StreamExt;
use petgraph::graph::NodeIndex;
use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;
use std::collections::BTreeMap;
use std::convert::TryFrom;
use std::fmt;
use std::future::Future;
use std::num::NonZeroU32;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

// SEC client side (handle used by Steno consumers)

/// Maximum number of messages for the SEC that can be queued from the client
///
/// This is very small.  These messages are commands, and the client always
/// waits for a response.  So it makes little difference to latency or
/// throughput whether the client waits up front for available buffer space or
/// waits instead on the response channel (with the request buffered in the
/// queue).
const SEC_CLIENT_MAXQ_MESSAGES: usize = 2;

/// Maximum number of messages for the SEC that can be queued from SagaExecutors
///
/// As with clients, we keep the queue small.  This may mean that SagaExecutors
/// get stuck behind the SEC, but that's preferable to bloat or more implicit
/// queueing delays.
const SEC_EXEC_MAXQ_MESSAGES: usize = 2;

/// Creates a new Saga Execution Coordinator
pub fn sec(log: slog::Logger, sec_store: Arc<dyn SecStore>) -> SecClient {
    let (cmd_tx, cmd_rx) = mpsc::channel(SEC_CLIENT_MAXQ_MESSAGES);
    let (exec_tx, exec_rx) = mpsc::channel(SEC_EXEC_MAXQ_MESSAGES);

    // We spawn a new task rather than return a `Future` for the caller to
    // poll because we want to make sure the Sec can't be dropped unless
    // shutdown() has been invoked on the client.
    let task = tokio::spawn(async move {
        let sec = Sec {
            log,
            sagas: BTreeMap::new(),
            sec_store,
            futures: FuturesUnordered::new(),
            cmd_rx,
            shutdown: false,
            exec_tx,
            exec_rx,
        };

        sec.run().await
    });
    SecClient { cmd_tx, task: Some(task), shutdown: false }
}

/// Client handle for a Saga Execution Coordinator (SEC)
///
/// This is the interface through which Steno consumers create new sagas,
/// recover sagas that were created in previous lifetimes, list sagas, and so
/// on.
#[derive(Debug)]
pub struct SecClient {
    cmd_tx: mpsc::Sender<SecClientMsg>,
    task: Option<tokio::task::JoinHandle<()>>,
    shutdown: bool,
}

impl SecClient {
    /// Creates a new saga, which may later started with [`Self::saga_start`].
    ///
    /// This function asynchronously returns a `Future` that can be used to wait
    /// for the saga to finish.  It's also safe to cancel (drop) this Future.
    pub async fn saga_create<UserType>(
        &self,
        saga_id: SagaId,
        uctx: Arc<UserType::ExecContextType>,
        dag: Arc<SagaDag>,
        registry: Arc<ActionRegistry<UserType>>,
    ) -> Result<BoxFuture<'static, SagaResult>, anyhow::Error>
    where
        UserType: SagaType + fmt::Debug,
    {
        let (ack_tx, ack_rx) = oneshot::channel();
        let template_params = Box::new(TemplateParamsForCreate {
            dag: dag.clone(),
            registry,
            uctx,
        }) as Box<dyn TemplateParams>;
        self.sec_cmd(
            ack_rx,
            SecClientMsg::SagaCreate { ack_tx, saga_id, dag, template_params },
        )
        .await
    }

    /// Resume a saga that was previously running
    ///
    /// This function asynchronously returns a `Future` that can be used to wait
    /// for the saga to finish.  It's also safe to cancel (drop) this Future.
    pub async fn saga_resume<UserType>(
        &self,
        saga_id: SagaId,
        uctx: Arc<UserType::ExecContextType>,
        dag: serde_json::Value,
        registry: Arc<ActionRegistry<UserType>>,
        log_events: Vec<SagaNodeEvent>,
    ) -> Result<BoxFuture<'static, SagaResult>, anyhow::Error>
    where
        UserType: SagaType + fmt::Debug,
    {
        let (ack_tx, ack_rx) = oneshot::channel();
        let saga_log = SagaLog::new_recover(saga_id, log_events)
            .context("recovering log")?;
        let dag: Arc<SagaDag> = Arc::new(
            serde_json::from_value(dag)
                .map_err(ActionError::new_deserialize)?,
        );
        let template_params = Box::new(TemplateParamsForRecover {
            dag: dag.clone(),
            registry,
            uctx,
            saga_log,
        }) as Box<dyn TemplateParams>;
        self.sec_cmd(
            ack_rx,
            SecClientMsg::SagaResume { ack_tx, saga_id, dag, template_params },
        )
        .await
    }

    /// Start running (or resume running) a saga that was created with
    /// [`SecClient::saga_create()`] or [`SecClient::saga_resume()`].
    pub async fn saga_start(
        &self,
        saga_id: SagaId,
    ) -> Result<(), anyhow::Error> {
        let (ack_tx, ack_rx) = oneshot::channel();
        self.sec_cmd(ack_rx, SecClientMsg::SagaStart { ack_tx, saga_id }).await
    }

    /// List known sagas
    pub async fn saga_list(
        &self,
        marker: Option<SagaId>,
        limit: NonZeroU32,
    ) -> Vec<SagaView> {
        let (ack_tx, ack_rx) = oneshot::channel();
        self.sec_cmd(ack_rx, SecClientMsg::SagaList { ack_tx, marker, limit })
            .await
    }

    /// Fetch information about one saga
    pub async fn saga_get(&self, saga_id: SagaId) -> Result<SagaView, ()> {
        let (ack_tx, ack_rx) = oneshot::channel();
        self.sec_cmd(ack_rx, SecClientMsg::SagaGet { ack_tx, saga_id }).await
    }

    /// Inject an error into one saga node
    pub async fn saga_inject_error(
        &self,
        saga_id: SagaId,
        node_id: NodeIndex,
    ) -> Result<(), anyhow::Error> {
        let (ack_tx, ack_rx) = oneshot::channel();
        self.sec_cmd(
            ack_rx,
            SecClientMsg::SagaInjectError {
                ack_tx,
                saga_id,
                node_id,
                error_type: ErrorInjected::FailAction,
            },
        )
        .await
    }

    /// Inject an error into a saga node's undo action
    pub async fn saga_inject_error_undo(
        &self,
        saga_id: SagaId,
        node_id: NodeIndex,
    ) -> Result<(), anyhow::Error> {
        let (ack_tx, ack_rx) = oneshot::channel();
        self.sec_cmd(
            ack_rx,
            SecClientMsg::SagaInjectError {
                ack_tx,
                saga_id,
                node_id,
                error_type: ErrorInjected::FailUndoAction,
            },
        )
        .await
    }

    /// Inject a node "repetition" into the saga, forcing the do + undo actions
    /// to be called multiple times.
    pub async fn saga_inject_repeat(
        &self,
        saga_id: SagaId,
        node_id: NodeIndex,
        repeat: RepeatInjected,
    ) -> Result<(), anyhow::Error> {
        let (ack_tx, ack_rx) = oneshot::channel();
        self.sec_cmd(
            ack_rx,
            SecClientMsg::SagaInjectError {
                ack_tx,
                saga_id,
                node_id,
                error_type: ErrorInjected::Repeat(repeat),
            },
        )
        .await
    }

    /// Inject an arbitrary async hook to run before or after a saga node's
    /// action or undo action executes.
    ///
    /// Multiple hooks injected at the same `(node_id, point)` run in the order
    /// they were injected.  Each hook runs once, even if the action itself is
    /// repeated with [`SecClient::saga_inject_repeat`].  Hooks that run after an
    /// action or undo action run before its result is recorded.
    ///
    /// Should only be used for saga testing.
    pub async fn saga_inject_hook<F, Fut>(
        &self,
        saga_id: SagaId,
        node_id: NodeIndex,
        point: InjectedHookPoint,
        hook: F,
    ) -> Result<(), anyhow::Error>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let (ack_tx, ack_rx) = oneshot::channel();
        self.sec_cmd(
            ack_rx,
            SecClientMsg::SagaInjectHook {
                ack_tx,
                saga_id,
                node_id,
                point,
                hook: InjectedHook::new(hook),
            },
        )
        .await
    }

    /// Shut down the SEC and wait for it to come to rest.
    pub async fn shutdown(mut self) {
        self.shutdown = true;
        self.cmd_tx.send(SecClientMsg::Shutdown).await.unwrap_or_else(
            |error| panic!("failed to send message to SEC: {:#}", error),
        );
        self.task
            .take()
            .expect("missing task")
            .await
            .expect("failed to join on SEC task");
    }

    /// Sends `msg` to the SEC and waits for a response on `ack_rx`
    ///
    /// The SEC is not expected to shut down until we issue the shutdown
    /// command, which only happens when the consumer has given up ownership
    /// of this object.  So we can assume that the SEC is still running and
    /// that these channel operations will not fail.
    async fn sec_cmd<R>(
        &self,
        ack_rx: oneshot::Receiver<R>,
        msg: SecClientMsg,
    ) -> R {
        self.cmd_tx.send(msg).await.unwrap_or_else(|error| {
            panic!("failed to send message to SEC: {:#}", error)
        });
        ack_rx.await.expect("failed to read SEC response")
    }
}

impl Drop for SecClient {
    fn drop(&mut self) {
        if !self.shutdown {
            // If we get here, there should be no outstanding requests on this
            // channel, in which case there must be buffer space and try_send()
            // ought not to fail for running out of space.  It may fail if the
            // other side is closed, but that should only happen if the SEC task
            // panicked.
            let _ = self.cmd_tx.try_send(SecClientMsg::Shutdown);
        }
    }
}

/// External consumer's view of a saga
#[derive(Clone, Debug, JsonSchema, Serialize)]
pub struct SagaView {
    pub id: SagaId,

    // TODO-debugging impl an appropriate Serialize here
    #[serde(skip)]
    pub state: SagaStateView,

    dag: serde_json::Value,
}

impl SagaView {
    fn from_saga(saga: &Saga) -> impl Future<Output = Self> {
        let id = saga.id;
        let dag = saga.dag.clone();
        let fut = SagaStateView::from_run_state(&saga.run_state);
        async move {
            let state = fut.await;
            SagaView { id, state, dag }
        }
    }

    /// Returns an object that impl's serde's `Deserialize` and `Serialize`
    /// traits
    ///
    /// This is mainly intended for tooling and demoing.  Production state
    /// serialization happens via the [`SecStore`].
    pub fn serialized(&self) -> SagaSerialized {
        SagaSerialized {
            saga_id: self.id,
            dag: self.dag.clone(),
            events: self.state.status().log().events().to_vec(),
        }
    }
}

/// State-specific parts of a consumer's view of a saga
#[derive(Debug, Clone)]
pub enum SagaStateView {
    /// The saga is ready to start running
    Ready {
        /// initial execution status
        status: SagaExecStatus,
    },
    /// The saga is still running
    Running {
        /// current execution status
        status: SagaExecStatus,
    },
    /// The saga has finished running
    Done {
        /// final execution status
        status: SagaExecStatus,
        /// final result
        result: SagaResult,
    },
}

impl SagaStateView {
    fn from_run_state(
        run_state: &SagaRunState,
    ) -> impl Future<Output = SagaStateView> {
        enum Which {
            Ready(Arc<dyn SagaExecManager>),
            Running(Arc<dyn SagaExecManager>),
            Done(SagaExecStatus, SagaResult),
        }

        let which = match run_state {
            SagaRunState::Ready { exec, .. } => Which::Ready(Arc::clone(exec)),
            SagaRunState::Running { exec, .. } => {
                Which::Running(Arc::clone(exec))
            }
            SagaRunState::Done { status, result } => {
                Which::Done(status.clone(), result.clone())
            }
        };

        async move {
            match which {
                Which::Ready(exec) => {
                    SagaStateView::Ready { status: exec.status().await }
                }
                Which::Running(exec) => {
                    SagaStateView::Running { status: exec.status().await }
                }
                Which::Done(status, result) => {
                    SagaStateView::Done { status, result }
                }
            }
        }
    }

    /// Returns the status summary for this saga
    pub fn status(&self) -> &SagaExecStatus {
        match self {
            SagaStateView::Ready { status } => status,
            SagaStateView::Running { status } => status,
            SagaStateView::Done { status, .. } => status,
        }
    }
}

// SEC Client/Server interface

/// Arguments which can be passed to the SEC instructing it to change
/// the number of times a node is executed.
///
/// Providing the counts of "1" for action and undo acts as a no-op, since
/// that's the default.
///
/// Should only be used for saga testing.
#[derive(Debug, Copy, Clone)]
pub struct RepeatInjected {
    pub action: NonZeroU32,
    pub undo: NonZeroU32,
}

/// Point relative to a saga node's execution at which an injected hook
/// should run.
///
/// Should only be used for saga testing.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd)]
pub enum InjectedHookPoint {
    /// Run before the node's forward action executes.
    BeforeAction,
    /// Run after the node's forward action finishes, before child nodes can
    /// begin (or before unwinding starts if the action failed).
    AfterAction,
    /// Run before the node's undo action executes.
    BeforeUndo,
    /// Run after the node's undo action finishes, before parent nodes can
    /// begin unwinding.
    AfterUndo,
}

pub(crate) struct InjectedHook(
    Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send + 'static>,
);

impl InjectedHook {
    pub(crate) fn new<F, Fut>(hook: F) -> Self
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        InjectedHook(Box::new(move || hook().boxed()))
    }

    pub(crate) fn run(self) -> BoxFuture<'static, ()> {
        (self.0)()
    }
}

impl fmt::Debug for InjectedHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("InjectedHook(..)")
    }
}

#[derive(Debug)]
enum ErrorInjected {
    FailAction,
    FailUndoAction,
    Repeat(RepeatInjected),
}

/// Message passed from the [`SecClient`] to the [`Sec`]
// TODO-cleanup This might be cleaner using separate named structs for the
// enums, similar to what we do for SecStep.
enum SecClientMsg {
    /// Creates a new saga
    ///
    /// The response includes a Future that can be used to wait for the saga to
    /// finish.  The caller can ignore this.
    SagaCreate {
        /// response channel
        ack_tx: oneshot::Sender<
            Result<BoxFuture<'static, SagaResult>, anyhow::Error>,
        >,
        /// caller-defined id (must be unique)
        saga_id: SagaId,

        /// user-type-specific parameters
        template_params: Box<dyn TemplateParams>,

        /// The user created DAG
        dag: Arc<SagaDag>,
    },

    /// Resumes a saga from a previous lifetime (i.e., after a restart)
    ///
    /// The response includes a Future that can be used to wait for the saga to
    /// finish.  The caller can ignore this.
    SagaResume {
        /// response channel
        ack_tx: oneshot::Sender<
            Result<BoxFuture<'static, SagaResult>, anyhow::Error>,
        >,
        /// unique id of the saga (from persistent state)
        saga_id: SagaId,

        /// user-type-specific parameters
        template_params: Box<dyn TemplateParams>,

        /// The user created DAG
        dag: Arc<SagaDag>,
    },

    /// Start (or resume) running a saga
    SagaStart {
        /// response channel
        ack_tx: oneshot::Sender<Result<(), anyhow::Error>>,
        /// id of the saga to start running
        saga_id: SagaId,
    },

    /// List sagas
    SagaList {
        /// response channel
        ack_tx: oneshot::Sender<Vec<SagaView>>,
        /// marker (where in the ID space to start listing from)
        marker: Option<SagaId>,
        /// maximum number of sagas to return
        limit: NonZeroU32,
    },

    /// Fetch information about one saga
    SagaGet {
        /// response channel
        ack_tx: oneshot::Sender<Result<SagaView, ()>>,
        /// id of saga to fetch information about
        saga_id: SagaId,
    },

    /// Inject an error at a specific action in the saga
    SagaInjectError {
        /// response channel
        ack_tx: oneshot::Sender<Result<(), anyhow::Error>>,
        /// id of saga to fetch information about
        saga_id: SagaId,
        /// id of the node to inject the error (see
        /// [`SagaTemplateMetadata::node_for_name`])
        node_id: NodeIndex,
        error_type: ErrorInjected,
    },

    /// Inject an async hook around a specific node's action or undo action
    SagaInjectHook {
        /// response channel
        ack_tx: oneshot::Sender<Result<(), anyhow::Error>>,
        /// id of saga to modify
        saga_id: SagaId,
        /// id of the node to attach the hook to
        node_id: NodeIndex,
        /// execution point at which to run the hook
        point: InjectedHookPoint,
        /// hook closure to invoke
        hook: InjectedHook,
    },

    /// Shut down the SEC
    Shutdown,
}

impl fmt::Debug for SecClientMsg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecClientMsg::")?;
        match self {
            SecClientMsg::SagaCreate {
                saga_id, template_params, dag, ..
            } => f
                .debug_struct("SagaCreate")
                .field("saga_id", saga_id)
                .field("template_params", template_params)
                .field("dag", dag)
                .finish(),
            SecClientMsg::SagaResume {
                saga_id, template_params, dag, ..
            } => f
                .debug_struct("SagaResume")
                .field("saga_id", saga_id)
                .field("template_params", template_params)
                .field("dag", dag)
                .finish(),
            SecClientMsg::SagaList { .. } => f.write_str("SagaList"),
            SecClientMsg::SagaGet { saga_id, .. } => {
                f.debug_struct("SagaGet").field("saga_id", saga_id).finish()
            }
            SecClientMsg::SagaInjectError {
                saga_id,
                node_id,
                error_type,
                ..
            } => f
                .debug_struct("SagaInjectError")
                .field("saga_id", saga_id)
                .field("node_Id", node_id)
                .field("error_type", error_type)
                .finish(),
            SecClientMsg::SagaInjectHook {
                saga_id, node_id, point, ..
            } => f
                .debug_struct("SagaInjectHook")
                .field("saga_id", saga_id)
                .field("node_id", node_id)
                .field("point", point)
                .finish(),
            SecClientMsg::Shutdown { .. } => f.write_str("Shutdown"),
            SecClientMsg::SagaStart { saga_id, .. } => {
                f.debug_struct("SagaStart").field("saga_id", saga_id).finish()
            }
        }
    }
}

/// This trait erases the type parameters on a [`SagaTemplate`], user context,
/// and user parameters so that we can more easily pass it through a channel.
/// TODO(AJS) - rename since template no longer exists?
trait TemplateParams: Send + fmt::Debug {
    fn into_exec(
        self: Box<Self>,
        log: slog::Logger,
        saga_id: SagaId,
        sec_hdl: SecExecClient,
    ) -> Result<Arc<dyn SagaExecManager>, anyhow::Error>;
}

/// Stores a template and user context in a way where the
/// user-defined types can be erased with [`TemplateParams`]
///
/// This version is for the "create" case, where we know the specific
/// [`SagaType`] for these values.  See [`SecClient::saga_create`].
#[derive(Debug)]
struct TemplateParamsForCreate<UserType: SagaType + fmt::Debug> {
    dag: Arc<SagaDag>,
    registry: Arc<ActionRegistry<UserType>>,
    uctx: Arc<UserType::ExecContextType>,
}

impl<UserType> TemplateParams for TemplateParamsForCreate<UserType>
where
    UserType: SagaType + fmt::Debug,
{
    fn into_exec(
        self: Box<Self>,
        log: slog::Logger,
        saga_id: SagaId,
        sec_hdl: SecExecClient,
    ) -> Result<Arc<dyn SagaExecManager>, anyhow::Error> {
        Ok(Arc::new(SagaExecutor::new(
            log,
            saga_id,
            self.dag,
            self.registry,
            self.uctx,
            sec_hdl,
        )?))
    }
}

/// Stores a template, saga parameters, and user context in a way where the
/// user-defined types can be erased with [`TemplateParams]
///
/// This version is for the "resume" case, where we know the specific context
/// type, but not the parameters or template type.  We also have a saga log in
/// this case.  See [`SecClient::saga_resume()`].
#[derive(Debug)]
struct TemplateParamsForRecover<UserType: SagaType + fmt::Debug> {
    dag: Arc<SagaDag>,
    registry: Arc<ActionRegistry<UserType>>,
    uctx: Arc<UserType::ExecContextType>,
    saga_log: SagaLog,
}

impl<UserType> TemplateParams for TemplateParamsForRecover<UserType>
where
    UserType: SagaType + fmt::Debug,
{
    fn into_exec(
        self: Box<Self>,
        log: slog::Logger,
        saga_id: SagaId,
        sec_hdl: SecExecClient,
    ) -> Result<Arc<dyn SagaExecManager>, anyhow::Error> {
        Ok(Arc::new(SagaExecutor::new_recover(
            log,
            saga_id,
            self.dag,
            self.registry,
            self.uctx,
            sec_hdl,
            self.saga_log,
        )?))
    }
}

// SEC internal client side (handle used by SagaExecutor)

/// Handle used by `SagaExecutor` for sending messages back to the SEC
// TODO-cleanup This should be pub(crate).  See lib.rs.
#[derive(Debug)]
pub struct SecExecClient {
    saga_id: SagaId,
    exec_tx: mpsc::Sender<SecExecMsg>,
}

impl SecExecClient {
    /// Write `event` to the saga log
    pub async fn record(&self, event: SagaNodeEvent) {
        assert_eq!(event.saga_id, self.saga_id);
        let (ack_tx, ack_rx) = oneshot::channel();
        self.sec_send(
            ack_rx,
            SecExecMsg::LogEvent(SagaLogEventData { event, ack_tx }),
        )
        .await
    }

    /// Update the cached state for the saga
    pub async fn saga_update(&self, update: SagaCachedState) {
        let (ack_tx, ack_rx) = oneshot::channel();
        self.sec_send(
            ack_rx,
            SecExecMsg::UpdateCachedState(SagaUpdateCacheData {
                ack_tx,
                saga_id: self.saga_id,
                updated_state: update,
            }),
        )
        .await
    }

    pub async fn saga_get(&self, saga_id: SagaId) -> Result<SagaView, ()> {
        let (ack_tx, ack_rx) = oneshot::channel();
        self.sec_send(
            ack_rx,
            SecExecMsg::SagaGet(SagaGetData { ack_tx, saga_id }),
        )
        .await
    }

    async fn sec_send<T>(
        &self,
        ack_rx: oneshot::Receiver<T>,
        msg: SecExecMsg,
    ) -> T {
        // TODO-robustness How does shutdown interact (if this channel gets
        // closed)?
        self.exec_tx.send(msg).await.unwrap();
        ack_rx.await.unwrap()
    }
}

#[cfg(test)]
impl SecExecClient {
    /// Returns an `SecExecClient` for use in tests of a `SagaExecutor` that
    /// don't want to set up a whole SEC.
    ///
    /// This is an ordinary `SecExecClient` whose channels are wired up to a
    /// newly-spawned task that simply replies to all requests immediately with
    /// a successful response.
    pub(crate) fn new_acking_for_test(saga_id: SagaId) -> SecExecClient {
        let (exec_tx, mut exec_rx) = mpsc::channel(1);
        tokio::spawn(async move {
            while let Some(message) = exec_rx.recv().await {
                match message {
                    SecExecMsg::LogEvent(data) => {
                        data.ack_tx.send(()).expect("executor awaits log ack");
                    }
                    SecExecMsg::UpdateCachedState(data) => {
                        data.ack_tx
                            .send(())
                            .expect("executor awaits state ack");
                    }
                    SecExecMsg::SagaGet(_) => {
                        panic!("test SEC stand-in does not serve saga_get")
                    }
                }
            }
        });
        SecExecClient { saga_id, exec_tx }
    }
}

/// Message passed from the [`SecExecClient`] to the [`Sec`]
#[derive(Debug)]
enum SecExecMsg {
    /// Fetch the status of a saga
    SagaGet(SagaGetData),

    /// Record an event to the saga log
    LogEvent(SagaLogEventData),

    /// Update the cached state of a saga
    UpdateCachedState(SagaUpdateCacheData),
}

/// See [`SecExecMsg::SagaGet`]
// TODO-cleanup commonize with the client's SagaGet
#[derive(Debug)]
struct SagaGetData {
    /// response channel
    ack_tx: oneshot::Sender<Result<SagaView, ()>>,
    /// saga being updated
    saga_id: SagaId,
}

/// See [`SecExecMsg::LogEvent`]
#[derive(Debug)]
struct SagaLogEventData {
    /// response channel
    ack_tx: oneshot::Sender<()>,
    /// event to be recorded to the saga log
    event: SagaNodeEvent,
}

/// See [`SecExecMsg::UpdateCachedState`]
#[derive(Debug)]
struct SagaUpdateCacheData {
    /// response channel
    ack_tx: oneshot::Sender<()>,
    /// saga being updated
    saga_id: SagaId,
    /// updated state
    updated_state: SagaCachedState,
}

// SEC server side (background task)

/// The `Sec` (Saga Execution Coordinator) is responsible for tracking and
/// running sagas
///
/// Steno consumers create this via [`sec()`].
struct Sec {
    log: slog::Logger,
    sagas: BTreeMap<SagaId, Saga>,
    sec_store: Arc<dyn SecStore>,
    futures: FuturesUnordered<BoxFuture<'static, Option<SecStep>>>,
    cmd_rx: mpsc::Receiver<SecClientMsg>,
    exec_tx: mpsc::Sender<SecExecMsg>,
    exec_rx: mpsc::Receiver<SecExecMsg>,
    shutdown: bool,
}

impl Sec {
    /// Body of the SEC's task
    async fn run(mut self) {
        // Until we're asked to shutdown, wait for any sagas to finish or for
        // messages to be received on the command channel.
        //
        // It's important to avoid waiting for any Futures to complete in the
        // body of this loop aside from those that we're explicitly selecting
        // on.  Bad things can happen if such a Future were to block on some
        // operation that requires the loop in order to proceed.  For example,
        // the Futures generated by cmd_saga_get() and cmd_saga_list() both
        // block on the SagaExecutor, which can in turn block on the Sec in
        // order to write log entries to the SecStore.  It's critical that we're
        // able to respond to requests from the SagaExecutor to write log
        // entries to the SecStore even when we're blocked on that SagaExecutor
        // to fetch its status.  As much as possible, any time the Sec needs to
        // do async work, that should be wrapped in a Future that's inserted
        // into `self.futures`.  That way we can poll on it with all the other
        // work we have to do.
        //
        // Another failure mode to consider is if writes to the SecStore hang.
        // We still want status requests from the SecClient to complete.  This
        // is another reason to avoid any sort of blocking in the main loop.
        info!(&self.log, "SEC running");
        while !self.shutdown || !self.futures.is_empty() {
            tokio::select! {
                /*
                 * Carry out any of the asynchronous work that the SEC does and
                 * wait for any of it to finish.
                 *
                 * The guard against `self.futures.is_empty()` might look
                 * surprising.  One might expect that if we attempt to fetch the
                 * next completed Future from an empty FuturesUnordered, the
                 * implementation would wait until a Future is added to the set
                 * and then completes before returning.  Instead, the
                 * implementaiton immediately returns `None`, with the side
                 * effect of terminating the Stream altogether.  As a result, we
                 * want to avoid waiting on an empty FuturesUnordered.
                 */
                maybe_work_done = self.futures.next(),
                    if !self.futures.is_empty() => {
                    /* This stream will never end. */
                    let work_result = maybe_work_done.unwrap();
                    if let Some(next_step) = work_result {
                        self.dispatch_work(next_step);
                    }
                },

                /* Handle messages from the client (Steno consumer) */
                maybe_client_message = self.cmd_rx.recv() => {
                    /*
                     * If we're already shutdown, the only wakeup here must
                     * result from the channel closing because the client does
                     * not allow messages to be sent after shutdown.  Relatedly,
                     * if the channel is closing, we must have already received
                     * a shutdown message because the client's Drop handler
                     * ensures that one will be sent.
                     */
                    assert_eq!(self.shutdown, maybe_client_message.is_none());
                    if let Some(client_message) = maybe_client_message {
                        self.dispatch_client_message(client_message);
                    }
                },

                /* Handle messages from running SagaExecutors */
                maybe_exec_message = self.exec_rx.recv() => {
                    /* Ignore errors from a closing channel. */
                    if let Some(exec_message) = maybe_exec_message {
                        self.dispatch_exec_message(exec_message);
                    }
                }
            }
        }
    }

    fn client_respond<T>(
        log: &slog::Logger,
        ack_tx: oneshot::Sender<T>,
        value: T,
    ) {
        if ack_tx.send(value).is_err() {
            warn!(log, "unexpectedly failed to send response to SEC client");
        }
    }

    // Dispatch functions for miscellaneous async work

    fn dispatch_work(&mut self, step: SecStep) {
        match step {
            SecStep::SagaInsert(insert_data) => self.saga_insert(insert_data),
            SecStep::SagaDone(done_data) => self.saga_finished(done_data),
        }
    }

    fn saga_insert(&mut self, rec: SagaInsertData) {
        let saga_id = rec.saga_id;
        let serialized_dag = rec.serialized_dag;
        let ack_tx = rec.ack_tx;
        let log = rec.log;
        let exec_tx = self.exec_tx.clone();
        let sec_hdl = SecExecClient { saga_id, exec_tx };

        // Prepare a channel used to wait for the saga to finish.
        let (done_tx, done_rx) = oneshot::channel();

        // Create the executor to run this saga.
        let maybe_exec =
            rec.template_params.into_exec(log.new(o!()), saga_id, sec_hdl);
        if let Err(e) = maybe_exec {
            Sec::client_respond(&log, ack_tx, Err(e));
            return;
        }
        let exec = maybe_exec.unwrap();
        let run_state = Saga {
            id: saga_id,
            log: log.new(o!()),
            dag: serialized_dag,
            run_state: SagaRunState::Ready {
                exec: Arc::clone(&exec),
                waiter: done_tx,
            },
        };
        if self.sagas.contains_key(&saga_id) {
            return Sec::client_respond(
                &log,
                ack_tx,
                Err(anyhow!(
                    "saga_id {} cannot be inserted; already in use",
                    saga_id
                )),
            );
        }
        assert!(self.sagas.insert(saga_id, run_state).is_none());

        if rec.autostart {
            self.do_saga_start(saga_id).unwrap();
        }

        // Return a Future that the consumer can use to wait for the saga.
        Sec::client_respond(
            &log,
            ack_tx,
            Ok(async move {
                // It should not be possible for the receive to fail because the
                // other side will not be closed while the saga is still
                // running.
                done_rx.await.unwrap_or_else(|_| {
                    panic!("failed to wait for saga to finish")
                })
            }
            .boxed()),
        );
    }

    fn cmd_saga_start(
        &mut self,
        ack_tx: oneshot::Sender<Result<(), anyhow::Error>>,
        saga_id: SagaId,
    ) {
        let result = self.do_saga_start(saga_id);
        Sec::client_respond(&self.log, ack_tx, result);
    }

    fn do_saga_start(&mut self, saga_id: SagaId) -> Result<(), anyhow::Error> {
        let saga = self.saga_remove(saga_id)?;
        let log = saga.log;
        let dag = saga.dag;
        let (exec, waiter) = match saga.run_state {
            SagaRunState::Ready { exec, waiter } => (exec, waiter),
            _ => {
                return Err(anyhow!(
                    "saga not in \"ready\" state: {:?}",
                    saga_id
                ))
            }
        };

        info!(&log, "saga start");

        self.sagas.insert(
            saga_id,
            Saga {
                id: saga_id,
                log,
                dag,
                run_state: SagaRunState::Running {
                    exec: Arc::clone(&exec),
                    waiter,
                },
            },
        );

        self.futures.push(
            async move {
                exec.run().await;
                Some(SecStep::SagaDone(SagaDoneData {
                    saga_id,
                    result: exec.result(),
                    status: exec.status().await,
                }))
            }
            .boxed(),
        );

        Ok(())
    }

    fn saga_finished(&mut self, done_data: SagaDoneData) {
        let saga_id = done_data.saga_id;
        let saga = self.sagas.remove(&saga_id).unwrap();

        // Log every saga completion, regardless of what happened:
        //
        // * There will be exactly one log entry for every saga that finishes.
        // * The message will always say "saga finished".
        // * There is always a "result" field that's either "success" or
        //   "failure".
        //
        // There are three cases:
        //
        // 1. Successful completion (no errors).  This will be an "info" level
        //    message.
        //
        // 2. Clean failure (no errors during unwinding).  This will be a "warn"
        //    level message and have "undo_result" = "success".
        //
        // 3. Stuck (an error was generated during unwinding).  This will be an
        //    "error" level message and have "undo_result" = "failure".
        //
        // This should make it fairly straightforward to summarize the results
        // programmatically.  The saga id and name are already in the saga.log
        // object so that will also make it easy to summarize by saga name or to
        // find the entry for a particular saga.
        match &done_data.result.kind {
            Ok(SagaResultOk { .. }) => {
                info!(&saga.log, "saga finished"; "result" => "success");
            }
            Err(SagaResultErr {
                error_node_name,
                error_source,
                undo_failure,
            }) => {
                let log = saga.log.new(o!(
                    "result" => "failure",
                    "action_error_node_name" =>
                        format!("{:?}", error_node_name),
                    "action_error_source" => format!("{:?}", error_source),
                ));
                if let Some((node_name, error)) = undo_failure {
                    error!(&log, "saga finished";
                        "undo_error_node_name" => ?node_name,
                        "undo_error" => ?error,
                    );
                } else {
                    warn!(&log, "saga finished"; "undo_result" => "success");
                }
            }
        }

        if let SagaRunState::Running { waiter, .. } = saga.run_state {
            Sec::client_respond(&saga.log, waiter, done_data.result.clone());
            self.sagas.insert(
                saga_id,
                Saga {
                    id: saga_id,
                    log: saga.log,
                    run_state: SagaRunState::Done {
                        status: done_data.status,
                        result: done_data.result,
                    },
                    dag: saga.dag,
                },
            );
        } else {
            panic!(
                "saga future completion for unexpected state: {:?}",
                saga.run_state
            );
        }
    }

    // Dispatch functions for consumer client messages

    fn dispatch_client_message(&mut self, message: SecClientMsg) {
        match message {
            SecClientMsg::SagaCreate {
                ack_tx,
                saga_id,
                template_params,
                dag,
            } => {
                self.cmd_saga_create(ack_tx, saga_id, template_params, dag);
            }
            SecClientMsg::SagaResume {
                ack_tx,
                saga_id,
                template_params,
                dag,
            } => {
                self.cmd_saga_resume(ack_tx, saga_id, template_params, dag);
            }
            SecClientMsg::SagaStart { ack_tx, saga_id } => {
                self.cmd_saga_start(ack_tx, saga_id);
            }
            SecClientMsg::SagaList { ack_tx, marker, limit } => {
                self.cmd_saga_list(ack_tx, marker, limit);
            }
            SecClientMsg::SagaGet { ack_tx, saga_id } => {
                self.cmd_saga_get(ack_tx, saga_id);
            }
            SecClientMsg::SagaInjectError {
                ack_tx,
                saga_id,
                node_id,
                error_type,
            } => {
                self.cmd_saga_inject_error(
                    ack_tx, saga_id, node_id, error_type,
                );
            }
            SecClientMsg::SagaInjectHook {
                ack_tx,
                saga_id,
                node_id,
                point,
                hook,
            } => {
                self.cmd_saga_inject_hook(
                    ack_tx, saga_id, node_id, point, hook,
                );
            }
            SecClientMsg::Shutdown => self.cmd_shutdown(),
        }
    }

    fn cmd_saga_create(
        &mut self,
        ack_tx: oneshot::Sender<
            Result<BoxFuture<'static, SagaResult>, anyhow::Error>,
        >,
        saga_id: SagaId,
        template_params: Box<dyn TemplateParams>,
        dag: Arc<SagaDag>,
    ) {
        self.do_saga_create(ack_tx, saga_id, template_params, dag, false);
    }

    fn do_saga_create(
        &mut self,
        ack_tx: oneshot::Sender<
            Result<BoxFuture<'static, SagaResult>, anyhow::Error>,
        >,
        saga_id: SagaId,
        template_params: Box<dyn TemplateParams>,
        dag: Arc<SagaDag>,
        autostart: bool,
    ) {
        let log = self.log.new(o!(
            "saga_id" => saga_id.to_string(),
            "saga_name" => dag.saga_name.to_string(),
        ));
        // TODO-log Figure out the way to log JSON objects to a JSON drain
        // TODO(AJS) - Get rid of this unwrap?
        let serialized_dag = serde_json::to_value(&dag)
            .map_err(ActionError::new_serialize)
            .context("serializing new saga dag")
            .unwrap();
        info!(&log, "saga create";
             "dag" => serde_json::to_string(&serialized_dag).unwrap()
        );

        // Before doing anything else, create a persistent record for this saga.
        let saga_create = SagaCreateParams {
            id: saga_id,
            name: dag.saga_name.clone(),
            dag: serialized_dag.clone(),
            state: SagaCachedState::Running,
        };
        let store = Arc::clone(&self.sec_store);
        let create_future = async move {
            let result = store
                .saga_create(saga_create)
                .await
                .context("creating saga record");
            if let Err(error) = result {
                Sec::client_respond(&log, ack_tx, Err(error));
                None
            } else {
                Some(SecStep::SagaInsert(SagaInsertData {
                    ack_tx,
                    log,
                    saga_id,
                    template_params,
                    serialized_dag,
                    autostart,
                }))
            }
        }
        .boxed();

        self.futures.push(create_future);
    }

    fn cmd_saga_resume(
        &mut self,
        ack_tx: oneshot::Sender<
            Result<BoxFuture<'static, SagaResult>, anyhow::Error>,
        >,
        saga_id: SagaId,
        template_params: Box<dyn TemplateParams>,
        dag: Arc<SagaDag>,
    ) {
        let log = self.log.new(o!(
            "saga_id" => saga_id.to_string(),
            "saga_name" => dag.saga_name.to_string(),
        ));
        // TODO-log Figure out the way to log JSON objects to a JSON drain
        // TODO(AJS) - Get rid of this unwrap?
        let serialized_dag = serde_json::to_value(&dag)
            .map_err(ActionError::new_serialize)
            .context("serializing new saga dag")
            .unwrap();
        info!(&log, "saga resume";
             "dag" => serde_json::to_string(&serialized_dag).unwrap()
        );
        self.saga_insert(SagaInsertData {
            ack_tx,
            log,
            saga_id,
            template_params,
            serialized_dag,
            autostart: false,
        })
    }

    fn cmd_saga_list(
        &self,
        ack_tx: oneshot::Sender<Vec<SagaView>>,
        marker: Option<SagaId>,
        limit: NonZeroU32,
    ) {
        trace!(&self.log, "saga_list");
        // TODO-cleanup
        let log = self.log.new(o!());

        // We always expect to be able to go from NonZeroU32 to usize.  This
        // would only not be true on systems with usize < 32 bits, which seems
        // an unlikely target for us.
        let limit = usize::try_from(limit.get()).unwrap();
        let futures = match marker {
            None => self
                .sagas
                .values()
                .take(limit)
                .map(SagaView::from_saga)
                .collect::<Vec<_>>(),
            Some(marker_value) => {
                use std::ops::Bound;
                self.sagas
                    .range((Bound::Excluded(marker_value), Bound::Unbounded))
                    .take(limit)
                    .map(|(_, v)| SagaView::from_saga(v))
                    .collect::<Vec<_>>()
            }
        };

        self.futures.push(
            async move {
                let views = futures::stream::iter(futures)
                    .then(|f| f)
                    .collect::<Vec<SagaView>>()
                    .await;
                Sec::client_respond(&log, ack_tx, views);
                None
            }
            .boxed(),
        );
    }

    // TODO-cleanup We should define a useful error type for the SEC.  This
    // function can only produce a NotFound, and we use `()` just to
    // communicate that there's only one kind of error here (so that the caller
    // can produce an appropriate NotFound instead of a generic error).
    fn cmd_saga_get(
        &self,
        ack_tx: oneshot::Sender<Result<SagaView, ()>>,
        saga_id: SagaId,
    ) {
        trace!(&self.log, "saga_get"; "saga_id" => %saga_id);
        let maybe_saga = self.saga_lookup(saga_id);
        if maybe_saga.is_err() {
            Sec::client_respond(&self.log, ack_tx, Err(()));
            return;
        }

        let fut = SagaView::from_saga(maybe_saga.unwrap());
        let log = self.log.new(o!());
        let the_fut = async move {
            let saga_view = fut.await;
            Sec::client_respond(&log, ack_tx, Ok(saga_view));
            None
        };
        self.futures.push(the_fut.boxed());
    }

    fn cmd_saga_inject_error(
        &self,
        ack_tx: oneshot::Sender<Result<(), anyhow::Error>>,
        saga_id: SagaId,
        node_id: NodeIndex,
        error_type: ErrorInjected,
    ) {
        trace!(
            &self.log,
            "saga_inject_error";
            "saga_id" => %saga_id,
            "node_id" => ?node_id,
            "error_type" => ?error_type,
        );
        let maybe_saga = self.saga_lookup(saga_id);
        if let Err(e) = maybe_saga {
            Sec::client_respond(&self.log, ack_tx, Err(e));
            return;
        }

        let saga = maybe_saga.unwrap();
        let exec = match &saga.run_state {
            SagaRunState::Ready { exec, .. } => Arc::clone(exec),
            SagaRunState::Running { exec, .. } => Arc::clone(exec),
            SagaRunState::Done { .. } => {
                Sec::client_respond(
                    &self.log,
                    ack_tx,
                    Err(anyhow!("saga is not running: {}", saga_id)),
                );
                return;
            }
        };
        let log = self.log.new(o!());
        let fut = async move {
            match error_type {
                ErrorInjected::FailAction => {
                    exec.inject_error(node_id).await;
                }
                ErrorInjected::FailUndoAction => {
                    exec.inject_error_undo(node_id).await;
                }
                ErrorInjected::Repeat(repeat) => {
                    exec.inject_repeat(node_id, repeat).await;
                }
            }
            Sec::client_respond(&log, ack_tx, Ok(()));
            None
        }
        .boxed();
        self.futures.push(fut);
    }

    fn cmd_saga_inject_hook(
        &self,
        ack_tx: oneshot::Sender<Result<(), anyhow::Error>>,
        saga_id: SagaId,
        node_id: NodeIndex,
        point: InjectedHookPoint,
        hook: InjectedHook,
    ) {
        trace!(
            &self.log,
            "saga_inject_hook";
            "saga_id" => %saga_id,
            "node_id" => ?node_id,
            "point" => ?point,
        );
        let maybe_saga = self.saga_lookup(saga_id);
        if let Err(e) = maybe_saga {
            Sec::client_respond(&self.log, ack_tx, Err(e));
            return;
        }

        let saga = maybe_saga.unwrap();
        let exec = match &saga.run_state {
            SagaRunState::Ready { exec, .. } => Arc::clone(exec),
            SagaRunState::Running { exec, .. } => Arc::clone(exec),
            SagaRunState::Done { .. } => {
                Sec::client_respond(
                    &self.log,
                    ack_tx,
                    Err(anyhow!("saga is not running: {}", saga_id)),
                );
                return;
            }
        };
        let log = self.log.new(o!());
        let fut = async move {
            exec.inject_hook(node_id, point, hook).await;
            Sec::client_respond(&log, ack_tx, Ok(()));
            None
        }
        .boxed();
        self.futures.push(fut);
    }

    fn cmd_shutdown(&mut self) {
        // TODO We probably want to stop executing any sagas that are running at
        // this point.
        info!(&self.log, "initiating shutdown");
        self.shutdown = true;
    }

    // Dispatch functions for SagaExecutor messages

    fn dispatch_exec_message(&mut self, exec_message: SecExecMsg) {
        let log = self.log.new(o!());
        let store = Arc::clone(&self.sec_store);
        match exec_message {
            SecExecMsg::LogEvent(log_data) => {
                self.futures
                    .push(Sec::executor_log(log, store, log_data).boxed());
            }
            SecExecMsg::UpdateCachedState(update_data) => {
                self.futures.push(
                    Sec::executor_update(log, store, update_data).boxed(),
                );
            }
            SecExecMsg::SagaGet(get_data) => {
                self.executor_saga_get(get_data);
            }
        };
    }

    async fn executor_log(
        log: slog::Logger,
        store: Arc<dyn SecStore>,
        log_data: SagaLogEventData,
    ) -> Option<SecStep> {
        debug!(&log, "saga log event";
            "new_state" => ?log_data.event
        );
        let ack_tx = log_data.ack_tx;
        store.record_event(log_data.event).await;
        Sec::client_respond(&log, ack_tx, ());
        None
    }

    async fn executor_update(
        log: slog::Logger,
        store: Arc<dyn SecStore>,
        update_data: SagaUpdateCacheData,
    ) -> Option<SecStep> {
        info!(&log, "update for saga cached state";
            "saga_id" => update_data.saga_id.to_string(),
            "new_state" => ?update_data.updated_state
        );
        let ack_tx = update_data.ack_tx;
        store.saga_update(update_data.saga_id, update_data.updated_state).await;
        Sec::client_respond(&log, ack_tx, ());
        None
    }

    fn executor_saga_get(&self, get_data: SagaGetData) {
        self.cmd_saga_get(get_data.ack_tx, get_data.saga_id);
    }

    fn saga_lookup(&self, saga_id: SagaId) -> Result<&Saga, anyhow::Error> {
        self.sagas
            .get(&saga_id)
            .ok_or_else(|| anyhow!("no such saga: {}", saga_id))
    }

    fn saga_remove(&mut self, saga_id: SagaId) -> Result<Saga, anyhow::Error> {
        self.sagas
            .remove(&saga_id)
            .ok_or_else(|| anyhow!("no such saga: {}", saga_id))
    }
}

/// Represents the internal state of a saga in the [`Sec`]
struct Saga {
    id: SagaId,
    log: slog::Logger,
    dag: serde_json::Value,
    run_state: SagaRunState,
}

#[derive(Debug)]
pub enum SagaRunState {
    /// Saga is ready to be run
    Ready {
        /// Handle to executor (for status, etc.)
        exec: Arc<dyn SagaExecManager>,
        /// Notify when the saga is done
        waiter: oneshot::Sender<SagaResult>,
    },
    /// Saga is currently running
    Running {
        /// Handle to executor (for status, etc.)
        exec: Arc<dyn SagaExecManager>,
        /// Notify when the saga is done
        waiter: oneshot::Sender<SagaResult>,
    },
    /// Saga has finished
    Done {
        /// Final execution status
        status: SagaExecStatus,
        /// Overall saga result
        result: SagaResult,
    },
}

/// Describes the next step that an SEC needs to take in order to process a
/// command, execute a saga, or any other asynchronous work
///
/// This provides a uniform interface that can be processed in the body of the
/// SEC loop.
///
/// In some cases, it would seem clearer to write straight-line async code to
/// handle a complete client request.  However, that code would wind up
/// borrowing the Sec (sometimes mutably) for the duration of async work.  It's
/// important to avoid that here in order to avoid deadlock or blocking all
/// operations in pathological conditions (e.g., when writes to the database
/// hang).
enum SecStep {
    /// Start tracking a new saga, either as part of "create" or "resume"
    SagaInsert(SagaInsertData),

    /// A saga has just finished.
    SagaDone(SagaDoneData),
}

/// Data associated with [`SecStep::SagaInsert`]
// TODO-cleanup This could probably be commonized with a struct that makes up
// the body of the CreateSaga message.
struct SagaInsertData {
    log: slog::Logger,
    saga_id: SagaId,
    template_params: Box<dyn TemplateParams>,
    serialized_dag: serde_json::Value,
    ack_tx:
        oneshot::Sender<Result<BoxFuture<'static, SagaResult>, anyhow::Error>>,
    autostart: bool,
}

/// Data associated with [`SecStep::SagaDone`]
struct SagaDoneData {
    saga_id: SagaId,
    result: SagaResult,
    status: SagaExecStatus,
}

/// Simple file-based serialization and deserialization of a whole saga,
/// intended only for testing and debugging
#[derive(Deserialize, Serialize)]
pub struct SagaSerialized {
    pub saga_id: SagaId,
    pub dag: serde_json::Value,
    pub events: Vec<SagaNodeEvent>,
}

impl TryFrom<SagaSerialized> for SagaLog {
    type Error = anyhow::Error;
    fn try_from(s: SagaSerialized) -> Result<SagaLog, anyhow::Error> {
        SagaLog::new_recover(s.saga_id, s.events)
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::saga_log::SagaNodeEventKind;
    use crate::saga_log::SagaNodeLoadStatus;
    use crate::test_helpers::{
        make_diamond_saga, make_test_saga, TestContext, TestSaga,
    };
    use crate::{SagaId, SagaNodeId};
    use slog::Drain;

    fn new_log() -> slog::Logger {
        let decorator = slog_term::TermDecorator::new().build();
        let drain = slog_term::FullFormat::new(decorator).build().fuse();
        let drain = slog::LevelFilter(drain, slog::Level::Warning).fuse();
        let drain = slog_async::Async::new(drain).build().fuse();
        slog::Logger::root(drain, slog::o!())
    }

    fn new_sec(log: &slog::Logger) -> SecClient {
        crate::sec(
            log.new(slog::o!()),
            Arc::new(crate::InMemorySecStore::new()),
        )
    }

    struct TestArguments<'a> {
        repeat: Option<(NodeIndex, RepeatInjected)>,
        fail_node: Option<NodeIndex>,
        counts: &'a [Counts],
    }

    struct Counts {
        action: u32,
        undo: u32,
    }

    // We have a lot of tests which attempt to:
    // - Inject some repeats
    // - Inject some failures
    // - Observe the count of "which nodes were called"
    //
    // This helper intends to reduce some of that boilerplate.
    async fn saga_runner_helper(arguments: TestArguments<'_>) {
        // Test setup
        let log = new_log();
        let sec = new_sec(&log);
        let (registry, dag) = make_test_saga();

        // Saga Creation
        let saga_id = SagaId::new_v4();
        let context = Arc::new(TestContext::new());
        let saga_future = sec
            .saga_create(saga_id, Arc::clone(&context), dag, registry)
            .await
            .expect("failed to create saga");

        // Only injects an error if one was requested
        if let Some((repeat_node, repeat_operation)) = arguments.repeat {
            sec.saga_inject_repeat(saga_id, repeat_node, repeat_operation)
                .await
                .expect("failed to inject repeat");
        }

        // Only injects a failure if one was requested
        if let Some(fail_node) = arguments.fail_node {
            sec.saga_inject_error(saga_id, fail_node)
                .await
                .expect("failed to inject error");
        }

        sec.saga_start(saga_id).await.expect("failed to start saga running");
        let result = saga_future.await;
        if arguments.fail_node.is_some() {
            result.kind.expect_err("should have failed; we injected an error!");
        } else {
            let output = result.kind.unwrap();
            assert_eq!(output.lookup_node_output::<i32>("n1_out").unwrap(), 1);
            assert_eq!(output.lookup_node_output::<i32>("n2_out").unwrap(), 2);
        }
        let counts = &arguments.counts;
        assert_eq!(context.get_count("do_n1"), counts[0].action);
        assert_eq!(context.get_count("undo_n1"), counts[0].undo);
        assert_eq!(context.get_count("do_n2"), counts[1].action);
        assert_eq!(context.get_count("undo_n2"), counts[1].undo);
    }

    // Tests the "normal flow" for a newly created saga: create + start.
    #[tokio::test]
    async fn test_saga_create_and_start_executes_saga() {
        saga_runner_helper(TestArguments {
            repeat: None,
            fail_node: None,
            counts: &[
                Counts { action: 1, undo: 0 },
                Counts { action: 1, undo: 0 },
            ],
        })
        .await;
    }

    #[tokio::test]
    async fn test_saga_inject_repeat_and_then_succeed() {
        saga_runner_helper(TestArguments {
            repeat: Some((
                NodeIndex::new(0),
                RepeatInjected {
                    action: NonZeroU32::new(2).unwrap(),
                    undo: NonZeroU32::new(1).unwrap(),
                },
            )),
            fail_node: None,
            counts: &[
                Counts { action: 2, undo: 0 },
                Counts { action: 1, undo: 0 },
            ],
        })
        .await;
    }

    #[tokio::test]
    async fn test_saga_inject_repeat_and_then_fail() {
        saga_runner_helper(TestArguments {
            repeat: Some((
                NodeIndex::new(0),
                RepeatInjected {
                    action: NonZeroU32::new(2).unwrap(),
                    undo: NonZeroU32::new(1).unwrap(),
                },
            )),
            fail_node: Some(NodeIndex::new(1)),
            counts: &[
                Counts { action: 2, undo: 1 },
                Counts { action: 0, undo: 0 },
            ],
        })
        .await;
    }

    #[tokio::test]
    async fn test_saga_inject_repeat_fail_and_repeat_undo() {
        saga_runner_helper(TestArguments {
            repeat: Some((
                NodeIndex::new(0),
                RepeatInjected {
                    action: NonZeroU32::new(2).unwrap(),
                    undo: NonZeroU32::new(2).unwrap(),
                },
            )),
            fail_node: Some(NodeIndex::new(1)),
            counts: &[
                Counts { action: 2, undo: 2 },
                Counts { action: 0, undo: 0 },
            ],
        })
        .await;
    }

    #[tokio::test]
    async fn test_saga_inject_and_fail_repeat_undo_only() {
        saga_runner_helper(TestArguments {
            repeat: Some((
                NodeIndex::new(0),
                RepeatInjected {
                    action: NonZeroU32::new(1).unwrap(),
                    undo: NonZeroU32::new(2).unwrap(),
                },
            )),
            fail_node: Some(NodeIndex::new(1)),
            counts: &[
                Counts { action: 1, undo: 2 },
                Counts { action: 0, undo: 0 },
            ],
        })
        .await;
    }

    #[tokio::test]
    async fn test_saga_inject_and_fail_repeat_many_times() {
        saga_runner_helper(TestArguments {
            repeat: Some((
                NodeIndex::new(0),
                RepeatInjected {
                    action: NonZeroU32::new(3).unwrap(),
                    undo: NonZeroU32::new(5).unwrap(),
                },
            )),
            fail_node: Some(NodeIndex::new(1)),
            counts: &[
                Counts { action: 3, undo: 5 },
                Counts { action: 0, undo: 0 },
            ],
        })
        .await;
    }

    // Tests error injection skips execution of the actions, and fails the saga.
    #[tokio::test]
    async fn test_saga_fails_after_error_injection() {
        saga_runner_helper(TestArguments {
            repeat: None,
            fail_node: Some(NodeIndex::new(0)),
            counts: &[
                Counts { action: 0, undo: 0 },
                Counts { action: 0, undo: 0 },
            ],
        })
        .await;
    }

    // Tests that omitting "start" after creation doesn't execute the saga.
    #[tokio::test]
    async fn test_saga_create_without_start_does_not_run_saga() {
        // Test setup
        let log = new_log();
        let sec = new_sec(&log);
        let (registry, dag) = make_test_saga();

        // Saga Creation
        let saga_id = SagaId::new_v4();
        let context = Arc::new(TestContext::new());
        let saga_future = sec
            .saga_create(saga_id, Arc::clone(&context), dag, registry)
            .await
            .expect("failed to create saga");

        tokio::select! {
            _ = saga_future => {
                panic!("saga_create future shouldn't complete without start");
            },
            _ = tokio::time::sleep(tokio::time::Duration::from_millis(1)) => {},
        }
        assert_eq!(context.get_count("do_n1"), 0);
        assert_eq!(context.get_count("undo_n1"), 0);
        assert_eq!(context.get_count("do_n2"), 0);
        assert_eq!(context.get_count("undo_n2"), 0);
    }

    // Tests that resume + start executes the saga. This is the normal flow
    // for sagas which have been recovered from durable storage across
    // a reboot.
    #[tokio::test]
    async fn test_saga_resume_and_start_executes_saga() {
        // Test setup
        let log = new_log();
        let sec = new_sec(&log);
        let (registry, dag) = make_test_saga();

        // Saga Creation
        let saga_id = SagaId::new_v4();
        let context = Arc::new(TestContext::new());
        let saga_future = sec
            .saga_resume(
                saga_id,
                Arc::clone(&context),
                serde_json::to_value(Arc::try_unwrap(dag).unwrap()).unwrap(),
                registry,
                vec![],
            )
            .await
            .expect("failed to resume saga");

        sec.saga_start(saga_id).await.expect("failed to start saga running");
        let result = saga_future.await;
        let output = result.kind.unwrap();
        assert_eq!(output.lookup_node_output::<i32>("n1_out").unwrap(), 1);
        assert_eq!(context.get_count("do_n1"), 1);
        assert_eq!(context.get_count("undo_n1"), 0);
        assert_eq!(context.get_count("do_n2"), 1);
        assert_eq!(context.get_count("undo_n2"), 0);
    }

    // Tests that at *most* one of create + resume should be used for a saga,
    // or else the saga executor throws an error.
    #[tokio::test]
    async fn test_saga_resuming_already_created_saga_fails() {
        // Test setup
        let log = new_log();
        let sec = new_sec(&log);
        let (registry, dag) = make_test_saga();

        // Saga Creation
        let saga_id = SagaId::new_v4();
        let context = Arc::new(TestContext::new());
        let _unused_future = sec
            .saga_create(
                saga_id,
                Arc::clone(&context),
                dag.clone(),
                registry.clone(),
            )
            .await
            .expect("failed to create saga");

        let err = sec
            .saga_resume(
                saga_id,
                Arc::clone(&context),
                serde_json::to_value((*dag).clone()).unwrap(),
                registry,
                vec![],
            )
            .await
            .err()
            .expect("Resuming the saga should fail");

        assert!(err.to_string().contains("cannot be inserted; already in use"));
    }

    /// Truncate a captured saga log to simulate a crash immediately after
    /// `node` recorded an event of kind `kind`, dropping everything recorded
    /// after it.
    ///
    /// The result is a log in which the saga is left in an in-progress state,
    /// which recovery must treat as a resume.
    fn truncate_log_after(
        events: &[SagaNodeEvent],
        node: NodeIndex,
        kind: SagaNodeEventKind,
    ) -> Vec<SagaNodeEvent> {
        let node_id = SagaNodeId::from(node);
        let last = events
            .iter()
            .position(|e| e.node_id == node_id && e.event_type.kind() == kind)
            .unwrap_or_else(|| {
                panic!(
                    "captured log should contain a {:?} event for the node",
                    kind,
                )
            });
        // ..=last rather than ..last because we want to include the event
        // identified by (node, kind) in the truncated log.
        events[..=last].to_vec()
    }

    /// Simulate a saga that crashed partway through and was then recovered.
    ///
    /// This works in two phases:
    ///
    /// 1. Run the test saga to completion and capture its log.  If
    ///    `inject_error_at_node` is `Some`, an error is injected at that node
    ///    first, to simulate a saga failure and resulting unwind.
    ///
    /// 2. Truncate the log just after `truncate_after_node`'s first
    ///    `truncate_after_event_kind` event, then resume from it in a second
    ///    context.
    ///
    /// Returns:
    ///
    /// * The second `TestContext`.
    /// * The result of the recovered run.
    async fn resume_from_truncated_log(
        inject_error_at_node: Option<&str>,
        truncate_after_node: &str,
        truncate_after_event_kind: SagaNodeEventKind,
    ) -> (Arc<TestContext>, SagaResult) {
        let log = new_log();
        let (registry, dag) = make_test_saga();
        let saga_id = SagaId::new_v4();

        // Phase 1: run the saga and capture its log.
        let captured = {
            let sec = new_sec(&log);
            let context = Arc::new(TestContext::new());
            let saga_future = sec
                .saga_create(
                    saga_id,
                    context,
                    Arc::clone(&dag),
                    Arc::clone(&registry),
                )
                .await
                .expect("created saga");
            if let Some(name) = inject_error_at_node {
                let node =
                    dag.get_index(name).expect("inject node should exist");
                sec.saga_inject_error(saga_id, node)
                    .await
                    .expect("injecting an error succeeded");
            }
            sec.saga_start(saga_id).await.expect("started saga");
            saga_future.await.saga_log.events().to_vec()
        };

        // Leave `truncate_after_node` in the state after
        // `truncate_after_event_kind`. This can be an in-progress or completed
        // state.
        let truncation_node = dag
            .get_index(truncate_after_node)
            .expect("truncation node should exist");
        let resume_log = truncate_log_after(
            &captured,
            truncation_node,
            truncate_after_event_kind,
        );

        // Phase 2: a fresh SEC resumes from the truncated log.
        let sec = new_sec(&log);
        let context = Arc::new(TestContext::new());
        let saga_future = sec
            .saga_resume(
                saga_id,
                Arc::clone(&context),
                serde_json::to_value(&*dag).unwrap(),
                Arc::clone(&registry),
                resume_log,
            )
            .await
            .expect("created resumed saga");
        sec.saga_start(saga_id).await.expect("started resumed saga");
        let result = saga_future.await;
        (context, result)
    }

    #[tokio::test]
    async fn test_resume_forward_in_progress_node() {
        // Set things up so that `n2` durably started but, as far as the durable
        // log is concerned, crashed mid-action.
        let (context, result) = resume_from_truncated_log(
            None,
            "n2_out",
            SagaNodeEventKind::Started,
        )
        .await;
        let output = result.kind.expect("resumed saga should succeed");

        // `n1` was durably marked as `Succeeded`, so its action is not re-run.
        assert_eq!(context.get_count("do_n1"), 0, "n1 must not re-run");
        // `n2` resumes and runs exactly once.
        assert_eq!(
            context.get_count("do_n2"),
            1,
            "n2 must resume and run exactly once"
        );
        // No undo runs.
        assert_eq!(context.get_count("undo_n1"), 0);
        assert_eq!(context.get_count("undo_n2"), 0);
        assert_eq!(output.lookup_node_output::<i32>("n2_out").unwrap(), 2);
    }

    #[tokio::test]
    async fn test_resume_undo_in_progress_node() {
        // Set things up so that:
        //
        // * `n2` fails and the saga unwinds.
        // * `n1`'s undo durably started but crashed before finishing.
        // * `n2` remains `Failed`.
        let (context, result) = resume_from_truncated_log(
            Some("n2_out"),
            "n1_out",
            SagaNodeEventKind::UndoStarted,
        )
        .await;
        result.kind.expect_err("resumed saga should remain failed");

        // `n1`'s undo resumes and runs exactly once.
        assert_eq!(
            context.get_count("undo_n1"),
            1,
            "n1 undo must resume and run exactly once"
        );
        // No forward actions are re-run.
        assert_eq!(context.get_count("do_n1"), 0, "n1 forward must not re-run");
        assert_eq!(context.get_count("do_n2"), 0, "n2 forward must not re-run");
        // `n2` (which failed) is never undone.
        assert_eq!(context.get_count("undo_n2"), 0, "failed n2 is not undone");
    }

    // Helper to test recovering a saga that crashed mid-unwind, where a
    // fan-in (join) node never started because one of its parent branches
    // failed.
    //
    // This helper runs the diamond saga fixture with `p` injected to fail (and,
    // when `fail_a_undo` is set, `a`'s undo injected to fail too), truncates
    // the durable log just after `a` records `truncate_after_event_kind`, and
    // recovers a fresh SEC from it.
    async fn recover_unwound_diamond_join(
        truncate_after_event_kind: SagaNodeEventKind,
        fail_a_undo: bool,
    ) -> (Arc<TestContext>, SagaResult) {
        let log = new_log();
        let (registry, dag) = make_diamond_saga();
        let saga_id = SagaId::new_v4();
        let a = dag.get_index("a_out").expect("a_out should exist");
        let c = dag.get_index("c_out").expect("c_out should exist");

        // Phase 1: run the diamond to a terminal state and capture its durable
        // log.  Only `p` fails in the forward direction; `a` succeeds and is
        // then unwound. (If `fail_a_undo` is set, `a`'s undo fails as well.)
        let captured = {
            let sec = new_sec(&log);
            let context = Arc::new(TestContext::new());
            let saga_future = sec
                .saga_create(
                    saga_id,
                    context,
                    Arc::clone(&dag),
                    Arc::clone(&registry),
                )
                .await
                .expect("failed to create saga");
            let p = dag.get_index("p_out").expect("p_out should exist");
            sec.saga_inject_error(saga_id, p).await.expect("inject p");
            if fail_a_undo {
                sec.saga_inject_error_undo(saga_id, a)
                    .await
                    .expect("inject a undo");
            }
            sec.saga_start(saga_id).await.expect("failed to start saga");
            let result = saga_future.await;
            result
                .kind
                .expect_err("saga should have failed; we injected an error");
            result.saga_log.events().to_vec()
        };

        // Truncate just after `truncate_after_event_kind`, leaving the saga
        // mid-unwind with `a` in an undoing state and `start` not yet undone.
        let resume_log =
            truncate_log_after(&captured, a, truncate_after_event_kind);

        // Confirm the truncated log holds the expected combination of events.
        let resume_status = SagaLog::new_recover(saga_id, resume_log.clone())
            .expect("truncated log should rebuild");
        match resume_status.load_status_for_node(a.into()) {
            SagaNodeLoadStatus::UndoStarted(_)
            | SagaNodeLoadStatus::UndoFinished
            | SagaNodeLoadStatus::UndoFailed(_) => {}
            other => panic!("expected `a` in an undoing state, got {other:?}"),
        }
        match resume_status.load_status_for_node(c.into()) {
            SagaNodeLoadStatus::NeverStarted => {}
            other => {
                panic!(
                    "expected join node `c` to be NeverStarted, got {other:?}"
                )
            }
        }

        // Phase 2: a fresh SEC recovers from the truncated log.  Recovery must
        // succeed, then drive the saga to a failed terminal state.
        let sec = new_sec(&log);
        let context = Arc::new(TestContext::new());
        let saga_future = sec
            .saga_resume(
                saga_id,
                Arc::clone(&context),
                serde_json::to_value(&*dag).unwrap(),
                Arc::clone(&registry),
                resume_log,
            )
            .await
            .expect("recovery must succeed for a legal mid-unwind log");
        sec.saga_start(saga_id).await.expect("failed to start recovered saga");
        let result = saga_future.await;
        (context, result)
    }

    // Recover when the join's parent crashed with its undo already finished:
    // `a` is `UndoFinished`, so only the rest of the unwind remains.
    #[tokio::test]
    async fn test_recover_unwound_join_parent_undo_finished() {
        let (context, result) = recover_unwound_diamond_join(
            SagaNodeEventKind::UndoFinished,
            false,
        )
        .await;
        result.kind.expect_err("recovered saga should remain failed");

        // `a` had already finished undoing and `p` failed, so finishing the
        // unwind (undoing the internal `start` node) re-runs no user action or
        // undo.
        assert_eq!(context.get_count("do_node"), 0, "no action should re-run");
        assert_eq!(context.get_count("undo_node"), 0, "no undo should re-run");
    }

    // Recover when the join's parent crashed with its undo in progress: `a` is
    // `UndoStarted`, so recovery must resume and complete that undo.
    #[tokio::test]
    async fn test_recover_unwound_join_parent_undo_started() {
        let (context, result) =
            recover_unwound_diamond_join(SagaNodeEventKind::UndoStarted, false)
                .await;
        result.kind.expect_err("recovered saga should remain failed");

        // `a`'s undo was only `UndoStarted` durably, so recovery resumes it and
        // runs it exactly once; no forward action re-runs.
        assert_eq!(context.get_count("do_node"), 0, "no action should re-run");
        assert_eq!(
            context.get_count("undo_node"),
            1,
            "`a`'s undo should resume and run exactly once"
        );
    }

    // Recover when the join's parent's undo had already failed: `a` is
    // `UndoFailed`, so the saga is stuck and recovery re-runs nothing.
    #[tokio::test]
    async fn test_recover_unwound_join_parent_undo_failed() {
        let (context, result) =
            recover_unwound_diamond_join(SagaNodeEventKind::UndoFailed, true)
                .await;
        result.kind.expect_err("recovered saga should remain failed");

        // `a`'s undo had already failed durably, so recovery records the
        // failure without re-running any action or undo.
        assert_eq!(context.get_count("do_node"), 0, "no action should re-run");
        assert_eq!(context.get_count("undo_node"), 0, "no undo should re-run");
    }

    // Tests that started sagas must have previously been created (or resumed).
    #[tokio::test]
    async fn test_saga_start_without_create_fails() {
        // Test setup
        let log = new_log();
        let sec = new_sec(&log);

        // Saga Creation
        let saga_id = SagaId::new_v4();
        let err = sec
            .saga_start(saga_id)
            .await
            .err()
            .expect("Starting an uncreated saga should fail");

        assert!(err.to_string().contains("no such saga"));
    }

    // Tests that sagas can only be started once.
    #[tokio::test]
    async fn test_sagas_can_only_be_started_once() {
        // Test setup
        let log = new_log();
        let sec = new_sec(&log);
        let (registry, dag) = make_test_saga();

        // Saga Creation
        let saga_id = SagaId::new_v4();
        let context = Arc::new(TestContext::new());
        let _unused_future = sec
            .saga_create(saga_id, Arc::clone(&context), dag, registry)
            .await
            .expect("failed to create saga");

        let _ = sec.saga_start(saga_id).await.expect("failed to start saga");
        let err = sec
            .saga_start(saga_id)
            .await
            .err()
            .expect("Double starting a saga should fail");
        assert!(err.to_string().contains("saga not in \"ready\" state"));
    }

    // Test the situation described in #17 and fixed by #466:
    //
    // * Two parallel nodes fail.
    // * Unwinding from the first causes the state of the second to be checked.
    // * The failure of the second is recorded in the in-memory log but not yet
    //   in `node_errors`.
    //
    // Before #466, this tripped the `node_errors` assertion in
    // `node_exec_state`.
    #[tokio::test]
    async fn test_concurrent_failures_dont_panic() {
        let log = new_log();
        let sec = new_sec(&log);
        let (registry, dag) = make_diamond_saga();

        let saga_id = SagaId::new_v4();
        let context = Arc::new(TestContext::new());
        let saga_future = sec
            .saga_create(
                saga_id,
                Arc::clone(&context),
                Arc::clone(&dag),
                registry,
            )
            .await
            .expect("failed to create saga");

        let a = dag.get_index("a_out").expect("a_out should exist");
        let p = dag.get_index("p_out").expect("p_out should exist");
        sec.saga_inject_error(saga_id, a).await.expect("inject a");
        sec.saga_inject_error(saga_id, p).await.expect("inject p");

        sec.saga_start(saga_id).await.expect("failed to start saga");

        let result = saga_future.await;
        result.kind.expect_err(
            "saga should have failed, since we injected two errors",
        );
    }

    // Runs the diamond saga with `c`'s action failing and the undo actions of
    // both `a` and `p` failing.
    //
    // `a` and `p` have no dependency on each other, so the executor runs their
    // undo actions at the same time.  That means both undo actions fail while
    // the other one is still outstanding.  The saga winds up stuck.
    //
    // Returns the saga's id, its DAG, its action registry, and its result.
    async fn run_diamond_with_two_undo_failures(
        log: &slog::Logger,
    ) -> (SagaId, Arc<SagaDag>, Arc<ActionRegistry<TestSaga>>, SagaResult) {
        let sec = new_sec(log);
        let (registry, dag) = make_diamond_saga();
        let saga_id = SagaId::new_v4();
        let context = Arc::new(TestContext::new());
        let saga_future = sec
            .saga_create(
                saga_id,
                context,
                Arc::clone(&dag),
                Arc::clone(&registry),
            )
            .await
            .expect("failed to create saga");

        let a = dag.get_index("a_out").expect("a_out should exist");
        let p = dag.get_index("p_out").expect("p_out should exist");
        let c = dag.get_index("c_out").expect("c_out should exist");
        sec.saga_inject_error(saga_id, c).await.expect("inject c");
        sec.saga_inject_error_undo(saga_id, a).await.expect("inject a undo");
        sec.saga_inject_error_undo(saga_id, p).await.expect("inject p undo");

        sec.saga_start(saga_id).await.expect("failed to start saga");
        let result = saga_future.await;
        (saga_id, dag, registry, result)
    }

    // Verifies that the executor does not crash when two undo actions fail in
    // parallel.  (This is a regression test for #473.)
    #[tokio::test]
    async fn test_concurrent_undo_failures_dont_panic() {
        let log = new_log();
        let (_, dag, _, result) =
            run_diamond_with_two_undo_failures(&log).await;
        let error = result.kind.expect_err(
            "saga should have failed, since we injected an action error",
        );
        assert!(
            error.undo_failure.is_some(),
            "saga result should report that an undo action failed"
        );

        // Both undo failures should be durably recorded.  The two undo actions
        // race with each other, so we sort before comparing.
        let mut undo_failed: Vec<_> = result
            .saga_log
            .events()
            .iter()
            .filter(|e| e.event_type.kind() == SagaNodeEventKind::UndoFailed)
            .map(|e| e.node_id)
            .collect();
        undo_failed.sort();
        let a = dag.get_index("a_out").expect("a_out should exist");
        let p = dag.get_index("p_out").expect("p_out should exist");
        let mut expected = vec![SagaNodeId::from(a), SagaNodeId::from(p)];
        expected.sort();
        assert_eq!(
            undo_failed, expected,
            "both undo failures should appear in the log"
        );
    }

    // Verifies that recovering a saga with two undo action failures does not
    // crash.  (This is a regression test for #473.)
    #[tokio::test]
    async fn test_recover_saga_with_two_undo_failures() {
        let log = new_log();
        let (saga_id, dag, registry, result) =
            run_diamond_with_two_undo_failures(&log).await;
        result.kind.expect_err("saga should have failed");
        let events = result.saga_log.events().to_vec();

        // A fresh SEC recovers the stuck saga from that log.
        let sec = new_sec(&log);
        let context = Arc::new(TestContext::new());
        let saga_future = sec
            .saga_resume(
                saga_id,
                Arc::clone(&context),
                serde_json::to_value(&*dag).unwrap(),
                registry,
                events,
            )
            .await
            .expect("recovery must succeed for a stuck saga");
        sec.saga_start(saga_id).await.expect("failed to start recovered saga");
        let result = saga_future.await;
        let error =
            result.kind.expect_err("recovered saga should still be stuck");
        assert!(
            error.undo_failure.is_some(),
            "recovered saga should report that an undo action failed"
        );

        // The saga was already at rest, so recovery runs nothing.
        assert_eq!(context.get_count("do_node"), 0, "no action should re-run");
        assert_eq!(context.get_count("undo_node"), 0, "no undo should re-run");
    }

    #[tokio::test]
    async fn test_saga_inject_hook_action_ordering() {
        use std::sync::Mutex as StdMutex;

        let log = new_log();
        let sec = new_sec(&log);
        let trace: Arc<StdMutex<Vec<&'static str>>> =
            Arc::new(StdMutex::new(Vec::new()));

        #[derive(Debug)]
        struct TraceSaga;
        impl SagaType for TraceSaga {
            type ExecContextType = Arc<StdMutex<Vec<&'static str>>>;
        }

        let mut registry = ActionRegistry::<TraceSaga>::new();
        let a1 = crate::ActionFunc::new_action(
            "a1",
            |ctx: crate::ActionContext<TraceSaga>| async move {
                ctx.user_data().lock().unwrap().push("do_n1");
                Ok(1i32)
            },
            |ctx: crate::ActionContext<TraceSaga>| async move {
                ctx.user_data().lock().unwrap().push("undo_n1");
                Ok(())
            },
        );
        let a2 = crate::ActionFunc::new_action(
            "a2",
            |ctx: crate::ActionContext<TraceSaga>| async move {
                ctx.user_data().lock().unwrap().push("do_n2");
                Ok(2i32)
            },
            |ctx: crate::ActionContext<TraceSaga>| async move {
                ctx.user_data().lock().unwrap().push("undo_n2");
                Ok(())
            },
        );
        registry.register(Arc::clone(&a1));
        registry.register(Arc::clone(&a2));
        let registry = Arc::new(registry);

        let mut builder = crate::DagBuilder::new(crate::SagaName::new("hook"));
        builder.append(crate::Node::action("n1_out", "n1", a1.as_ref()));
        builder.append(crate::Node::action("n2_out", "n2", a2.as_ref()));
        let dag = Arc::new(SagaDag::new(
            builder.build().unwrap(),
            serde_json::json!({}),
        ));
        let n1 = dag.get_index("n1_out").unwrap();
        let n2 = dag.get_index("n2_out").unwrap();

        let saga_id = SagaId::new_v4();
        let saga_future = sec
            .saga_create(saga_id, Arc::new(Arc::clone(&trace)), dag, registry)
            .await
            .expect("failed to create saga");

        for (node, point, label) in [
            (n1, InjectedHookPoint::BeforeAction, "before_n1_first"),
            (n1, InjectedHookPoint::BeforeAction, "before_n1_second"),
            (n1, InjectedHookPoint::AfterAction, "after_n1"),
            (n2, InjectedHookPoint::BeforeAction, "before_n2"),
            (n2, InjectedHookPoint::AfterAction, "after_n2"),
        ] {
            let t = Arc::clone(&trace);
            sec.saga_inject_hook(saga_id, node, point, move || async move {
                t.lock().unwrap().push(label);
            })
            .await
            .expect("failed to inject hook");
        }

        sec.saga_start(saga_id).await.expect("failed to start saga");
        let result = saga_future.await;
        result.kind.expect("saga should succeed");

        assert_eq!(
            *trace.lock().unwrap(),
            vec![
                "before_n1_first",
                "before_n1_second",
                "do_n1",
                "after_n1",
                "before_n2",
                "do_n2",
                "after_n2",
            ]
        );
    }

    #[tokio::test]
    async fn test_saga_inject_hook_undo_ordering() {
        use std::sync::Mutex as StdMutex;

        let log = new_log();
        let sec = new_sec(&log);
        let trace: Arc<StdMutex<Vec<&'static str>>> =
            Arc::new(StdMutex::new(Vec::new()));

        #[derive(Debug)]
        struct TraceSaga;
        impl SagaType for TraceSaga {
            type ExecContextType = Arc<StdMutex<Vec<&'static str>>>;
        }

        let mut registry = ActionRegistry::<TraceSaga>::new();
        let a1 = crate::ActionFunc::new_action(
            "a1",
            |ctx: crate::ActionContext<TraceSaga>| async move {
                ctx.user_data().lock().unwrap().push("do_n1");
                Ok(1i32)
            },
            |ctx: crate::ActionContext<TraceSaga>| async move {
                ctx.user_data().lock().unwrap().push("undo_n1");
                Ok(())
            },
        );
        let a2 = crate::ActionFunc::new_action(
            "a2",
            |_ctx: crate::ActionContext<TraceSaga>| async move { Ok(2i32) },
            |_ctx: crate::ActionContext<TraceSaga>| async move { Ok(()) },
        );
        registry.register(Arc::clone(&a1));
        registry.register(Arc::clone(&a2));
        let registry = Arc::new(registry);

        let mut builder = crate::DagBuilder::new(crate::SagaName::new("hook"));
        builder.append(crate::Node::action("n1_out", "n1", a1.as_ref()));
        builder.append(crate::Node::action("n2_out", "n2", a2.as_ref()));
        let dag = Arc::new(SagaDag::new(
            builder.build().unwrap(),
            serde_json::json!({}),
        ));
        let n1 = dag.get_index("n1_out").unwrap();
        let n2 = dag.get_index("n2_out").unwrap();

        let saga_id = SagaId::new_v4();
        let saga_future = sec
            .saga_create(saga_id, Arc::new(Arc::clone(&trace)), dag, registry)
            .await
            .expect("failed to create saga");

        sec.saga_inject_error(saga_id, n2)
            .await
            .expect("failed to inject error");
        for (node, point, label) in [
            (n2, InjectedHookPoint::BeforeAction, "before_n2"),
            (n2, InjectedHookPoint::AfterAction, "after_n2"),
            (n1, InjectedHookPoint::BeforeUndo, "before_undo_n1"),
            (n1, InjectedHookPoint::AfterUndo, "after_undo_n1"),
        ] {
            let t = Arc::clone(&trace);
            sec.saga_inject_hook(saga_id, node, point, move || async move {
                t.lock().unwrap().push(label);
            })
            .await
            .expect("failed to inject hook");
        }

        sec.saga_start(saga_id).await.expect("failed to start saga");
        let result = saga_future.await;
        result.kind.expect_err("saga should fail at n2");

        assert_eq!(
            *trace.lock().unwrap(),
            vec![
                "do_n1",
                "before_n2",
                "after_n2",
                "before_undo_n1",
                "undo_n1",
                "after_undo_n1",
            ]
        );
    }

    #[tokio::test]
    async fn test_saga_inject_hook_interleave_concurrent_saga() {
        use std::sync::atomic::AtomicU32;
        use std::sync::atomic::Ordering;

        let log = new_log();
        let sec = new_sec(&log);
        let shared_state = Arc::new(AtomicU32::new(0));

        #[derive(Debug)]
        struct RaceSaga;
        impl SagaType for RaceSaga {
            type ExecContextType = AtomicU32;
        }

        let mut registry = ActionRegistry::<RaceSaga>::new();
        let step1 = crate::ActionFunc::new_action(
            "step1",
            |ctx: crate::ActionContext<RaceSaga>| async move {
                ctx.user_data().fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
            |_ctx: crate::ActionContext<RaceSaga>| async move { Ok(()) },
        );
        let step2 = crate::ActionFunc::new_action(
            "step2",
            |ctx: crate::ActionContext<RaceSaga>| async move {
                Ok(ctx.user_data().load(Ordering::SeqCst))
            },
            |_ctx: crate::ActionContext<RaceSaga>| async move { Ok(()) },
        );
        registry.register(Arc::clone(&step1));
        registry.register(Arc::clone(&step2));
        let registry = Arc::new(registry);

        let mut builder = crate::DagBuilder::new(crate::SagaName::new("race"));
        builder.append(crate::Node::action("s1", "step1", step1.as_ref()));
        builder.append(crate::Node::action("s2", "step2", step2.as_ref()));
        let dag = Arc::new(SagaDag::new(
            builder.build().unwrap(),
            serde_json::json!({}),
        ));
        let s2_node = dag.get_index("s2").unwrap();

        let saga1_id = SagaId::new_v4();
        let saga1_future = sec
            .saga_create(
                saga1_id,
                Arc::clone(&shared_state),
                Arc::clone(&dag),
                Arc::clone(&registry),
            )
            .await
            .expect("failed to create saga 1");

        let (reached_tx, reached_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        sec.saga_inject_hook(
            saga1_id,
            s2_node,
            InjectedHookPoint::BeforeAction,
            move || async move {
                reached_tx.send(()).expect("test waiting for hook");
                release_rx.await.expect("test releasing hook");
            },
        )
        .await
        .expect("failed to inject hook");

        sec.saga_start(saga1_id).await.expect("failed to start saga 1");
        reached_rx.await.expect("saga 1 should reach s2 hook");

        // While saga 1 is paused between s1 and s2, run a second competing saga
        // on the same SEC (verifying no live_state/SEC deadlock) and mutate the
        // shared state before releasing saga 1.
        let view = sec
            .saga_get(saga1_id)
            .await
            .expect("saga_get must not deadlock while hook is paused");
        assert!(matches!(view.state, SagaStateView::Running { .. }));

        let saga2_id = SagaId::new_v4();
        let saga2_future = sec
            .saga_create(saga2_id, Arc::clone(&shared_state), dag, registry)
            .await
            .expect("failed to create saga 2");
        sec.saga_start(saga2_id).await.expect("failed to start saga 2");
        let saga2_out = saga2_future
            .await
            .kind
            .expect("saga 2 should succeed")
            .saga_output::<u32>()
            .unwrap();
        assert_eq!(saga2_out, 2);

        // External mutation on top of saga 2 before saga 1 resumes step 2.
        shared_state.fetch_add(10, Ordering::SeqCst);
        release_tx.send(()).expect("release saga 1");

        let saga1_out = saga1_future
            .await
            .kind
            .expect("saga 1 should succeed")
            .saga_output::<u32>()
            .unwrap();
        assert_eq!(saga1_out, 12);
    }

    #[tokio::test]
    async fn test_saga_inject_hook_with_repeat() {
        use std::sync::atomic::AtomicU32;
        use std::sync::atomic::Ordering;

        let log = new_log();
        let sec = new_sec(&log);
        let (registry, dag) = make_test_saga();
        let saga_id = SagaId::new_v4();
        let context = Arc::new(TestContext::new());
        let saga_future = sec
            .saga_create(saga_id, Arc::clone(&context), dag, registry)
            .await
            .expect("failed to create saga");

        let before_count = Arc::new(AtomicU32::new(0));
        let after_count = Arc::new(AtomicU32::new(0));
        let bc = Arc::clone(&before_count);
        let ac = Arc::clone(&after_count);

        sec.saga_inject_repeat(
            saga_id,
            NodeIndex::new(0),
            RepeatInjected {
                action: NonZeroU32::new(3).unwrap(),
                undo: NonZeroU32::new(1).unwrap(),
            },
        )
        .await
        .expect("failed to inject repeat");
        sec.saga_inject_hook(
            saga_id,
            NodeIndex::new(0),
            InjectedHookPoint::BeforeAction,
            move || async move {
                bc.fetch_add(1, Ordering::SeqCst);
            },
        )
        .await
        .expect("failed to inject before hook");
        sec.saga_inject_hook(
            saga_id,
            NodeIndex::new(0),
            InjectedHookPoint::AfterAction,
            move || async move {
                ac.fetch_add(1, Ordering::SeqCst);
            },
        )
        .await
        .expect("failed to inject after hook");

        sec.saga_start(saga_id).await.expect("failed to start saga");
        saga_future.await.kind.expect("saga should succeed");

        assert_eq!(context.get_count("do_n1"), 3);
        assert_eq!(before_count.load(Ordering::SeqCst), 1);
        assert_eq!(after_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_saga_inject_hook_errors_on_missing_or_done_saga() {
        let log = new_log();
        let sec = new_sec(&log);

        let err = sec
            .saga_inject_hook(
                SagaId::new_v4(),
                NodeIndex::new(0),
                InjectedHookPoint::BeforeAction,
                || async {},
            )
            .await
            .expect_err("injecting hook on missing saga should fail");
        assert!(err.to_string().contains("no such saga"));

        let (registry, dag) = make_test_saga();
        let saga_id = SagaId::new_v4();
        let context = Arc::new(TestContext::new());
        let saga_future = sec
            .saga_create(saga_id, context, dag, registry)
            .await
            .expect("failed to create saga");
        sec.saga_start(saga_id).await.expect("failed to start saga");
        saga_future.await.kind.expect("saga should succeed");

        let err = sec
            .saga_inject_hook(
                saga_id,
                NodeIndex::new(0),
                InjectedHookPoint::BeforeAction,
                || async {},
            )
            .await
            .expect_err("injecting hook on finished saga should fail");
        assert!(err.to_string().contains("saga is not running"));
    }
}
