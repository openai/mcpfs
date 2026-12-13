use std::io;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use rmcp::model::{ClientJsonRpcMessage, ServerJsonRpcMessage};
use rmcp::service::{RoleClient, ServiceRole};
use rmcp::transport::{Transport, async_rw::AsyncRwTransport};
use serde_json::Value;
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

use crate::catalog_result::CatalogRequests;

/// Use the SDK's bounded newline transport with a raw result type so request
/// correlation can select the decoder before the SDK interprets the response.
#[derive(Clone, Copy, Debug)]
struct RawClient;

impl ServiceRole for RawClient {
    type Req = <RoleClient as ServiceRole>::Req;
    type Resp = <RoleClient as ServiceRole>::Resp;
    type Not = <RoleClient as ServiceRole>::Not;
    type PeerReq = <RoleClient as ServiceRole>::PeerReq;
    type PeerResp = Value;
    type PeerNot = <RoleClient as ServiceRole>::PeerNot;
    type InitializeError = <RoleClient as ServiceRole>::InitializeError;
    type Info = <RoleClient as ServiceRole>::Info;
    type PeerInfo = <RoleClient as ServiceRole>::PeerInfo;
    const IS_CLIENT: bool = true;
}

pub(crate) struct StdioTransport {
    child: Child,
    transport: AsyncRwTransport<RawClient, ChildStdout, ChildStdin>,
    catalog: Arc<CatalogRequests>,
}

impl StdioTransport {
    pub(crate) fn spawn(mut command: Command) -> io::Result<Self> {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let stdout = child.stdout.take().expect("piped child stdout");
        let stdin = child.stdin.take().expect("piped child stdin");
        Ok(Self {
            child,
            transport: AsyncRwTransport::new(stdout, stdin),
            catalog: Arc::default(),
        })
    }
}

impl Transport<RoleClient> for StdioTransport {
    type Error = io::Error;

    fn send(
        &mut self,
        message: ClientJsonRpcMessage,
    ) -> impl Future<Output = io::Result<()>> + Send + 'static {
        let mut pending = self.catalog.track(&message);
        let send = self.transport.send(message);
        async move {
            let result = send.await;
            if result.is_ok()
                && let Some(guard) = pending.as_mut()
            {
                guard.disarm();
            }
            result
        }
    }

    async fn receive(&mut self) -> Option<ServerJsonRpcMessage> {
        while let Some(message) = self.transport.receive().await {
            match self.catalog.decode(message) {
                Ok(message) => return Some(message),
                Err(error) => {
                    eprintln!("mcpfs: decoding stdio response: {error}");
                }
            }
        }
        None
    }

    async fn close(&mut self) -> io::Result<()> {
        self.transport.close().await?;
        match tokio::time::timeout(Duration::from_secs(3), self.child.wait()).await {
            Ok(status) => status.map(|_| ()),
            Err(_) => self.child.kill().await,
        }
    }
}

#[cfg(test)]
mod tests {
    use rmcp::model::{ClientRequest, CustomRequest, RequestId};

    use super::*;
    use crate::catalog_result::LIST_SKILLS;

    #[tokio::test]
    async fn failed_send_cancels_pending_catalog_request() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut cmd = Command::new("python3");
        cmd.arg(root.join("../tests/mcp_server.py")).arg("--modern");
        let mut transport = StdioTransport::spawn(cmd).unwrap();
        transport.close().await.unwrap();
        let message = ClientJsonRpcMessage::request(
            ClientRequest::CustomRequest(CustomRequest::new(LIST_SKILLS, None)),
            RequestId::Number(1),
        );
        assert!(transport.send(message).await.is_err());
        assert!(!transport.catalog.pending());
    }
}
