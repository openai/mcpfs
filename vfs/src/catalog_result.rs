use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use rmcp::model::{
    ClientJsonRpcMessage, ClientNotification, JsonRpcMessage, RequestId, ServerJsonRpcMessage,
    ServerNotification, ServerRequest,
};
use serde_json::Value;

pub(crate) const LIST_SKILLS: &str = "skills/list";
pub(crate) const READ_DIRECTORY: &str = "resources/directory/read";
pub(crate) const RAW_CATALOG: &str = "mcpfs.catalog-result";

pub(crate) type RawMessage = JsonRpcMessage<ServerRequest, Value, ServerNotification>;

fn ids_match(expected: &RequestId, actual: &RequestId) -> bool {
    expected == actual
        || matches!(
            actual,
            RequestId::String(actual)
                if actual.parse().is_ok_and(|n| RequestId::Number(n) == *expected)
        )
}

#[must_use = "disarm or drop to cancel the tracked catalog request"]
pub(crate) struct PendingCatalogRequest {
    catalog: Arc<CatalogRequests>,
    id: Option<RequestId>,
}

impl PendingCatalogRequest {
    pub(crate) fn disarm(&mut self) {
        self.id = None;
    }

    pub(crate) fn disarm_if_matches<R, Res, N>(&mut self, message: &JsonRpcMessage<R, Res, N>) {
        let Some(expected) = &self.id else {
            return;
        };
        let actual = match message {
            JsonRpcMessage::Response(response) => Some(&response.id),
            JsonRpcMessage::Error(error) => error.id.as_ref(),
            _ => None,
        };
        if actual.is_some_and(|actual| ids_match(expected, actual)) {
            self.id = None;
        }
    }
}

impl Drop for PendingCatalogRequest {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            self.catalog.cancel(&id);
        }
    }
}

/// The SDK decodes results without the request method. Its untagged variants can
/// accept an extension reply and silently discard fields before discovery sees it.
#[derive(Default)]
pub(crate) struct CatalogRequests(Mutex<HashSet<RequestId>>);

impl CatalogRequests {
    pub(crate) fn track(
        self: &Arc<Self>,
        message: &ClientJsonRpcMessage,
    ) -> Option<PendingCatalogRequest> {
        match message {
            ClientJsonRpcMessage::Request(request)
                if matches!(request.request.method(), LIST_SKILLS | READ_DIRECTORY) =>
            {
                self.0.lock().unwrap().insert(request.id.clone());
                Some(PendingCatalogRequest {
                    catalog: Arc::clone(self),
                    id: Some(request.id.clone()),
                })
            }
            ClientJsonRpcMessage::Notification(notification)
                if let ClientNotification::CancelledNotification(cancel) =
                    &notification.notification
                    && let Some(id) = &cancel.params.request_id =>
            {
                self.cancel(id);
                None
            }
            _ => None,
        }
    }

    pub(crate) fn cancel(&self, id: &RequestId) {
        self.0.lock().unwrap().remove(id);
    }

    pub(crate) fn pending(&self) -> bool {
        !self.0.lock().unwrap().is_empty()
    }

    fn take(&self, id: &RequestId) -> bool {
        let mut pending = self.0.lock().unwrap();
        // Match rmcp's compatibility with servers that echo numeric IDs as strings.
        pending.remove(id)
            || matches!(id, RequestId::String(id) if id.parse().is_ok_and(|id| pending.remove(&RequestId::Number(id))))
    }

    pub(crate) fn preserve(&self, message: &mut RawMessage) -> bool {
        match message {
            JsonRpcMessage::Response(response) if self.take(&response.id) => {
                // An object with only this key selects the SDK's CustomResult
                // variant, including when the SDK reads the SSE message.
                let fields = [(RAW_CATALOG.to_owned(), response.result.take())];
                response.result = Value::Object(fields.into_iter().collect());
                true
            }
            JsonRpcMessage::Error(error) => {
                if let Some(id) = &error.id {
                    self.take(id);
                }
                false
            }
            _ => false,
        }
    }

    pub(crate) fn decode(
        &self,
        mut message: RawMessage,
    ) -> serde_json::Result<ServerJsonRpcMessage> {
        self.preserve(&mut message);
        Ok(match message {
            JsonRpcMessage::Response(response) => {
                JsonRpcMessage::response(serde_json::from_value(response.result)?, response.id)
            }
            JsonRpcMessage::Request(request) => JsonRpcMessage::Request(request),
            JsonRpcMessage::Notification(notification) => {
                JsonRpcMessage::Notification(notification)
            }
            JsonRpcMessage::Error(error) => JsonRpcMessage::Error(error),
        })
    }
}
