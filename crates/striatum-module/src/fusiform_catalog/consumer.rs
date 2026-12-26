use std::{collections::BTreeSet, path::Path, sync::Arc, time::Duration};

use serde::Serialize;
use serde_json::{json, Value};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use tokio::{io::AsyncWriteExt, net::TcpStream};

use super::{
    base_rates_after, decode, decode_plane_get, error, media_grades, CatalogSnapshot,
    FusiformCatalogError, PlaneReply, RETRY_INTERVAL,
};

const FUSIFORM_MODULE_ID: &str = "fusiform";
pub(super) const CATALOG_GET: &str = "catalog.get";
pub(super) const CATALOG_STATUS: &str = "catalog.status";
const MAX_CATALOG_RESTARTS: usize = 3;
const SETUP_TIMEOUT: Duration = Duration::from_secs(5);
const REPLY_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub(super) struct CatalogGetArguments {
    // No fact filter is sent: Fusiform then serves every fact family, which
    // routing needs, including the `model.` facts (`model.canonical_id`,
    // `model.status`) beside `rate.`, `limit.` and `capability.`. A filter that
    // listed only those three prefixes would silently drop identity and status.
    /// Fusiform serves only present models unless asked, and a model it has
    /// retired is then simply missing from the reply. A missing model updates
    /// nothing, so a fact row for it stayed present-and-routable after the
    /// upstream withdrew it: the whole kimi-for-coding provider went absent on
    /// 2026-09-18, and routing kept picking its models while Broca refused
    /// every run on them. Retired models are requested so their absence is written.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub(super) include_retired: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub(super) paged: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) page_token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) provider_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) auth_method: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(super) struct CatalogGetRequest {
    pub(super) name: &'static str,
    pub(super) arguments: CatalogGetArguments,
}

impl CatalogGetRequest {
    pub(super) fn all_with_retired() -> Self {
        Self {
            name: CATALOG_GET,
            arguments: CatalogGetArguments {
                include_retired: true,
                paged: true,
                ..Default::default()
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct CatalogStatusArguments {
    polls: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct CatalogStatusRequest {
    name: &'static str,
    arguments: CatalogStatusArguments,
}

#[derive(Debug, Clone)]
pub(super) struct CatalogStatusReply {
    pub(super) catalog_version: i64,
    /// Absent from a Model Catalog that predates trust records.
    pub(super) trust: Option<crate::catalog_trust::Trust>,
}

pub(super) fn decode_catalog_status(
    bytes: &[u8],
) -> Result<CatalogStatusReply, FusiformCatalogError> {
    decode::status(bytes)
}

/// Ask Model Catalog once for its trust record; `None` when its status has none.
pub(crate) async fn read_status_trust(
    connection_file_path: &Path,
) -> Result<Option<crate::catalog_trust::Trust>, FusiformCatalogError> {
    let mut client = FusiformCatalogConsumer::connect(connection_file_path).await?;
    let status = client.catalog_status().await?;
    // The answer is already complete; a failed goodbye doesn't change it.
    let _ = client.close().await;
    Ok(status.trust)
}

/// Short-lived Fusiform connection. Callers create one per bootstrap/poll cycle
/// and close it before sleeping, so the consumer never owns an idle socket.
pub struct FusiformCatalogConsumer {
    pub(super) credentials: Option<crate::broca_credentials::SharedBrocaCredentials>,
    pub(super) stream: TcpStream,
    pub(super) route_channel: u16,
    pub(super) route_epoch: u32,
    pub(super) next_corr: u64,
    /// Whether a background cycle reads through this connection, not a request.
    pub(super) background: bool,
}

impl FusiformCatalogConsumer {
    pub async fn connect(connection_file_path: &Path) -> Result<Self, FusiformCatalogError> {
        let connection = connection_file::read(connection_file_path)
            .map_err(|reason| error(format!("reading connection file: {reason}")))?;
        let endpoint = connection
            .endpoints
            .first()
            .ok_or_else(|| error("connection file has no endpoints"))?;
        let address = format!("{}:{}", endpoint.host, endpoint.port);
        let claim = crate::registration_session::mint_for_connection()
            .await
            .map_err(|reason| error(format!("mint Fusiform connection claim: {reason}")))?;
        let (stream, next_corr) = tokio::time::timeout(SETUP_TIMEOUT, async {
            let mut stream = TcpStream::connect(&address)
                .await
                .map_err(|reason| error(format!("connect {address}: {reason}")))?;
            authenticate_client(&mut stream, &connection, Duration::from_secs(2))
                .await
                .map_err(|reason| error(format!("authenticate: {reason}")))?;
            let next_corr = crate::registration_session::present_for_connection(&mut stream, claim)
                .await
                .map_err(|reason| error(format!("present Fusiform connection claim: {reason}")))?;
            Ok::<_, FusiformCatalogError>((stream, next_corr))
        })
        .await
        .map_err(|_| error("timed out setting up Fusiform connection"))??;
        let mut consumer = Self {
            credentials: None,
            stream,
            route_channel: 0,
            route_epoch: 0,
            next_corr,
            background: false,
        };
        (consumer.route_channel, consumer.route_epoch) = consumer.route_open().await?;
        Ok(consumer)
    }

    fn corr(&mut self) -> u64 {
        let corr = self.next_corr;
        self.next_corr = self.next_corr.wrapping_add(1).max(1);
        corr
    }

    /// Decode a reply off the async workers. A whole catalog allocates tens of
    /// megabytes, so a background cycle decodes on the thread for heavy jobs; a
    /// request must not wait for that thread.
    async fn decode<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> Result<T, FusiformCatalogError> + Send + 'static,
    ) -> Result<T, FusiformCatalogError> {
        super::finished(if self.background {
            crate::stage_timing::spawn_heavy_job(work).await
        } else {
            crate::stage_timing::spawn_job_blocking(work).await
        })
    }

    async fn note_refusal(&self, code: &str) {
        if let Some(credentials) = &self.credentials {
            crate::catalog_trust::note_refusal(credentials, code).await;
        }
    }

    async fn plan_prices(&mut self, trust_id: &str) -> Result<Value, FusiformCatalogError> {
        let body = serde_json::to_vec(&json!({"name":"plan.prices", "arguments":{}}))
            .map_err(FusiformCatalogError::Json)?;
        let prices: Value = decode::tool_reply(&self.call(body).await?)?;
        if !prices["prices"].is_array() {
            return Err(error("Fusiform plan prices reply has no prices"));
        }
        if crate::catalog_trust::reply_id(&prices) != Some(trust_id) {
            return Err(super::mixed_trust());
        }
        Ok(prices)
    }

    async fn route_open(&mut self) -> Result<(u16, u32), FusiformCatalogError> {
        let corr = self.corr();
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            corr,
            serde_json::to_vec(&json!({
                "op": "route.open",
                // Fusiform serves catalog.* on its TOOL surface (fusiform-module lib.rs
                // `provides: ToolProvider`); a management_surface bind answers
                // target_unavailable and the consumer sits at never-reached forever.
                "target": { "kind": "tool_provider", "module_id": FUSIFORM_MODULE_ID },
                "identity": {
                    "harness": "striatum",
                    "session": "fusiform-catalog-consumer",
                },
                "config": [],
            }))
            .map_err(FusiformCatalogError::Json)?,
        )
        .map_err(|reason| error(reason.to_string()))?;
        write_frame(&mut self.stream, &frame)
            .await
            .map_err(|reason| error(reason.to_string()))?;
        let reply = self.read_reply(0, 0, corr).await?;
        if reply.header.ty == FrameType::Error {
            return Err(error(format!(
                "route.open(fusiform) failed: {}",
                String::from_utf8_lossy(&reply.body)
            )));
        }
        let value: Value =
            serde_json::from_slice(&reply.body).map_err(FusiformCatalogError::Json)?;
        let channel = value["route_channel"]
            .as_u64()
            .and_then(|value| u16::try_from(value).ok())
            .ok_or_else(|| error("route.open returned no valid route_channel"))?;
        let epoch = value["route_epoch"]
            .as_u64()
            .and_then(|value| u32::try_from(value).ok())
            .ok_or_else(|| error("route.open returned no valid route_epoch"))?;
        Ok((channel, epoch))
    }

    async fn call_frame(&mut self, body: Vec<u8>) -> Result<Frame, FusiformCatalogError> {
        #[cfg(test)]
        media_grades::count_call();
        let corr = self.corr();
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            self.route_channel,
            self.route_epoch,
            corr,
            body,
        )
        .map_err(|reason| error(reason.to_string()))?;
        write_frame(&mut self.stream, &frame)
            .await
            .map_err(|reason| error(reason.to_string()))?;
        let reply = self
            .read_reply(self.route_channel, self.route_epoch, corr)
            .await?;
        Ok(reply)
    }

    pub(super) async fn call(&mut self, body: Vec<u8>) -> Result<Vec<u8>, FusiformCatalogError> {
        let reply = self.call_frame(body).await?;
        if let Some((code, message)) =
            decode::refusal(&reply.body, reply.header.ty == FrameType::Error)
        {
            self.note_refusal(&code).await;
            return Err(FusiformCatalogError::Refused { code, message });
        }
        if reply.header.ty == FrameType::Error {
            return Err(error(String::from_utf8_lossy(&reply.body).to_string()));
        }
        Ok(reply.body)
    }

    pub(super) async fn close(&mut self) -> Result<(), FusiformCatalogError> {
        let frame = Frame::build(
            FrameType::Goodbye,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            0,
            Vec::new(),
        )
        .map_err(|reason| error(reason.to_string()))?;
        write_frame(&mut self.stream, &frame)
            .await
            .map_err(|reason| error(format!("sending Fusiform goodbye: {reason}")))?;
        self.stream
            .shutdown()
            .await
            .map_err(|reason| error(format!("closing Fusiform connection: {reason}")))
    }

    async fn read_reply(
        &mut self,
        channel: u16,
        epoch: u32,
        corr: u64,
    ) -> Result<Frame, FusiformCatalogError> {
        tokio::time::timeout(REPLY_TIMEOUT, async {
            loop {
                let frame = read_frame(&mut self.stream)
                    .await
                    .map_err(|reason| error(reason.to_string()))?
                    .ok_or_else(|| error("Fusiform connection closed before reply"))?;
                if frame.header.channel == channel
                    && frame.header.epoch == epoch
                    && frame.header.corr == corr
                    && matches!(frame.header.ty, FrameType::Response | FrameType::Error)
                {
                    return Ok(frame);
                }
            }
        })
        .await
        .map_err(|_| error("timed out waiting for Fusiform reply"))?
    }
}

enum PagedRead {
    Whole(Arc<CatalogSnapshot>),
    More(Box<decode::CatalogPage>, String),
    MixedTrust,
}

/// Decode one page of a whole-catalog read and add it to the pages before it.
fn add_page(
    before: Option<decode::CatalogPage>,
    reply: Vec<u8>,
) -> Result<PagedRead, FusiformCatalogError> {
    let page = decode::CatalogPage::read(&reply, true)?;
    drop(reply);
    let next = page.next_page_token.clone();
    let pages = match before {
        Some(before) if before.trust_id != page.trust_id => return Ok(PagedRead::MixedTrust),
        Some(mut before) => {
            before.append(page)?;
            before
        }
        None => page,
    };
    match next {
        Some(token) => Ok(PagedRead::More(Box::new(pages), token)),
        None => Ok(PagedRead::Whole(pages.finish())),
    }
}

pub(super) trait CatalogWire {
    fn credentials(&self) -> Option<crate::broca_credentials::SharedBrocaCredentials> {
        None
    }
    async fn catalog_get(&mut self) -> Result<Arc<CatalogSnapshot>, FusiformCatalogError>;
    async fn catalog_status(&mut self) -> Result<CatalogStatusReply, FusiformCatalogError>;
    async fn local_grades(&mut self) -> Result<media_grades::LocalGrades, FusiformCatalogError> {
        Ok(Default::default())
    }
    async fn close(&mut self) -> Result<(), FusiformCatalogError>;
    async fn refresh_planes(
        &mut self,
        _snapshot: Option<&CatalogSnapshot>,
    ) -> Result<(), FusiformCatalogError> {
        Ok(())
    }
}

impl CatalogWire for FusiformCatalogConsumer {
    async fn local_grades(&mut self) -> Result<media_grades::LocalGrades, FusiformCatalogError> {
        self.read_local_grades().await
    }
    fn credentials(&self) -> Option<crate::broca_credentials::SharedBrocaCredentials> {
        self.credentials.clone()
    }
    async fn refresh_planes(
        &mut self,
        snapshot: Option<&CatalogSnapshot>,
    ) -> Result<(), FusiformCatalogError> {
        let Some(credentials) = self.credentials.clone() else {
            return Ok(());
        };
        let (keys, mut cache, trust, trust_id, held_prices) = {
            let guard = credentials
                .lock()
                .map_err(|_| error("credential cache lock poisoned"))?;
            let keys = match snapshot.or(guard.catalog_snapshot.as_deref()) {
                Some(snapshot) => guard.plane_keys_for_catalog(snapshot),
                None => guard.plane_keys(),
            };
            let trust_id = snapshot
                .or(guard.catalog_snapshot.as_deref())
                .and_then(CatalogSnapshot::trust_id)
                .map(str::to_owned);
            (
                keys,
                guard.billing_catalog.clone(),
                std::sync::Arc::clone(&guard.catalog_trust),
                trust_id,
                crate::catalog_trust::reply_id(&guard.plan_prices).map(str::to_owned),
            )
        };
        let mut version_changed = false;
        if let Some(snapshot) = snapshot {
            version_changed = cache.version != Some(snapshot.cursor.catalog_version)
                || cache.trust_id != trust_id;
            let (previous, next) = (cache.trust_id.clone(), trust_id.clone());
            if cache.is_loaded()
                && trust
                    .blocking(move |trust| trust.changed(previous.as_deref(), next.as_deref()))
                    .await
            {
                // Everything below keeps older pages and rates when a new read
                // fails. None of that may outlive the catalog it came from.
                cache = Default::default();
            }
            cache.trust_id.clone_from(&trust_id);
            cache.version = Some(snapshot.cursor.catalog_version);
            cache.base = base_rates_after(std::mem::take(&mut cache.base), snapshot);
            // The whole-catalog read speaks for every provider's schedules;
            // the plane pages fetched below then refresh their own provider's.
            cache.replace_time_windows(snapshot);
        }
        cache.pages.retain(|key, _| keys.contains(key));
        cache.retry_at.retain(|key, _| keys.contains(key));
        for key in keys {
            if !version_changed
                && cache.pages.contains_key(&key)
                && cache
                    .retry_at
                    .get(&key)
                    .is_none_or(|due| *due > tokio::time::Instant::now())
            {
                continue;
            }
            let (provider_id, auth_method) = &key;
            let body = serde_json::to_vec(&CatalogGetRequest {
                name: CATALOG_GET,
                arguments: CatalogGetArguments {
                    include_retired: true,
                    provider_id: Some(provider_id.clone()),
                    auth_method: Some(auth_method.clone()),
                    ..Default::default()
                },
            })
            .map_err(FusiformCatalogError::Json)?;
            // no_coverage is a valid answer for an undeclared billing plane,
            // not a failed ordinary catalog poll. Decode both response and error
            // frames as plane replies so either can carry a refusal.
            let frame = self.call_frame(body).await?;
            let page = self.decode(move || decode_plane_get(&frame.body)).await?;
            if let PlaneReply::Refused { code, message } = &page {
                if code == super::WITHDRAWN {
                    self.note_refusal(code).await;
                    return Err(FusiformCatalogError::Refused {
                        code: code.clone(),
                        message: message.clone(),
                    });
                }
            }
            if let PlaneReply::Served(page) = &page {
                if page.trust_id != trust_id {
                    return Err(super::mixed_trust());
                }
                if &page.plane.provider_id != provider_id || &page.plane.auth_method != auth_method
                {
                    return Err(error("Fusiform replied on a different billing plane"));
                }
            }
            if matches!(&page, PlaneReply::Refused { code, .. } if code != "no_coverage") {
                // Keep a usable plane during a failed refresh, but retry even if
                // the catalog version never changes again.
                cache
                    .retry_at
                    .insert(key.clone(), tokio::time::Instant::now() + RETRY_INTERVAL);
                if matches!(cache.pages.get(&key), Some(PlaneReply::Served(_))) {
                    continue;
                }
            } else {
                cache.retry_at.remove(&key);
            }
            if let PlaneReply::Served(page) = &page {
                cache.replace_provider_time_windows(provider_id, page);
            }
            cache.pages.insert(key, page);
        }
        // Plan prices are normally read by their own job. After a change of
        // catalog, requests stay refused until every part comes from the new
        // one, so read them here instead of waiting for that job.
        let prices = match &trust_id {
            Some(id) if snapshot.is_some() && held_prices.as_ref() != Some(id) => {
                Some(self.plan_prices(id).await?)
            }
            _ => None,
        };
        trust
            .blocking(move |trust| super::confirm(trust, trust_id.as_deref()))
            .await?;
        let new_prices = prices.is_some();
        {
            let mut guard = credentials
                .lock()
                .map_err(|_| error("credential cache lock poisoned"))?;
            if let Some(prices) = prices {
                guard.publish_plan_prices(&prices);
            }
            guard.publish_billing_catalog(cache);
        }
        if new_prices {
            crate::subscription_economics::adopt_plan_prices(&credentials).await;
        }
        Ok(())
    }

    async fn catalog_get(&mut self) -> Result<Arc<CatalogSnapshot>, FusiformCatalogError> {
        for restart in 0..=MAX_CATALOG_RESTARTS {
            let mut request = CatalogGetRequest::all_with_retired();
            let mut whole: Option<decode::CatalogPage> = None;
            let mut tokens = BTreeSet::new();
            loop {
                let body = serde_json::to_vec(&request).map_err(FusiformCatalogError::Json)?;
                let reply = match self.call(body).await {
                    Err(FusiformCatalogError::Refused { code, .. })
                        if code == "catalog_changed" && request.arguments.page_token.is_some() =>
                    {
                        if restart == MAX_CATALOG_RESTARTS {
                            return Err(FusiformCatalogError::Refused {
                                code,
                                message: format!(
                                    "whole-catalog read exhausted {MAX_CATALOG_RESTARTS} restarts"
                                ),
                            });
                        }
                        // catalog_changed invalidates this continuation token.
                        // Discard the partial read and start from page one rather
                        // than retrying the obsolete token or publishing its pages.
                        break;
                    }
                    other => other?,
                };
                let before = whole.take();
                let read = self.decode(move || add_page(before, reply)).await?;
                let token = match read {
                    PagedRead::Whole(snapshot) => return Ok(snapshot),
                    PagedRead::More(pages, token) => {
                        whole = Some(*pages);
                        token
                    }
                    PagedRead::MixedTrust if restart == MAX_CATALOG_RESTARTS => {
                        return Err(super::mixed_trust());
                    }
                    // The catalog's trust changed between pages. Pages from
                    // both sides must not be combined, so read them all again.
                    PagedRead::MixedTrust => break,
                };
                if !tokens.insert(token.clone()) {
                    return Err(error("Fusiform catalog repeated a page token"));
                }
                request.arguments.page_token = Some(token);
            }
        }
        unreachable!("each exhausted catalog restart returns an error")
    }

    async fn catalog_status(&mut self) -> Result<CatalogStatusReply, FusiformCatalogError> {
        let body = serde_json::to_vec(&CatalogStatusRequest {
            name: CATALOG_STATUS,
            arguments: CatalogStatusArguments { polls: 1 },
        })
        .map_err(FusiformCatalogError::Json)?;
        let reply = self.call(body).await?;
        decode_catalog_status(&reply)
    }

    async fn close(&mut self) -> Result<(), FusiformCatalogError> {
        FusiformCatalogConsumer::close(self).await
    }
}
