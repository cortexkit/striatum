use rusqlite::{types::Type, Connection};
use striatum_core::model_identity::legacy_variant_after_capacity;
use striatum_core::{CapacityId, RouteId};

/// Route and failure keys share two disjoint domains. Other block kinds use
/// their own key formats, even if they happen to have the same JSON shape.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RouteIdentity<S = String> {
    Typed(RouteId<S>),
    Spelling(S),
}

impl<S: AsRef<str>> RouteIdentity<S> {
    pub(crate) fn key(&self) -> String {
        match self {
            Self::Typed(id) => serde_json::json!([
                id.capacity().provider(),
                id.capacity().model(),
                id.variant()
            ]),
            Self::Spelling(spelling) => serde_json::json!([spelling.as_ref()]),
        }
        .to_string()
    }

    pub(crate) fn route_key(&self) -> String {
        match self {
            Self::Typed(id) => id.legacy_route_key(),
            Self::Spelling(spelling) => spelling.as_ref().to_owned(),
        }
    }

    pub(crate) fn boundary_key(&self) -> String {
        RouteIdentity::Spelling(self.route_key()).key()
    }

    pub(crate) fn provider(&self) -> Option<&str> {
        match self {
            Self::Typed(id) => Some(id.capacity().provider()),
            Self::Spelling(spelling) => spelling
                .as_ref()
                .split_once('/')
                .map(|(provider, _)| provider)
                .filter(|provider| !provider.is_empty()),
        }
    }

    pub(crate) fn typed(&self) -> Option<RouteId<&str>> {
        match self {
            Self::Typed(id) => Some(id.as_view()),
            Self::Spelling(_) => None,
        }
    }
}

impl<'a> RouteIdentity<&'a str> {
    pub(crate) fn from_pair(route: &'a str, capacity: &'a str) -> Self {
        CapacityId::from_legacy_key(capacity)
            .and_then(|id| Self::with_capacity(route, id))
            .unwrap_or(Self::Spelling(route))
    }

    pub(crate) fn with_capacity(route: &'a str, capacity: CapacityId<&'a str>) -> Option<Self> {
        let variant = legacy_variant_after_capacity(route, &capacity.legacy_capacity_key())?;
        let id = RouteId::with_capacity(capacity, variant);
        valid_route(id).then_some(Self::Typed(id))
    }

    pub(crate) fn to_owned_identity(self) -> RouteIdentity {
        match self {
            Self::Typed(id) => RouteIdentity::Typed(id.to_owned_id()),
            Self::Spelling(spelling) => RouteIdentity::Spelling(spelling.to_owned()),
        }
    }
}

fn valid_route(id: RouteId<&str>) -> bool {
    let capacity = id.capacity();
    !capacity.provider().is_empty()
        && !capacity.provider().contains('/')
        && !capacity.model().is_empty()
        && id.variant().is_none_or(|variant| !variant.is_empty())
}

impl RouteIdentity {
    /// A report can heal an exact route only when the ledger's complete
    /// selection agrees with the serving capacity proved by the report.
    pub(crate) fn selected_for_capacity(
        spelling: Option<String>,
        provider: Option<String>,
        model: Option<String>,
        serving: CapacityId<&str>,
    ) -> Option<RouteId> {
        let capacity = CapacityId::from_parts(provider.as_deref()?, model.as_deref()?);
        if capacity != serving {
            return None;
        }
        RouteIdentity::with_capacity(spelling.as_deref()?, capacity)?
            .typed()
            .map(|route| route.to_owned_id())
    }

    pub(crate) fn for_decision(
        conn: &Connection,
        route: &str,
        provider: Option<&str>,
        model: Option<&str>,
    ) -> rusqlite::Result<Self> {
        match (provider, model) {
            (None, None) => Self::for_text(conn, route),
            (Some(provider), Some(model)) => Ok(RouteIdentity::with_capacity(
                route,
                CapacityId::from_parts(provider, model),
            )
            .unwrap_or(RouteIdentity::Spelling(route))
            .to_owned_identity()),
            _ => Ok(Self::Spelling(route.to_owned())),
        }
    }

    pub(crate) fn decode(key: &str) -> rusqlite::Result<Self> {
        #[derive(serde::Deserialize)]
        #[serde(untagged)]
        enum Key {
            Spelling((String,)),
            Typed((String, String, Option<String>)),
        }

        let invalid = |error: Box<dyn std::error::Error + Send + Sync>| {
            rusqlite::Error::FromSqlConversionFailure(0, Type::Text, error)
        };
        let decoded = serde_json::from_str::<Key>(key).map_err(|error| invalid(Box::new(error)))?;
        match decoded {
            Key::Spelling((spelling,)) => Ok(Self::Spelling(spelling)),
            Key::Typed((provider, model, variant)) => {
                let id = RouteId::from_parts(provider, model, variant);
                if valid_route(id.as_view()) {
                    Ok(Self::Typed(id))
                } else {
                    Err(invalid("invalid typed route identity".into()))
                }
            }
        }
    }

    /// Old untyped inputs use saved model facts, then the legacy first-model-segment
    /// split. Neither can choose a sibling if we already have evidence for a
    /// different typed interpretation of the same spelling.
    pub(crate) fn for_text(conn: &Connection, route: &str) -> rusqlite::Result<Self> {
        use rusqlite::OptionalExtension;
        let saved: Option<RouteId> = conn
            .query_row(
                "SELECT provider_id,model_id,variant FROM model_facts WHERE route_key=?1",
                [route],
                |row| Ok(RouteId::from_parts(row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let candidate = match saved {
            Some(id) => Self::Typed(id),
            None => {
                let capacity = route.splitn(3, '/').take(2).collect::<Vec<_>>().join("/");
                RouteIdentity::from_pair(route, &capacity).to_owned_identity()
            }
        };
        if let Some(id) = candidate.typed() {
            let different: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM model_route_state
                  WHERE route_key=?1 AND spelling_only=0 AND identity_key!=?2)",
                rusqlite::params![route, candidate.key()],
                |row| row.get(0),
            )?;
            if !different && !ledger_disagrees(conn, route, id.capacity())? {
                return Ok(candidate);
            }
        }
        Ok(Self::Spelling(route.to_owned()))
    }
}

// Only an old report with no capacity and more than one slash needs this
// check. A previous decision can remain after its catalog entry and last
// restriction are gone. Filter by route spelling in the decision index before
// reading the full rows. Ordinary reports supply the capacity and skip this.
fn ledger_disagrees(
    conn: &Connection,
    route: &str,
    candidate: &CapacityId<&str>,
) -> rusqlite::Result<bool> {
    if !route
        .split_once('/')
        .is_some_and(|(_, rest)| rest.contains('/'))
    {
        return Ok(false);
    }
    let mut statement = conn.prepare_cached(
        "SELECT selected_provider_id,selected_model_id FROM model_route_decisions
         INDEXED BY model_route_decisions_created_at_idx
         WHERE selected_route_key=?1 AND selected_provider_id IS NOT NULL AND selected_model_id IS NOT NULL
         AND (selected_provider_id<>?2 OR selected_model_id<>?3)",
    )?;
    let mut rows = statement.query(rusqlite::params![
        route,
        candidate.provider(),
        candidate.model()
    ])?;
    while let Some(row) = rows.next()? {
        let provider: String = row.get(0)?;
        let model: String = row.get(1)?;
        if RouteIdentity::with_capacity(
            route,
            CapacityId::from_parts(provider.as_str(), model.as_str()),
        )
        .is_some()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn install_migration_function(conn: &Connection) -> rusqlite::Result<()> {
    conn.create_scalar_function(
        "route_migration_spelling",
        1,
        rusqlite::functions::FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| match RouteIdentity::decode(&ctx.get::<String>(0)?)? {
            RouteIdentity::Spelling(spelling) => Ok(spelling),
            RouteIdentity::Typed(_) => Err(rusqlite::Error::UserFunctionError(
                "version 116 route origin must be a one-string JSON array".into(),
            )),
        },
    )
}

#[cfg(test)]
#[path = "route_identity_tests.rs"]
mod tests;
