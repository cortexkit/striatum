//! Ordered selection within one verified app profile. The caller supplies only
//! that profile's inventory, chat binding and approved orders.

use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroU64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ModelChoice<'a> {
    pub provider: &'a str,
    pub model: &'a str,
    pub effort: Option<&'a str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChoiceIdentity<'a> {
    pub model: ModelChoice<'a>,
    pub sign_in: &'a str,
}

#[derive(Clone, Copy, Debug)]
pub struct InventoryEntry<'a> {
    pub provider: &'a str,
    pub model: &'a str,
    pub sign_in: &'a str,
    pub supported_efforts: &'a [&'a str],
    pub context_limit: Option<u64>,
    pub output_limit: Option<u64>,
}

#[derive(Clone, Copy, Debug)]
pub enum SummaryChoice<'a> {
    Model(ModelChoice<'a>),
    ChatModel,
}

/// A present order is complete, including an empty order. Only an absent order
/// can inherit another consumer's order or use unconfigured behavior.
#[derive(Debug, Default)]
pub struct ApprovedOrders<'a> {
    pub summary: Option<&'a [SummaryChoice<'a>]>,
    pub dream: Option<&'a [ModelChoice<'a>]>,
    pub nightly_tasks: BTreeMap<&'a str, &'a [ModelChoice<'a>]>,
}

#[derive(Clone, Copy, Debug)]
pub enum Consumer<'a> {
    Summary,
    Nightly { task: &'a str },
}

#[derive(Debug)]
pub struct ChooseInput<'a> {
    pub inventory: &'a [InventoryEntry<'a>],
    pub complete: bool,
    pub chat: Option<ChoiceIdentity<'a>>,
    pub tried: &'a [ChoiceIdentity<'a>],
    pub consumer: Consumer<'a>,
    pub profile: &'a ApprovedOrders<'a>,
    pub project: Option<&'a ApprovedOrders<'a>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChoiceSource {
    Configured,
    Chat,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Selection<'a> {
    pub identity: ChoiceIdentity<'a>,
    pub context_limit: NonZeroU64,
    pub output_limit: NonZeroU64,
    pub source: ChoiceSource,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoChoice {
    Incomplete,
    CostUnknown,
    NotRunnable,
    TriedOut,
}

pub fn choose<'a>(input: ChooseInput<'a>) -> Result<Selection<'a>, NoChoice> {
    let inventory = Inventory::new(&input)?;
    match input.consumer {
        Consumer::Summary => {
            let order = input
                .project
                .and_then(|project| project.summary)
                .or(input.profile.summary);
            // An empty override removes the inherited models. Apply the default
            // only after resolving the order, never by falling through to it.
            match order.filter(|order| !order.is_empty()) {
                Some(order) => inventory.choose_order(order.iter().copied()),
                None => inventory.choose_chat(ChoiceSource::Chat),
            }
        }
        Consumer::Nightly { task } => {
            let order = input
                .project
                .and_then(|project| project.nightly_tasks.get(task).copied())
                .or_else(|| input.profile.nightly_tasks.get(task).copied())
                .or_else(|| input.project.and_then(|project| project.dream))
                .or(input.profile.dream);
            match order.filter(|order| !order.is_empty()) {
                Some(order) => {
                    inventory.choose_order(order.iter().copied().map(SummaryChoice::Model))
                }
                // The app reports what can run, not whether it incurs extra cost.
                None => Err(NoChoice::CostUnknown),
            }
        }
    }
}

struct Inventory<'a> {
    entries: HashMap<(&'a str, &'a str), &'a InventoryEntry<'a>>,
    sign_ins: HashMap<&'a str, &'a str>,
    complete: bool,
    chat: Option<ChoiceIdentity<'a>>,
    tried: &'a [ChoiceIdentity<'a>],
}

impl<'a> Inventory<'a> {
    fn new(input: &ChooseInput<'a>) -> Result<Self, NoChoice> {
        let mut entries = HashMap::with_capacity(input.inventory.len());
        let mut sign_ins = HashMap::new();
        for entry in input.inventory {
            let sign_in = sign_ins.entry(entry.provider).or_insert(entry.sign_in);
            // The app reports only its active sign-in for each provider. Conflicting
            // bindings cannot be resolved by picking one of the inventory rows.
            if *sign_in != entry.sign_in
                || entries
                    .insert((entry.provider, entry.model), entry)
                    .is_some()
            {
                return Err(NoChoice::NotRunnable);
            }
        }
        Ok(Self {
            entries,
            sign_ins,
            complete: input.complete,
            chat: input.chat,
            tried: input.tried,
        })
    }

    fn choose_order(
        &self,
        order: impl IntoIterator<Item = SummaryChoice<'a>>,
    ) -> Result<Selection<'a>, NoChoice> {
        let mut reason = NoChoice::NotRunnable;
        for choice in order {
            let result = match choice {
                SummaryChoice::Model(model) => self.choose_named(model),
                SummaryChoice::ChatModel => self.choose_chat(ChoiceSource::Configured),
            };
            match result {
                Err(NoChoice::NotRunnable) => continue,
                Err(NoChoice::TriedOut) => reason = NoChoice::TriedOut,
                // A missing earlier choice may still load; don't jump ahead in the order.
                result => return result,
            }
        }
        Err(reason)
    }

    fn choose_named(&self, model: ModelChoice<'a>) -> Result<Selection<'a>, NoChoice> {
        let sign_in = self
            .chat
            .filter(|chat| chat.model.provider == model.provider && chat.model.model == model.model)
            .map(|chat| chat.sign_in)
            .or_else(|| self.sign_ins.get(model.provider).copied())
            .ok_or_else(|| self.missing_binding())?;
        self.choose_exact(ChoiceIdentity { model, sign_in }, ChoiceSource::Configured)
    }

    fn choose_chat(&self, source: ChoiceSource) -> Result<Selection<'a>, NoChoice> {
        self.choose_exact(self.chat.ok_or(NoChoice::NotRunnable)?, source)
    }

    fn choose_exact(
        &self,
        identity: ChoiceIdentity<'a>,
        source: ChoiceSource,
    ) -> Result<Selection<'a>, NoChoice> {
        let model = identity.model;
        let tried = self.tried.contains(&identity);
        let Some(entry) = self
            .entries
            .get(&(model.provider, model.model))
            .filter(|entry| entry.sign_in == identity.sign_in)
        else {
            // A known identity that was already tried need not hold up a partial list.
            return Err(if !self.complete && tried {
                NoChoice::TriedOut
            } else {
                self.missing_binding()
            });
        };

        if model
            .effort
            .is_some_and(|effort| !entry.supported_efforts.contains(&effort))
        {
            return Err(NoChoice::NotRunnable);
        }
        let context_limit = entry
            .context_limit
            .and_then(NonZeroU64::new)
            .ok_or(NoChoice::NotRunnable)?;
        let output_limit = entry
            .output_limit
            .and_then(NonZeroU64::new)
            .ok_or(NoChoice::NotRunnable)?;
        if tried {
            return Err(NoChoice::TriedOut);
        }
        Ok(Selection {
            identity,
            context_limit,
            output_limit,
            source,
        })
    }

    fn missing_binding(&self) -> NoChoice {
        if self.complete {
            NoChoice::NotRunnable
        } else {
            NoChoice::Incomplete
        }
    }
}

#[cfg(test)]
#[path = "personal_models_tests.rs"]
mod tests;
