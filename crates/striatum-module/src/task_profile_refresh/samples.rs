//! The closed tasks of the profile window, kept small enough to stay in memory
//! between refreshes.

use std::collections::{HashMap, HashSet};
use std::hash::Hash;

use sha2::{Digest, Sha256};
use striatum_core::task_profile::{ClosedTask, TokenVector, IQ_BUCKET_WIDTH};
use striatum_core::ModelFact;
use striatum_store::ClosedTaskUsage;

/// A provider's model at one reasoning effort.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct ModelKey {
    pub(super) provider: String,
    pub(super) model: String,
    pub(super) variant: Option<String>,
}

/// Stands for a workload and task reference, which take far more memory. With
/// 128 bits, two of the kept tasks never share one in practice.
type TaskKey = [u8; 16];

fn task_key(workload: &str, task_ref: &str) -> TaskKey {
    let mut hash = Sha256::new();
    hash.update((workload.len() as u64).to_le_bytes());
    hash.update(workload);
    hash.update(task_ref);
    hash.finalize()[..16].try_into().expect("a longer digest")
}

/// No profile counts a task without a usable demand. It is kept because the
/// effort that it ran with still gets profiles, borrowed from other tasks.
const NO_BUCKET: u8 = u8::MAX;

#[derive(Debug, Clone)]
struct Sample {
    key: TaskKey,
    closed_at_ms: i64,
    /// A count that was never reported is zero. Profiles make no difference
    /// between the two; which providers report is kept apart from the samples.
    tokens: TokenVector,
    /// Positions in [`Samples::models`] and [`Samples::workloads`].
    model: u32,
    workload: u32,
    iq_bucket: u8,
}

/// Every value once, so that samples can name it by its position.
#[derive(Debug, Clone)]
struct Table<T> {
    values: Vec<T>,
    positions: HashMap<T, u32>,
}

impl<T> Default for Table<T> {
    fn default() -> Self {
        Self {
            values: Vec::new(),
            positions: HashMap::new(),
        }
    }
}

impl<T: Clone + Eq + Hash> Table<T> {
    fn position(&mut self, value: T) -> u32 {
        if let Some(known) = self.positions.get(&value) {
            return *known;
        }
        let next = u32::try_from(self.values.len()).expect("fewer values than tasks");
        self.values.push(value.clone());
        self.positions.insert(value, next);
        next
    }
}

/// One sample for each closed task that ran on one model of one provider.
#[derive(Debug, Clone, Default)]
pub(super) struct Samples {
    tasks: Vec<Sample>,
    /// Values stay here after their last task has left. A full read starts from
    /// empty tables, so they hold at most a day of these.
    workloads: Table<String>,
    models: Table<ModelKey>,
}

impl Samples {
    pub(super) fn new(closed: Vec<ClosedTaskUsage>) -> Self {
        let mut samples = Self::default();
        samples.add(closed);
        samples
    }

    /// Bring the samples from one read to the next: `closed` replaces what was
    /// known of those tasks, the `open` ones go until they close again, and so do
    /// the tasks that were last used at `window_start` or before.
    pub(super) fn update(
        &mut self,
        closed: Vec<ClosedTaskUsage>,
        open: &[(String, String)],
        window_start: i64,
    ) {
        let changed: HashSet<TaskKey> = closed
            .iter()
            .map(|task| (&task.workload, &task.task_ref))
            .chain(open.iter().map(|(workload, task_ref)| (workload, task_ref)))
            .map(|(workload, task_ref)| task_key(workload, task_ref))
            .collect();
        self.tasks
            .retain(|task| task.closed_at_ms > window_start && !changed.contains(&task.key));
        self.add(closed);
    }

    fn add(&mut self, closed: Vec<ClosedTaskUsage>) {
        self.tasks.reserve_exact(closed.len());
        for task in closed {
            let (Some(provider), Some(model)) = (task.provider_id, task.selected_model_id) else {
                continue;
            };
            let count = |reported: Option<f64>| reported.unwrap_or(0.0);
            self.tasks.push(Sample {
                key: task_key(&task.workload, &task.task_ref),
                closed_at_ms: task.closed_at_ms,
                tokens: TokenVector {
                    fresh_input: count(task.totals.fresh_input),
                    cached_read: count(task.totals.cached_read),
                    cache_write: count(task.totals.cache_write),
                    output_excluding_reasoning: count(task.totals.output_excluding_reasoning),
                    reasoning: count(task.totals.reasoning),
                },
                model: self.models.position(ModelKey {
                    provider,
                    model,
                    variant: task.selected_variant,
                }),
                workload: self.workloads.position(task.workload),
                iq_bucket: task
                    .iq_bucket
                    .and_then(|bucket| u8::try_from(bucket).ok())
                    .filter(|bucket| *bucket <= 100 / IQ_BUCKET_WIDTH)
                    .unwrap_or(NO_BUCKET),
            });
        }
        self.tasks.shrink_to_fit();
    }

    /// The models that the kept tasks ran on.
    pub(super) fn models(&self) -> Vec<ModelKey> {
        let mut used = vec![false; self.models.values.len()];
        for task in &self.tasks {
            used[task.model as usize] = true;
        }
        let models = self.models.values.iter().zip(used);
        models
            .filter(|(_, used)| *used)
            .map(|(model, _)| model.clone())
            .collect()
    }

    /// The tasks that profiles count, each with the facts of its model. A task
    /// whose model has no facts is left out until a model list brings them.
    pub(super) fn closed_tasks<'a>(&'a self, facts: &'a [ModelFact]) -> Vec<ClosedTask<'a>> {
        let by_model: HashMap<_, _> = facts
            .iter()
            .map(|fact| {
                (
                    (
                        fact.provider_id.as_str(),
                        fact.model_id.as_str(),
                        fact.variant.as_deref(),
                    ),
                    fact,
                )
            })
            .collect();
        let models: Vec<Option<&ModelFact>> = self
            .models
            .values
            .iter()
            .map(|key| {
                by_model
                    .get(&(
                        key.provider.as_str(),
                        key.model.as_str(),
                        key.variant.as_deref(),
                    ))
                    .copied()
            })
            .collect();
        self.tasks
            .iter()
            .filter(|task| task.iq_bucket != NO_BUCKET)
            .filter_map(|task| {
                Some(ClosedTask {
                    workload: &self.workloads.values[task.workload as usize],
                    model: models[task.model as usize]?,
                    iq_bucket: task.iq_bucket,
                    tokens: task.tokens,
                })
            })
            .collect()
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.tasks.len()
    }

    /// The memory that the samples take, without the few names in the tables.
    #[cfg(test)]
    pub(super) fn sample_bytes(&self) -> usize {
        self.tasks.capacity() * std::mem::size_of::<Sample>()
    }
}
