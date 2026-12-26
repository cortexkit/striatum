//! Compare the entire draft to the saved answers, from the same capture.

use super::notices::Notice;
use super::*;
use crate::settings_page::{Changes, Warning};
use striatum_core::billing::RouteBilling;

#[derive(Default)]
pub(super) struct Answers {
    tasks: BTreeMap<String, Value>,
    panels: BTreeMap<(String, &'static str), Vec<String>>,
    chat: BTreeSet<String>,
    paid: BTreeMap<String, Replay>,
    unknown: BTreeSet<&'static str>,
    pub notices: Vec<Notice>,
}

#[derive(Default)]
struct Replay {
    total: u64,
    paid: BTreeMap<(u8, u8), (String, u64)>,
}

impl Answers {
    pub fn read(
        shown: &Shown,
        view: &View<'_>,
        tasks: &tasks::Answers,
        capture: &capture::Capture,
    ) -> Result<Self, Refusal> {
        let mut summary = Self {
            notices: notices::read(shown, view, tasks)?,
            ..Default::default()
        };
        if let Some(reason) = shown.unavailable() {
            summary.unknown.insert(reason);
        } else {
            summary.chat = crate::head_choices::page_models(
                &shown.inputs.catalog_snapshot,
                &shown.config,
                &shown.known.classes.credentials,
                &shown.accounts.initial.blocks,
                capture.now,
            );
        }
        if capture.jobs.is_none() {
            summary.unknown.insert("job_counts_unavailable");
        }
        for (task, answer) in tasks {
            let Some(preview) = &answer.preview else {
                continue;
            };
            if preview.outcomes.iter().any(|point| {
                point
                    .as_ref()
                    .is_err_and(|r| r.reason.as_deref().unwrap_or(&r.code) == "price_unknown")
            }) {
                summary.unknown.insert("price_unknown");
            }
            let Some(demands) = &answer.demands else {
                continue;
            };
            let mut replay = Replay::default();
            for (at, demand) in demands.iter().enumerate() {
                replay.total += demand.requests;
                if let Ok(picked) = preview.at(tasks::DIFFICULTIES + at) {
                    if picked.route.billing == RouteBilling::PayPerToken {
                        replay.paid.insert(
                            (demand.iq, demand.eq),
                            (picked.route.provider.clone(), demand.requests),
                        );
                    }
                }
            }
            if !replay.paid.is_empty() {
                summary.paid.insert(task.clone(), replay);
            }
        }
        Ok(summary)
    }

    pub fn rows(&mut self, rows: &[tasks::Row]) {
        for row in rows {
            self.tasks.insert(row.id.clone(), json!(row.picks()));
            for (class, seats) in row.seats() {
                self.panels.insert((row.id.clone(), class), seats);
            }
            if row.price_unknown() {
                self.unknown.insert("price_unknown");
            }
            self.rows(&row.children);
        }
    }
}

#[derive(Serialize)]
pub(super) struct Comparison {
    complete: bool,
    unknown: BTreeSet<&'static str>,
    tasks: Vec<Value>,
    panels: Vec<Value>,
    chat: Chat,
    #[serde(flatten)]
    settings: Changes,
    warnings: Vec<Value>,
}

#[derive(Serialize)]
struct Chat {
    added: Vec<String>,
    removed: Vec<String>,
}

impl Comparison {
    pub fn between(before: &Answers, after: &Answers, mut settings: Changes) -> Self {
        let mut warnings: Vec<_> = std::mem::take(&mut settings.warnings)
            .into_iter()
            .map(|warning| json!(warning))
            .collect();
        warnings.extend(
            after
                .notices
                .iter()
                .filter(|notice| {
                    !before.notices.iter().any(|saved| {
                        saved.code == notice.code
                            && saved.task == notice.task
                            && saved.from_iq <= notice.from_iq
                    })
                })
                .map(|notice| json!(notice)),
        );
        for (task, replay) in &after.paid {
            let already_paid = before.paid.get(task);
            let mut added = BTreeMap::<_, u64>::new();
            for (demand, (plan, jobs)) in &replay.paid {
                if !already_paid.is_some_and(|saved| saved.paid.contains_key(demand)) {
                    *added.entry(plan).or_default() += jobs;
                }
            }
            warnings.extend(added.into_iter().map(|(plan, jobs)| {
                json!(Warning::UsesPaidKey {
                    task: task.clone(),
                    plan: plan.clone(),
                    jobs,
                    percent: tasks::percent(jobs, replay.total),
                })
            }));
        }
        let unknown: BTreeSet<_> = before.unknown.union(&after.unknown).copied().collect();
        let tasks = keys(&before.tasks, &after.tasks)
            .into_iter()
            .filter_map(|id| {
                let empty = json!({"mix": null, "refused": null, "ranges": []});
                let (before, after) = (
                    before.tasks.get(id).unwrap_or(&empty),
                    after.tasks.get(id).unwrap_or(&empty),
                );
                (before != after).then(|| json!({"id": id, "before": before, "after": after}))
            })
            .collect();
        let panels = keys(&before.panels, &after.panels)
            .into_iter()
            .filter_map(|key @ (task, class)| {
                let (before, after) = (
                    before.panels.get(key).map_or(&[][..], Vec::as_slice),
                    after.panels.get(key).map_or(&[][..], Vec::as_slice),
                );
                (before != after).then(
                    || json!({"task": task, "class": class, "before": before, "after": after}),
                )
            })
            .collect();
        Self {
            complete: unknown.is_empty(),
            unknown,
            tasks,
            panels,
            chat: Chat {
                added: after.chat.difference(&before.chat).cloned().collect(),
                removed: before.chat.difference(&after.chat).cloned().collect(),
            },
            settings,
            warnings,
        }
    }
}

fn keys<'a, K: Ord, V>(before: &'a BTreeMap<K, V>, after: &'a BTreeMap<K, V>) -> BTreeSet<&'a K> {
    before.keys().chain(after.keys()).collect()
}
