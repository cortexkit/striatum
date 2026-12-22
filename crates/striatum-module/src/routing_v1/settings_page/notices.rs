//! High difficulties whose work stops now or depends on a single account.

use super::tasks::{Answer, DIFFICULTIES};
use super::*;
use crate::config_policy::BelowBarPolicy;
use crate::routing_v1::{settings_simulate::refused_code, task_preview::Readiness};
use striatum_core::billing::RouteBilling;
use striatum_core::route_preview::FixedEqReach;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Code {
    NoModelLeft,
    OneAccountLeft,
}

#[derive(Clone, Serialize)]
pub(super) struct Notice {
    pub code: Code,
    pub task: String,
    pub from_iq: u8,
    jobs: Option<u64>,
    percent: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    account: Option<Account>,
    #[serde(skip_serializing_if = "Option::is_none")]
    suggestion: Option<Suggestion>,
}

#[derive(Clone, Serialize)]
struct Account {
    plan: String,
    account_id: String,
    label: Option<String>,
}

#[derive(Clone, Serialize)]
struct Suggestion {
    change: Value,
    percent_after: f64,
}

/// No credential is needed for a keyless route; it cannot be the single
/// account whose loss stops all work.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum OptionForWork {
    Account(String, String),
    Keyless,
}

struct Model<'a> {
    reach: FixedEqReach,
    accounts: &'a [OptionForWork],
    metered: bool,
}

type Eligibility = BTreeMap<(String, String, bool), Vec<OptionForWork>>;

pub(super) fn read(
    shown: &Shown,
    view: &View<'_>,
    answers: &tasks::Answers,
) -> Result<Vec<Notice>, Refusal> {
    let mut notices = Vec::new();
    let mut eligible = Eligibility::new();
    for task in shown.tasks.iter().filter(|task| task.is_work()) {
        if let Some(notice) = for_task(task, &answers[&task.id], shown, view, &mut eligible)? {
            notices.push(notice);
        }
    }
    notices.sort_by_key(|notice| {
        (
            notice.code,
            std::cmp::Reverse(notice.jobs),
            notice.task.clone(),
        )
    });
    Ok(notices)
}

fn for_task(
    task: &tasks::Task,
    answer: &Answer,
    shown: &Shown,
    view: &View<'_>,
    eligible: &mut Eligibility,
) -> Result<Option<Notice>, Refusal> {
    if answer.demands.as_ref().is_some_and(Vec::is_empty) {
        return Ok(None);
    }
    let Some(preview) = &answer.preview else {
        return Ok(None);
    };
    let allow_account_notice = view.below_bar(&task.id).value != BelowBarPolicy::BestEffort;
    let highest_pick = (0..DIFFICULTIES).rev().find(|&iq| preview.at(iq).is_ok());
    let no_model = match highest_pick {
        Some(100) => None,
        Some(iq) => Some(iq as u8 + 1),
        None => Some(0),
    };
    // Only the top end can be a notice; a route at 100 with neither a grade
    // nor an order of grades is a pin, which does not depend on difficulty.
    if no_model.is_none() && !allow_account_notice {
        return Ok(None);
    }
    let mut routes = Vec::new();
    let mut scores = Vec::new();
    let mut add = |provider: &str, model: &str, billing, reach| {
        if let Some(score) = shown
            .known
            .models
            .get(&format!("{provider}/{model}"))
            .and_then(models::Model::scores)
        {
            if score.iq.is_finite() && score.iq > 0.0 {
                scores.push(score.iq);
            }
        }
        if let Some(reach) = reach {
            routes.push((
                (
                    provider.to_owned(),
                    model.to_owned(),
                    billing == RouteBilling::PayPerToken,
                ),
                reach,
                billing,
            ));
        }
    };
    if let Some(order) = &preview.ladder {
        for entry in order {
            let Some((provider, model)) = entry.model.as_deref().and_then(|id| id.split_once('/'))
            else {
                continue;
            };
            let (reach, billing) = entry
                .fixed_eq
                .map_or((None, RouteBilling::Free), |(reach, billing)| {
                    (Some(reach), billing)
                });
            add(
                provider,
                model,
                billing,
                reach.filter(|_| entry.state == Readiness::Ready),
            );
        }
    } else {
        for model in preview
            .candidates
            .iter()
            .filter(|model| model.refused_by.is_none())
        {
            add(
                &model.provider,
                &model.model,
                model.billing,
                model
                    .fixed_eq
                    .filter(|_| model.readiness == Readiness::Ready),
            );
        }
    }
    for (key, _, billing) in &routes {
        eligible.entry(key.clone()).or_insert_with(|| {
            let (plan, model, paid) = key;
            let mut accounts: Vec<_> = shown
                .known
                .classes
                .select_eligible_accounts(plan, model, *paid)
                .into_iter()
                .map(|id| OptionForWork::Account(plan.clone(), id))
                .collect();
            if accounts.is_empty() && *billing == RouteBilling::Free {
                accounts.push(OptionForWork::Keyless);
            }
            accounts
        });
    }
    let models: Vec<_> = routes
        .iter()
        .map(|(key, reach, _)| Model {
            reach: *reach,
            accounts: &eligible[key],
            metered: key.2,
        })
        .collect();
    let current = if let Some(from) = no_model {
        let Some(reason) = preview.at(usize::from(from)).as_ref().err() else {
            return Ok(None);
        };
        let Some(reason) = refused_code(&reason.code, reason.reason.as_deref())? else {
            return Ok(None);
        };
        (Code::NoModelLeft, from, Some(reason), None)
    } else if let Some((from, plan, account)) = one_account(&models, None) {
        let Some(account) = shown
            .known
            .plans
            .get(plan)
            .and_then(|plan| plan.accounts.iter().find(|row| row.id == account))
        else {
            return Ok(None);
        };
        (
            Code::OneAccountLeft,
            from,
            None,
            Some(Account {
                plan: plan.to_owned(),
                account_id: account.id.clone(),
                label: account.label.clone(),
            }),
        )
    } else {
        return Ok(None);
    };
    let (code, from_iq, reason, account) = current;
    let affected = answer.demands.as_ref().map(Affected::new);
    let jobs = affected.as_ref().map(|counts| counts.jobs(from_iq));
    let percent = affected.as_ref().map(|counts| counts.percent(from_iq));
    if affected
        .as_ref()
        .is_some_and(|counts| !counts.worth_showing(from_iq))
    {
        return Ok(None);
    }
    let suggestion = affected
        .as_ref()
        .filter(|_| allow_account_notice && !models.is_empty())
        .and_then(|counts| {
            scores.sort_by(|a, b| b.total_cmp(a));
            scores.dedup();
            let before = counts.jobs(from_iq);
            let current_scale = preview.quality?.scale.elo;
            scores
                .into_iter()
                .filter(|score| *score < current_scale)
                .find_map(|score| {
                    let after =
                        affected_after(&models, score).filter(|from| counts.worth_showing(*from));
                    let (jobs, percent_after) =
                        after.map_or((0, 0.0), |from| (counts.jobs(from), counts.percent(from)));
                    (jobs <= before / 2 && percent_after < 10.0).then(|| Suggestion {
                        change: json!({"kind": "quality_scale", "top_score": score}),
                        percent_after,
                    })
                })
        });
    Ok(Some(Notice {
        code,
        task: task.id.clone(),
        from_iq,
        jobs,
        percent,
        reason,
        account,
        suggestion,
    }))
}

fn one_account<'a>(models: &[Model<'a>], score: Option<f64>) -> Option<(u8, &'a str, &'a str)> {
    let mut accounts = BTreeMap::new();
    for model in models {
        let Some(iq) = reach(model, score) else {
            continue;
        };
        for account in model.accounts {
            let (max, covered_at_top) = accounts.entry(account).or_insert((0, false));
            *max = (*max).max(iq);
            *covered_at_top |= iq == 100 && !model.metered;
        }
    }
    let mut at_top = accounts.iter().filter(|(_, (iq, _))| *iq == 100);
    // A metered key counts as an alternative, but a sole metered key has no plan quota to run out of.
    let (&OptionForWork::Account(ref plan, ref id), &(_, true)) = at_top.next()? else {
        return None;
    };
    if at_top.next().is_some() {
        return None;
    }
    let cutoff = accounts
        .values()
        .map(|(iq, _)| *iq)
        .filter(|iq| *iq < 100)
        .max()?;
    Some((cutoff + 1, plan, id))
}

fn reach(model: &Model<'_>, score: Option<f64>) -> Option<u8> {
    score.map_or(model.reach.iq, |score| model.reach.with_top_score(score))
}

fn affected_after(models: &[Model<'_>], score: f64) -> Option<u8> {
    match models
        .iter()
        .filter_map(|model| reach(model, Some(score)))
        .max()
    {
        None => Some(0),
        Some(iq) if iq < 100 => Some(iq + 1),
        _ => one_account(models, Some(score)).map(|(from, _, _)| from),
    }
}

struct Affected([u64; DIFFICULTIES]);

impl Affected {
    fn new(demands: &Vec<super::jobs::Demand>) -> Self {
        let mut jobs = [0; DIFFICULTIES];
        for demand in demands {
            jobs[usize::from(demand.iq)] += demand.requests;
        }
        for iq in (0..DIFFICULTIES - 1).rev() {
            jobs[iq] += jobs[iq + 1];
        }
        Self(jobs)
    }

    fn jobs(&self, from: u8) -> u64 {
        self.0[usize::from(from)]
    }

    fn percent(&self, from: u8) -> f64 {
        tasks::percent(self.jobs(from), self.0[0])
    }

    fn worth_showing(&self, from: u8) -> bool {
        self.0[0] > 0 && self.jobs(from) as u128 * 20 >= u128::from(self.0[0])
    }
}
