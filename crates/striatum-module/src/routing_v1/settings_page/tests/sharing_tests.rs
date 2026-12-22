//! What a page works out once for all of its tasks and panel seats.

use super::super::super::select::prepared::take_page_builds;
use super::*;
use crate::account_selection::shared_answers::take_blocks_found;

/// How often one page priced the candidates, built a registry, worked out what
/// panel seats and panels choose from, and what blocks a model's accounts.
async fn builds(tasks: &[&str]) -> ([usize; 4], usize) {
    let (harness, _) = opened(|config| {
        for task in tasks {
            config["consumers"][task] = owned();
        }
    })
    .await;
    exhaust(&harness, PLAN, crate::now_ms() as i64);
    let config = harness.operator_config();
    capture::clear();
    take_page_builds(&config);
    take_blocks_found(&config);
    let page = page(&harness).await;
    for task in tasks {
        find(&page["tasks"], task);
    }
    (take_page_builds(&config), take_blocks_found(&config))
}

#[tokio::test]
async fn a_page_prepares_once_however_many_tasks_and_seats_it_shows() {
    let few = builds(&["prefrontal.mason", "prefrontal.athena"]).await;
    let many = builds(&[
        "prefrontal.mason",
        "prefrontal.athena",
        "prefrontal.sidekick",
        "prefrontal.wake",
        "example-module.task-1",
        "example-module.task-2",
        "example-module.task-3",
    ])
    .await;
    // One set of prices, one registry, and one choice for all seats and all
    // panels of the panel task. The four models have one block each.
    assert_eq!(few, ([1, 1, 1, 1], 4));
    assert_eq!(many, few);
    // Panels of another task have candidates of their own.
    let both = builds(&["prefrontal.mason", "prefrontal.athena", "prefrontal.lab"]).await;
    assert_eq!(both, ([1, 1, 2, 2], 4));
}
