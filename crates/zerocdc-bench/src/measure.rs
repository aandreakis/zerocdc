//! Small deterministic PostgreSQL cuts on ZeroCDC.
use crate::{
    oracle::{DST, REPORT, SRC, read},
    *,
};
use std::time::Instant;
use tokio_postgres::Client;

const PAGE: usize = 64;

async fn sample(
    pg: &Client,
    root: &Path,
    hub: &HubRuntime,
    phase: &str,
    ids: &[&str],
    items: u64,
) -> Result<()> {
    let before = serde_json::to_value(hub.status().await?)?;
    let start = Instant::now();
    let after = pass(hub).await?;
    let elapsed = start.elapsed().as_micros();
    let expected = read(pg, SRC).await?;
    let mut counts = serde_json::Map::new();
    for &id in ids {
        let delta = metric(route(&after, id)?, "visible_items")?
            - metric(route(&before, id)?, "visible_items")?;
        require(delta == items, "unexpected item count")?;
        counts.insert(id.into(), json!(delta));
        let mut actual = read(pg, if id == "orders" { DST } else { REPORT }).await?;
        if id == "orders" {
            require(
                actual.remove(&999)
                    == Some(json!({"id":999,"status":"orphan","amount":0,"day":null})),
                "preserved extra changed",
            )?;
        }
        if phase == "silent_overwrite" && id == "orders" {
            let mut wrong = expected.clone();
            let amount = wrong
                .get_mut(&7)
                .and_then(|row| row.get_mut("amount"))
                .ok_or("missing test amount")?;
            *amount = json!(-1);
            require(
                actual == wrong && actual != expected,
                "silent overwrite not reproduced",
            )?;
        } else {
            require(actual == expected, "unexpected sink image")?;
        }
    }
    println!(
        "{}",
        json!({
            "phase": phase,
            "rows": expected.len(),
            "page_rows": PAGE,
            "elapsed_us": elapsed,
            "store_bytes_end": store_bytes(root),
            "published_items": counts,
            "oracle": if phase == "silent_overwrite" { "one_expected_mismatch" } else { "exact_with_preserve" }
        })
    );
    Ok(())
}

async fn start(root: &Path, ids: &[&str]) -> Result<HubRuntime> {
    let mut c = config(
        root,
        Engine::Postgres,
        ids.iter().map(|id| preserve(id)).collect(),
    );
    c.hub.page_rows = PAGE;
    Ok(start_hub(c, true).await?)
}

// Only remove keys created by this workload, on the disposable fixture.
async fn reset_targets(pg: &Client) -> Result<()> {
    pg.batch_execute(
        "DELETE FROM replica.orders WHERE id IN (SELECT id FROM public.orders);
         DELETE FROM replica.reporting WHERE id IN (SELECT id FROM public.orders)",
    )
    .await?;
    Ok(())
}

pub async fn run(root: &Path, pg: Client, rows: u32) -> Result<()> {
    let n = i64::from(rows);
    let inserted = pg
        .execute(
            "INSERT INTO public.orders SELECT 1000+i,'fixture',i,DATE '2026-05-01'
             FROM generate_series(1::bigint,$1::bigint-3) AS i",
            &[&n],
        )
        .await?;
    require(inserted + 3 == u64::from(rows), "wrong fixture size")?;
    let routes = ["orders", "report"];
    for id in routes {
        let dir = root.join(id);
        let hub = start(&dir, &[id]).await?;
        sample(&pg, &dir, &hub, "separate_bootstrap", &[id], rows.into()).await?;
        hub.shutdown().await;
    }
    reset_targets(&pg).await?;
    let shared_dir = root.join("shared");
    let hub = start(&shared_dir, &routes).await?;
    sample(
        &pg,
        &shared_dir,
        &hub,
        "shared_bootstrap",
        &routes,
        rows.into(),
    )
    .await?;
    sample(&pg, &shared_dir, &hub, "unchanged", &routes, 0).await?;
    pg.execute("UPDATE public.orders SET amount=amount+1 WHERE id=7", &[])
        .await?;
    sample(&pg, &shared_dir, &hub, "one_change", &routes, 1).await?;
    pg.execute("UPDATE replica.orders SET amount=-1 WHERE id=7", &[])
        .await?;
    sample(&pg, &shared_dir, &hub, "silent_overwrite", &routes, 0).await?;
    hub.submit_refresh(request(
        "heal",
        &routes,
        Scope::key(Key::Int(7)),
        Some(vec![Key::Int(7)]),
    ))
    .await?;
    sample(&pg, &shared_dir, &hub, "forced_key", &routes, 1).await?;
    hub.submit_refresh(request("all", &routes, Scope::all(), None))
        .await?;
    sample(&pg, &shared_dir, &hub, "forced_all", &routes, rows.into()).await?;
    hub.shutdown().await;
    reset_targets(&pg).await?;
    pg.execute(
        "DELETE FROM public.orders WHERE id BETWEEN 1001 AND 1000+$1::bigint-3",
        &[&n],
    )
    .await?;
    pg.execute("UPDATE public.orders SET amount=1550 WHERE id=7", &[])
        .await?;
    oracle::fresh(&pg).await
}
