//! Replay exported histories against ZeroCDC's unified PG apply and Refresh contract.
use crate::{
    oracle::{DST, REPORT, SRC, read},
    *,
};
use tokio_postgres::Client;
use zerocdc::codec::{Key, Row, Val};
use zerocdc::{ApplyOutcome, Change, Deletes, Error};

fn trace(raw: &str) -> Result<Vec<Value>> {
    Ok(serde_json::from_str(raw)?)
}

struct Seed {
    late: i64,
    winner: i64,
    values: std::collections::BTreeMap<i64, i64>,
}

fn seed() -> Result<Seed> {
    let history = trace(include_str!("../../../fixtures/readonly/seed.json"))?;
    let last = history.last().ok_or("missing seed state")?;
    require(
        last.get("tape") == Some(&json!([1, 0, 2]))
            && last.get("crashed") == Some(&json!(true))
            && last.pointer("/retry/report") == Some(&json!(1))
            && last.pointer("/floor/report") == Some(&json!(3))
            && last.pointer("/visible/report") == Some(&json!(3)),
        "seed witness changed",
    )?;
    let mut admissions = std::collections::BTreeMap::new();
    let mut sends = Vec::new();
    for step in history.windows(2) {
        let [a, b] = step else {
            return Err("missing history step".into());
        };
        if a.get("pc") != b.get("pc") {
            admissions.insert(
                i64::try_from(metric(b, "pc")?)?,
                i64::try_from(metric(a, "snapshot")?)?,
            );
        }
        if a.pointer("/wire/report") == Some(&json!(0))
            && a.pointer("/wire/report") != b.pointer("/wire/report")
        {
            sends.push(
                b.pointer("/wire/report")
                    .and_then(Value::as_i64)
                    .ok_or("missing seed send")?,
            );
        }
    }
    require(
        admissions == [(1, 1), (2, 0), (3, 2)].into(),
        "unexpected seed admissions",
    )?;
    let [late, winner] = sends.as_slice() else {
        return Err("unexpected seed dispatch".into());
    };
    require(
        last.pointer("/retry/report") == Some(&json!(late))
            && last.pointer("/visible/report") == Some(&json!(winner)),
        "missing seed dispatch evidence",
    )?;
    Ok(Seed {
        late: *late,
        winner: *winner,
        values: admissions,
    })
}

fn silent() -> Result<usize> {
    let history = trace(include_str!("../../../fixtures/readonly/silent.json"))?;
    let [.., before, after] = history.as_slice() else {
        return Err("missing silent states".into());
    };
    require(
        before.get("seen") == Some(&json!(true))
            && after.get("seen") == Some(&json!(false))
            && after.get("published") == Some(&json!(true))
            && after.get("late") == Some(&json!(false))
            && after.get("pending") == Some(&json!(false))
            && after.get("round") == Some(&json!(false)),
        "silent witness changed",
    )?;
    Ok(history.len())
}

pub async fn pg_apply(root: &Path, pg: &Client) -> Result<()> {
    let Seed {
        late: old,
        winner: new,
        values,
    } = seed()?;
    let route_cfg = Route {
        deletes: Deletes::Mirror,
        ..mirror("report")
    };
    let c = config(root, Engine::Postgres, vec![route_cfg.clone()]);
    let table = c.tables.first().ok_or("missing table")?;
    let url = endpoint(&route_cfg.url_env)?;
    let value = |ord: i64, amount: i64| Change {
        key: Key::Int(7),
        ord,
        row: Some(Row {
            key: Key::Int(7),
            vals: vec![Val::Int(amount), Val::Null, Val::Null],
        }),
    };
    let latest = value(new, *values.get(&new).ok_or("missing visible payload")?);
    let mut sink = zerocdc::sql::target(&route_cfg, table, &url).await?;
    let _ = sink.qualify().await?;

    // Apply winning batch and retry identically (idempotent upsert).
    require(
        sink.apply(std::slice::from_ref(&latest), true).await? == ApplyOutcome::Confirmed,
        "winning PG batch failed",
    )?;
    require(
        sink.apply(std::slice::from_ref(&latest), false).await? == ApplyOutcome::Confirmed,
        "idempotent PG retry failed",
    )?;
    let image = read(pg, REPORT).await?;
    require(
        image.len() == 1
            && image.get(&7) == Some(&json!({"id":7,"amount":2,"day":null,"status":null})),
        "PG apply produced unexpected reader image",
    )?;

    // Delete idempotently and confirm removal.
    let del = [Change {
        key: Key::Int(7),
        ord: new + 1,
        row: None,
    }];
    require(
        sink.apply(&del, true).await? == ApplyOutcome::Confirmed
            && read(pg, REPORT).await?.is_empty(),
        "PG delete failed",
    )?;
    require(
        sink.apply(&del, false).await? == ApplyOutcome::Confirmed
            && read(pg, REPORT).await?.is_empty(),
        "PG idempotent delete retry failed",
    )?;
    println!(
        "{}",
        json!({"drill":"pg_apply","trace":"seed","late_ord":old,"winner_ord":new,"delete_ord":new+1,"idempotent":true})
    );
    Ok(())
}

pub async fn silent_overwrite(pg: &Client, hub: &HubRuntime) -> Result<()> {
    let states = silent()?;
    let expected = read(pg, SRC).await?;
    require(
        read(pg, DST).await? == expected,
        "missing initial publication",
    )?;
    let before = metric(
        route(&serde_json::to_value(hub.status().await?)?, "orders")?,
        "visible_items",
    )?;
    pg.execute("UPDATE replica.orders SET amount=-1 WHERE id=7", &[])
        .await?;
    let wrong = read(pg, DST).await?;
    require(wrong != expected, "failed to inject interference")?;
    for _ in 0..2 {
        let report = pass(hub).await?;
        require(
            metric(route(&report, "orders")?, "visible_items")? == before
                && read(pg, DST).await? == wrong,
            "ordinary follow repaired silent edit",
        )?;
    }
    let req = request(
        "repair",
        &["orders"],
        Scope::key(Key::Int(7)),
        Some(vec![Key::Int(7)]),
    );
    require(
        hub.submit_refresh(req.clone()).await?,
        "first refresh rejected",
    )?;
    require(!hub.submit_refresh(req).await?, "retry duplicated work")?;
    require(
        matches!(
            hub.submit_refresh(request(
                "repair",
                &["search"],
                Scope::key(Key::Int(7)),
                Some(vec![Key::Int(7)])
            ))
            .await,
            Err(Error::Denied(_))
        ),
        "mismatched retry accepted",
    )?;
    let report = pass(hub).await?;
    require(
        read(pg, DST).await? == expected
            && metric(route(&report, "orders")?, "visible_items")? == before + 1,
        "forced key did not heal",
    )?;
    println!(
        "{}",
        json!({"drill":"silent_overwrite","trace":"silent","states":states,"unchanged_passes":2,"forced_items":1})
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exported_histories() -> Result<()> {
        let history = seed()?;
        assert_eq!((history.late, history.winner), (1, 3));
        assert_eq!(silent()?, 8);
        Ok(())
    }
}
