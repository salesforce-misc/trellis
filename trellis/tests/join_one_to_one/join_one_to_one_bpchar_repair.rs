//! #2531: a `char(n)` copy that releases up to 0.4.x trimmed (value-equal under
//! `bpchar`) survives an upgrade. `self_check` reports it, and
//! `request_backfill` of the source (`trellis backfill <table>`) rewrites it
//! with the source's padded text, in a 1-1 target and in a 1-1 `JOIN`'s `R`
//! table and target. The damage is planted by hand.

use crate::support::drain_driver;

use std::time::Duration;

use drain_driver::{Driver, int4};
use trellis::config::DEFAULT_SCHEMA;
use trellis::defs::ValueType;
use trellis::staging::self_check::CheckPageExt;
use trellis::{Config, SelfCheckMode, Trellis, TrellisOptions};

const DDL: &str = "create table public.a (id integer primary key, k integer, code char(8)); \
                   create table public.b (id integer primary key, k integer, tag text); \
                   create unique index on public.b (k); \
                   create index on public.a (k); \
                   insert into public.a values (1, 10, 'c12'); \
                   insert into public.b values (1, 10, 'x')";

async fn connect(d: &Driver) -> Trellis {
    Trellis::connect(
        Config::with_schema(d.db.dsn().to_string(), DEFAULT_SCHEMA).expect("config"),
        TrellisOptions::default(),
    )
    .await
    .expect("connect")
}

/// `self_check`'s verdict on `target`.
async fn verdict(trellis: &Trellis, target: &str) -> String {
    match trellis
        .self_check_to_end(target, SelfCheckMode::Strict, Duration::from_secs(3))
        .await
    {
        Ok(report) => format!("{:?}", report.outcome),
        Err(err) => format!("error: {err}"),
    }
}

#[tokio::test]
async fn backfill_repairs_a_trimmed_char_copy_in_a_one_to_one_target_and_a_join() {
    let mut d = Driver::start(
        DDL,
        &[("id", int4()), ("k", int4()), ("code", ValueType::Text)],
        &[
            "TRANSFORM c FROM public.a SELECT code AS code",
            "TRANSFORM j FROM public.a LEFT JOIN public.b ON a.k = b.k \
             SELECT a.code AS code, b.tag AS tag",
        ],
        &["public.a", "public.b"],
    )
    .await;
    let trellis = connect(&d).await;
    let padded = r#"("[c12     ]")"#.to_string();
    let shown = |t: &str| format!("select format('[%s]', code) from {t}");
    let r = format!(
        "{DEFAULT_SCHEMA}.join1_{}_r",
        d.rows("select id from transform_definitions where target_table = 'public.j'")
            .await[0]
            .trim_matches(|c| c == '(' || c == ')')
    );
    assert_eq!(
        d.rows(&shown("public.c")).await,
        std::slice::from_ref(&padded)
    );
    assert_eq!(
        d.rows(&shown("public.j")).await,
        std::slice::from_ref(&padded)
    );
    assert_eq!(d.rows(&shown(&r)).await, std::slice::from_ref(&padded));
    assert_eq!(verdict(&trellis, "public.c").await, "Converged");

    // What <= 0.4.x left behind: the same value, without its blanks.
    d.ctl
        .batch_execute(&format!(
            "update public.c set code = 'c12'; \
             update {r} set code = 'c12'; update public.j set code = 'c12'"
        ))
        .await
        .expect("trim the copies by hand");
    assert_ne!(verdict(&trellis, "public.c").await, "Converged");
    // The 1-1 `JOIN` audit renders by `::text` on this branch and can't see the
    // trim; #2533 teaches it to, so the `JOIN` is not asserted here.

    trellis
        .request_backfill("public.a")
        .await
        .expect("request a rebuild");
    trellis::staging::build::settle_builds(d.pool()).await;
    d.settle().await;
    for table in ["public.c", "public.j", &r] {
        assert_eq!(
            d.rows(&shown(table)).await,
            std::slice::from_ref(&padded),
            "{table}"
        );
    }
    assert_eq!(verdict(&trellis, "public.c").await, "Converged");
    trellis.shutdown().await.expect("shutdown");
}
