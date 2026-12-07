//! Prometheus text exposition on the existing control listener. Pool names are
//! validated identifiers. Workers, addresses and route IDs are never labels.
use crate::rpc;
use axum::{
    http::{HeaderMap, StatusCode, header},
    response::IntoResponse,
    routing::get,
};
use std::{
    fmt::{Display, Write},
    sync::Arc,
};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;
use tonic::{
    metadata::{Ascii, MetadataValue},
    service::Routes,
};

pub(crate) fn routes<F>(grpc: Routes, auth: Option<MetadataValue<Ascii>>, read: F) -> Routes
where
    F: Fn() -> String + Send + Sync + 'static,
{
    let read = Arc::new(read);
    let slot = Arc::new(Semaphore::new(1));
    let handler = get(move |headers: HeaderMap| {
        let authorized = auth.as_ref().is_none_or(|t| {
            headers
                .get(header::AUTHORIZATION)
                .is_some_and(|v| bool::from(t.as_encoded_bytes().ct_eq(v.as_bytes())))
        });
        let read = read.clone();
        let slot = slot.clone();
        async move {
            if !authorized {
                return StatusCode::UNAUTHORIZED.into_response();
            }
            let Ok(permit) = slot.try_acquire_owned() else {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            };
            match tokio::task::spawn_blocking(move || {
                let _permit = permit;
                read()
            })
            .await
            {
                Ok(body) => (
                    [(
                        header::CONTENT_TYPE,
                        "text/plain; version=0.0.4; charset=utf-8",
                    )],
                    body,
                )
                    .into_response(),
                Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
            }
        }
    });
    grpc.into_axum_router().route("/metrics", handler).into()
}
fn sample(out: &mut String, pool: &str, name: &str, value: impl Display) {
    writeln!(out, "stratum_pool_{name}{{pool=\"{pool}\"}} {value}").unwrap();
}
fn admission(out: &mut String, pool: &str, s: &rpc::AdmissionStatus) {
    sample(out, pool, "reserved_connections", s.live_slots);
    sample(out, pool, "reserved_hps", &s.reserved_hps);
    sample(out, pool, "route_denials_total", s.denied_routes);
    sample(out, pool, "dial_denials_total", s.denied_dials);
    sample(out, pool, "traffic_denials_total", s.denied_traffic);
    sample(out, pool, "dial_grants_total", s.granted_dials);
}
fn histogram(out: &mut String, pool: &str, name: &str, h: &rpc::DurationHistogram) {
    for b in &h.buckets {
        writeln!(
            out,
            "{name}_bucket{{pool=\"{pool}\",le=\"{}\"}} {}",
            b.upper_micros as f64 / 1e6,
            b.cumulative_count
        )
        .unwrap();
    }
    writeln!(
        out,
        "{name}_bucket{{pool=\"{pool}\",le=\"+Inf\"}} {}",
        h.count
    )
    .unwrap();
    writeln!(out, "{name}_sum{{pool=\"{pool}\"}} {}", h.sum_seconds).unwrap();
    writeln!(out, "{name}_count{{pool=\"{pool}\"}} {}", h.count).unwrap();
}

pub(crate) fn relay(s: &rpc::Telemetry) -> String {
    let mut out = String::from(
        "# HELP stratum_pool_unresolved_submits_total Submit attempts abandoned without a conclusive response; native V2 counts outstanding at connection close.\n# TYPE stratum_pool_unresolved_submits_total counter\n",
    );
    for p in &s.pools {
        sample(&mut out, &p.name, "sessions", p.sessions);
        sample(
            &mut out,
            &p.name,
            "unresolved_submits_total",
            p.unresolved_submits,
        );
        sample(
            &mut out,
            &p.name,
            "handoffs_completed_total",
            p.handoffs_completed,
        );
        sample(
            &mut out,
            &p.name,
            "handoffs_abandoned_total",
            p.handoffs_abandoned,
        );
        sample(&mut out, &p.name, "estimated_hps", p.rate_hps);
        sample(
            &mut out,
            &p.name,
            "accepted_shares_total",
            p.accepted_shares,
        );
        sample(
            &mut out,
            &p.name,
            "rejected_shares_total",
            p.rejected_shares,
        );
        sample(&mut out, &p.name, "tcp_attempts_total", p.tcp_dial_attempts);
        sample(
            &mut out,
            &p.name,
            "local_dial_denials_total",
            p.local_dial_refusals,
        );
        sample(
            &mut out,
            &p.name,
            "cluster_dial_denials_total",
            p.cluster_dial_refusals,
        );
        sample(&mut out, &p.name, "failures_total", p.failures);
        if let Some(v) = &p.admission {
            admission(&mut out, &p.name, v);
        }
    }
    let submit = "stratum_pool_v1_submit_response_seconds";
    writeln!(out, "# HELP {submit} Time from a flushed V1 submit to its matched upstream response.\n# TYPE {submit} histogram").unwrap();
    for p in &s.pools {
        if let Some(h) = &p.v1_submit_response {
            histogram(&mut out, &p.name, submit, h);
        }
    }
    let handoff = "stratum_pool_handoff_activation_seconds";
    writeln!(out, "# HELP {handoff} Time from queueing a handoff to activation of its destination route.\n# TYPE {handoff} histogram").unwrap();
    for p in &s.pools {
        if let Some(h) = &p.handoff_activation {
            histogram(&mut out, &p.name, handoff, h);
        }
    }
    out
}
pub(crate) fn fleet(s: &rpc::FleetStatus) -> String {
    let mut out = format!(
        "stratum_fleet_nodes {}\nstratum_fleet_reports_total {}\nstratum_fleet_issued_moves_total {}\nstratum_fleet_expired_nodes_total {}\nstratum_fleet_last_plan_seconds {}\n",
        s.nodes.len(),
        s.reports,
        s.issued_moves,
        s.expired_nodes,
        s.last_plan_us as f64 / 1e6
    );
    writeln!(
        out,
        "stratum_fleet_admission_warmup_seconds {}",
        s.admission_warmup_ms as f64 / 1000.0
    )
    .unwrap();
    for p in &s.pools {
        sample(&mut out, &p.name, "estimated_hps", p.actual_hps);
        sample(&mut out, &p.name, "projected_hps", p.projected_hps);
        if let Some(target) = p.target_hps {
            sample(&mut out, &p.name, "target_hps", target);
        }
        if let Some(v) = &p.admission {
            admission(&mut out, &p.name, v);
        }
    }
    out
}
