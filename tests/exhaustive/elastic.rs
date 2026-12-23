//! Yang et al., SIGCOMM '18, section 3.1: an unflagged resident's votes are its
//! exact size, and any other mass is read from the Count-Min light part, which
//! never reads low. So no estimate is below the truth.

use crate::support::{count_of, each_stream, each_tuple};
use asap_sketchlib::ElasticSketch;
use asap_sketchlib::octo::{ElasticOctoPlan, OctoAggregator, OctoPlan, OctoWorker};
use asap_sketchlib::octo_delta::OctoThreshold;

const FLOWS: usize = 3;

fn check(sketch: &ElasticSketch, stream: &[usize], context: impl Fn() -> String) {
    for flow in 0..FLOWS {
        let got = sketch.estimate(flow.to_string());
        let truth = count_of(stream, flow) as i32;
        assert!(
            got >= truth,
            "{} {stream:?} flow {flow}: {got} for {truth}",
            context()
        );
    }
}

/// One heavy bucket, so every flow contests it, on every stream and split.
#[test]
fn no_stream_or_split_reads_a_flow_low() {
    let fed = |stream: &[usize]| {
        let mut sketch = ElasticSketch::with_heavy_and_light(1, 2, 16);
        stream
            .iter()
            .for_each(|flow| sketch.update(flow.to_string()));
        sketch
    };
    each_stream(FLOWS, 9, |stream| {
        check(&fed(stream), stream, || "one sketch".into());
        for cut in 0..=stream.len() {
            let mut merged = fed(&stream[..cut]);
            merged.merge(&fed(&stream[cut..]));
            check(&merged, stream, || format!("cut {cut}"));
        }
    });
}

/// The estimates of an OctoSketch parent fed by two workers, arrival `i` going
/// to worker `route[i]`.
fn check_octo(threshold: u32, spanning: bool, stream: &[usize], route: &[usize]) {
    let plan = ElasticOctoPlan::with_threshold(1, 2, 16, OctoThreshold::new(threshold));
    let mut parent = plan.aggregator();
    if spanning {
        parent.flows_span_workers();
    }
    let mut workers = [plan.worker(0), plan.worker(1)];
    for (flow, &to) in stream.iter().zip(route) {
        workers[to].process(&flow.to_string(), &mut |delta| parent.apply(delta));
    }
    for worker in &mut workers {
        worker.flush(&mut |delta| parent.apply(delta));
    }
    check(&parent.sketch, stream, || {
        format!("threshold {threshold} route {route:?}")
    });
}

/// The same for a parent whose workers may share a flow, on every stream and
/// every routing of its arrivals.
#[test]
fn no_routing_of_arrivals_reads_a_flow_low() {
    for threshold in 1..=3 {
        each_stream(FLOWS, 6, |stream| {
            each_tuple(2, stream.len(), |route| {
                check_octo(threshold, true, stream, route)
            });
        });
    }
}

/// The same for a parent whose every flow stays on one worker.
#[test]
fn no_routing_of_flows_reads_a_flow_low() {
    for threshold in 1..=3 {
        each_stream(FLOWS, 9, |stream| {
            each_tuple(2, FLOWS, |home| {
                let route: Vec<usize> = stream.iter().map(|&flow| home[flow]).collect();
                check_octo(threshold, false, stream, &route);
            });
        });
    }
}
