// The OrderRouter suite, living in ccxt-base rather than in the ti-rust test crate.
//
// It is here for one practical reason: ti-rust links the whole generated surface
// (104 typed REST wrappers, 76 WS ones), and building that needs more memory
// than some development machines have — it OOM-kills at link time on a 16 GB
// box, the same way the Go test binary does. The suite exercises nothing but
// `Value` and `OrderRouter`, both of which live in THIS crate, so putting it
// here makes it runnable with `cargo test -p ccxt-base` in about a minute
// without the generated venues.
//
// `run()` is public so `ti-rust --orderRouterTests` drives exactly the same
// checks in CI, alongside the other five ports. One harness, two entry points —
// a second copy is how the two would drift.

// OrderRouter — the sixth port's half of the cross-language contract.
//
// The class is hand-written in six languages; `ts/src/test/base/fixtures/
// orderRouter.json` is what stops them drifting. This file runs that fixture in
// Rust. A case that passes in TypeScript, Python, PHP, C# and Go and fails here
// means THIS port is wrong — that is the whole reason for running the same table
// six times rather than trusting six readings of the same spec.

use std::borrow::Cow;
use crate::order_router::{OrderRouter, MAX_EXECUTED_PLAN_IDS, NO_CAP, TOLERANCE};
use crate::value::{HashMap, Value};

/// Every router in this suite trades through the stub venue below.
type Router = OrderRouter<StubVenue>;

fn fixture() -> Result<Value, String> {
    // From this crate's manifest dir: rust/ccxt-base -> repo root.
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../ts/src/test/base/fixtures/orderRouter.json"
    );
    let raw = std::fs::read_to_string(path)
        .map_err(|e| format!("reading the shared fixture at {path}: {e}"))?;
    let parsed: serde_json::Value =
        serde_json::from_str(&raw).map_err(|e| format!("parsing the shared fixture: {e}"))?;
    Ok(Value::from_json(&parsed))
}

fn router() -> Result<Router, String> {
    let mut config = HashMap::new();
    config.insert("apiKey".to_string(), Value::Str("test-key".to_string().into()));
    Router::new(&Value::Map(config)).map_err(|e| e.to_string())
}

fn section(fixture: &Value, name: &str) -> Result<Value, String> {
    match fixture.as_map().and_then(|m| m.get(name)) {
        Some(found) => Ok(found.clone()),
        None => Err(format!("the shared fixture has no `{name}` section")),
    }
}

fn cases(fixture: &Value, name: &str) -> Result<Vec<Value>, String> {
    match section(fixture, name)? {
        Value::Arr(items) if !items.is_empty() => Ok(items.as_ref().clone()),
        Value::Arr(_) => Err(format!("the fixture's `{name}` section is empty")),
        _ => Err(format!("the fixture's `{name}` section is not an array")),
    }
}

fn named(fixture: &Value, section_name: &str, key: &str) -> Result<Value, String> {
    let holder = section(fixture, section_name)?;
    match holder.as_map().and_then(|m| m.get(key)) {
        Some(found) => Ok(found.clone()),
        None => Err(format!("`{section_name}` has no entry named `{key}`")),
    }
}

fn text(container: &Value, key: &str) -> String {
    match container.as_map().and_then(|m| m.get(key)) {
        Some(Value::Str(s)) => s.to_string(),
        _ => String::new(),
    }
}

fn at<'a>(container: &'a Value, key: &str) -> Option<&'a Value> {
    container.as_map().and_then(|m| m.get(key))
}

/// The same relative comparison the other five ports use: floating point cannot
/// be compared exactly across six languages' arithmetic, and an absolute epsilon
/// is wrong at both ends of the magnitude range a price can take.
fn numbers_match(a: f64, b: f64) -> bool {
    if a == b {
        return true;
    }
    if !a.is_finite() || !b.is_finite() {
        // An infinity only ever matches itself. Without this the relative
        // comparison below reads Infinity <= Infinity as a match, and an
        // infinite value passes against ANY expectation — which is exactly how
        // a number grammar that overflows would slip past the numberCases table.
        return false;
    }
    let mut scale = 1.0f64;
    if a.abs() > scale {
        scale = a.abs();
    }
    if b.abs() > scale {
        scale = b.abs();
    }
    (a - b).abs() <= TOLERANCE * scale
}

fn as_number(value: &Value) -> Option<f64> {
    match value {
        Value::Int(n) => Some(*n as f64),
        Value::Float(n) => Some(*n),
        _ => None,
    }
}

/// Compares an actual structure against the fixture's expectation, in BOTH
/// directions: a missing field and an invented field are both drift.
fn assert_matches(actual: &Value, expected: &Value, whereat: &str) -> Result<(), String> {
    match expected {
        Value::Arr(expected_items) => {
            let actual_items = match actual {
                Value::Arr(items) => items,
                other => return Err(format!("{whereat}: expected an array, got {other:?}")),
            };
            if actual_items.len() != expected_items.len() {
                return Err(format!(
                    "{whereat}: array length — expected {}, got {}",
                    expected_items.len(),
                    actual_items.len()
                ));
            }
            for (i, expected_item) in expected_items.iter().enumerate() {
                assert_matches(&actual_items[i], expected_item, &format!("{whereat}[{i}]"))?;
            }
            Ok(())
        }
        Value::Dict(expected_map) => {
            let actual_map = match actual {
                Value::Dict(map) => map,
                other => return Err(format!("{whereat}: expected an object, got {other:?}")),
            };
            let mut expected_keys: Vec<&String> = expected_map.keys().collect();
            let mut actual_keys: Vec<&String> = actual_map.keys().collect();
            expected_keys.sort();
            actual_keys.sort();
            if expected_keys != actual_keys {
                return Err(format!(
                    "{whereat}: key set — expected {expected_keys:?}, got {actual_keys:?}"
                ));
            }
            for key in expected_keys {
                assert_matches(
                    actual_map.get(key).unwrap_or(&Value::Null),
                    expected_map.get(key).unwrap_or(&Value::Null),
                    &format!("{whereat}.{key}"),
                )?;
            }
            Ok(())
        }
        _ => {
            if let Some(expected_number) = as_number(expected) {
                let actual_number = as_number(actual).ok_or_else(|| {
                    format!("{whereat}: expected the number {expected_number}, got {actual:?}")
                })?;
                if !numbers_match(actual_number, expected_number) {
                    return Err(format!(
                        "{whereat}: expected {expected_number}, got {actual_number}"
                    ));
                }
                return Ok(());
            }
            if actual != expected {
                return Err(format!("{whereat}: expected {expected:?}, got {actual:?}"));
            }
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------
// the shared fixture — the cross-language contract
// ---------------------------------------------------------------------------

fn fixture_build_execution_plan(r: &Router, f: &Value) -> Result<(), String> {
    for test_case in cases(f, "planCases")? {
        let route = named(f, "routes", &text(&test_case, "route"))?;
        let options = at(&test_case, "options").cloned().unwrap_or(Value::Null);
        let plan = r.build_execution_plan(&route, &options).map_err(|e| e.to_string())?;
        let expected = at(&test_case, "expected").cloned().unwrap_or(Value::Null);
        assert_matches(&plan, &expected, &format!("planCase {}", text(&test_case, "id")))?;
    }
    Ok(())
}

fn fixture_plan_is_deterministic(r: &Router, f: &Value) -> Result<(), String> {
    for test_case in cases(f, "planCases")? {
        let route = named(f, "routes", &text(&test_case, "route"))?;
        let options = at(&test_case, "options").cloned().unwrap_or(Value::Null);
        let before = serde_json::to_string(&route.to_json()).map_err(|e| e.to_string())?;
        let first = r.build_execution_plan(&route, &options).map_err(|e| e.to_string())?;
        let second = r.build_execution_plan(&route, &options).map_err(|e| e.to_string())?;
        let id = text(&test_case, "id");
        assert_matches(&second, &first, &format!("planCase {id} repeated"))?;
        let after = serde_json::to_string(&route.to_json()).map_err(|e| e.to_string())?;
        if before != after {
            return Err(format!("planCase {id}: the route was mutated"));
        }
    }
    Ok(())
}

fn fixture_check_execution_plan_safety(r: &Router, f: &Value) -> Result<(), String> {
    for test_case in cases(f, "safetyCases")? {
        let route = named(f, "routes", &text(&test_case, "route"))?;
        let markets = named(f, "marketSets", &text(&test_case, "markets"))?;
        let plan_options = at(&test_case, "planOptions").cloned().unwrap_or(Value::Null);
        let options = at(&test_case, "options").cloned().unwrap_or(Value::Null);
        let plan = r.build_execution_plan(&route, &plan_options).map_err(|e| e.to_string())?;
        let violations = r.check_execution_plan_safety(&plan, &markets, &options);
        let expected = at(&test_case, "expected").cloned().unwrap_or(Value::Null);
        assert_matches(
            &Value::List(violations),
            &expected,
            &format!("safetyCase {}", text(&test_case, "id")),
        )?;
    }
    Ok(())
}

fn fixture_reconcile_execution_step(r: &Router, f: &Value) -> Result<(), String> {
    for test_case in cases(f, "reconcileCases")? {
        // A case names either a route to plan from, or a plan written out in
        // full — the latter is how a plan with field types no builder produces
        // (an int hopIndex on one step and a float on the next) gets covered.
        let plan = if at(&test_case, "plan").is_some() {
            named(f, "plans", &text(&test_case, "plan"))?
        } else {
            let route = named(f, "routes", &text(&test_case, "route"))?;
            let plan_options = at(&test_case, "planOptions").cloned().unwrap_or(Value::Null);
            r.build_execution_plan(&route, &plan_options).map_err(|e| e.to_string())?
        };
        let step_index = r.number_at(&test_case, "stepIndex", 0.0) as i64;
        let realised_out = r.number_at(&test_case, "realisedOut", 0.0);
        let verdict = r
            .reconcile_execution_step(&plan, step_index, realised_out)
            .map_err(|e| e.to_string())?;
        let expected = at(&test_case, "expected").cloned().unwrap_or(Value::Null);
        assert_matches(&verdict, &expected, &format!("reconcileCase {}", text(&test_case, "id")))?;
    }
    Ok(())
}

fn fixture_reconcile_sequence(r: &Router, f: &Value) -> Result<(), String> {
    // reconcile_execution_step is pure and cannot remember across calls, so a
    // hop's cumulative shortfall lives on the steps themselves — written by
    // apply_resize. That interaction is only visible across a SEQUENCE of calls,
    // which reconcileCases (one call each) cannot express, and it is exactly
    // where the six ports could silently disagree.
    for test_case in cases(f, "reconcileSequenceCases")? {
        let id = text(&test_case, "id");
        let mut steps: Vec<Value> = match at(&test_case, "steps") {
            Some(Value::Arr(items)) => items.as_ref().clone(),
            _ => return Err(format!("reconcileSequenceCase {id}: no steps")),
        };
        let tolerance = r.number_at(&test_case, "reconcileToleranceRatio", 0.0);
        let calls = match at(&test_case, "calls") {
            Some(Value::Arr(items)) => items.as_ref().clone(),
            _ => Vec::new(),
        };
        let expected_scales = match at(&test_case, "expectedScales") {
            Some(Value::Arr(items)) => items.as_ref().clone(),
            _ => Vec::new(),
        };
        for (index, call) in calls.iter().enumerate() {
            // The plan is rebuilt from the working steps on every call, exactly
            // as execute does — PHP copies arrays on assignment, so a plan built
            // once outside this loop would mean six ports running six different
            // tests.
            let mut plan = HashMap::new();
            plan.insert("steps".to_string(), Value::List(steps.clone()));
            plan.insert("reconcileToleranceRatio".to_string(), Value::Float(tolerance));
            let plan = Value::Map(plan);
            let step_index = r.number_at(call, "stepIndex", 0.0) as i64;
            let realised_out = r.number_at(call, "realisedOut", 0.0);
            let reconciliation = r
                .reconcile_execution_step(&plan, step_index, realised_out)
                .map_err(|e| e.to_string())?;
            let scale = r.number_at(&reconciliation, "scale", f64::NAN);
            let expected = as_number(&expected_scales[index]).unwrap_or(f64::NAN);
            if !numbers_match(scale, expected) {
                return Err(format!(
                    "reconcileSequenceCase {id} call {index}: scale — expected {expected}, got {scale}"
                ));
            }
            r.apply_resize(&mut steps, &reconciliation);
        }
        let expected_amounts = match at(&test_case, "expectedAmounts") {
            Some(Value::Arr(items)) => items.as_ref().clone(),
            _ => Vec::new(),
        };
        for (index, step) in steps.iter().enumerate() {
            let amount = r.number_at(step, "amount", f64::NAN);
            let expected = as_number(&expected_amounts[index]).unwrap_or(f64::NAN);
            if !numbers_match(amount, expected) {
                return Err(format!(
                    "reconcileSequenceCase {id} step {index}: amount — expected {expected}, got {amount}"
                ));
            }
        }
    }
    Ok(())
}

fn fixture_build_unwind_plan(r: &Router, f: &Value) -> Result<(), String> {
    for test_case in cases(f, "unwindCases")? {
        let report = named(f, "reports", &text(&test_case, "report"))?;
        let unwind = r.build_unwind_plan(&report);
        let expected = at(&test_case, "expected").cloned().unwrap_or(Value::Null);
        assert_matches(&unwind, &expected, &format!("unwindCase {}", text(&test_case, "id")))?;
    }
    Ok(())
}

fn fixture_number_at(r: &Router, f: &Value) -> Result<(), String> {
    // Every port hand-implements JavaScript's parseFloat prefix grammar rather
    // than calling its own parser, because every language's own parser disagrees
    // with the others somewhere. These cases are the contract: a cap read as
    // 1234.5 in one language and 1 in another is a cap that silently disappears,
    // and this table is what stops that shipping green.
    for test_case in cases(f, "numberCases")? {
        let container = at(&test_case, "container").cloned().unwrap_or(Value::Null);
        let key = text(&test_case, "key");
        let default_value = r.number_at(&test_case, "default", 0.0);
        let actual = r.number_at(&container, &key, default_value);
        let expected = at(&test_case, "expected")
            .and_then(as_number)
            .ok_or_else(|| format!("numberCase {}: no expected number", text(&test_case, "id")))?;
        if !numbers_match(actual, expected) {
            return Err(format!(
                "numberCase {}: expected {expected}, got {actual}",
                text(&test_case, "id")
            ));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// invariants, asserted directly rather than through the fixture
// ---------------------------------------------------------------------------

fn config_with(entries: &[(&str, Value)]) -> Value {
    let mut config = HashMap::new();
    for (key, value) in entries {
        config.insert((*key).to_string(), value.clone());
    }
    Value::Map(config)
}

#[cfg(test)]
#[tokio::test]
async fn order_router_denies_raw_http_before_connecting() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new(&config_with(&[
        ("baseUrl", Value::Str(base_url.clone().into())),
        ("allowRawHttp", Value::Bool(false)),
        ("timeoutMs", Value::Int(500)),
    ]))
    .unwrap();

    let assert_no_connection = || {
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    };
    let health = router.fetch_health().await;
    assert_no_connection();
    assert!(health.unwrap_err().is("PermissionDenied"));

    let post = router
        .request(&format!("{base_url}/route"), "POST", &Value::Null, "")
        .await;
    assert_no_connection();
    assert!(post.unwrap_err().is("PermissionDenied"));

    let params = config_with(&[("amountIn", Value::Int(10))]);
    let mut on_route = |_: &Value| panic!("拒绝握手时不应收到路由帧");
    let watch = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        router.watch_route("USDT", "BTC", &params, &mut on_route),
    )
    .await;
    assert_no_connection();
    assert!(watch.unwrap().unwrap_err().is("PermissionDenied"));
}

#[cfg(test)]
#[test]
fn order_router_rejects_invalid_raw_http_policy() {
    for value in [Value::Null, Value::Str("false".into())] {
        assert!(matches!(
            Router::new(&config_with(&[("allowRawHttp", value)])),
            Err(error) if error.is("BadRequest")
        ));
    }
}

#[cfg(test)]
#[tokio::test]
async fn order_router_does_not_follow_http_redirects_by_default() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let target = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    target.set_nonblocking(true).unwrap();
    let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router = Router::new(&config_with(&[
        (
            "baseUrl",
            Value::Str(format!("http://{}", origin.local_addr().unwrap()).into()),
        ),
        ("timeoutMs", Value::Int(1000)),
    ]))
    .unwrap();
    let target_addr = target.local_addr().unwrap();
    let body = r#"{"error":"redirect from origin"}"#;
    let serve_origin = async {
        let (stream, _) = origin.accept().await.unwrap();
        let mut stream = BufReader::new(stream);
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        assert_eq!(line, "GET /health HTTP/1.1\r\n");
        loop {
            line.clear();
            assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
        }
        let response = format!(
            "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{target_addr}/target\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream
            .get_mut()
            .write_all(response.as_bytes())
            .await
            .unwrap();
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        tokio::join!(router.fetch_health(), serve_origin)
    })
    .await
    .unwrap();
    assert_eq!(
        target.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    let error = result.unwrap_err();
    assert!(error.is("ExchangeError"));
    assert!(error.to_string().contains("redirect from origin"));
}

/// Serves exactly one HTTP request on a loopback port and hands back the raw request
/// head, so a test can read the headers `request` really sent. Local to the process:
/// nothing leaves the machine.
fn capture_one_request(r: &Router) -> Result<String, String> {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
    let address = listener.local_addr().map_err(|e| e.to_string())?;
    let server = std::thread::spawn(move || -> String {
        let mut head = Vec::new();
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buffer = [0u8; 1024];
            while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                match stream.read(&mut buffer) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => head.extend_from_slice(&buffer[..n]),
                }
            }
            let body = "{\"status\":\"ok\"}";
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(reply.as_bytes());
        }
        String::from_utf8_lossy(&head).to_string()
    });
    let url = format!("http://{address}/health");
    block_on(r.request(&url, "GET", &Value::Null, "")).map_err(|e| e.to_string())?;
    server.join().map_err(|_| "the loopback server panicked".to_string())
}

/// Like `capture_one_request`, but for the stream handshake: the loopback server reads the
/// upgrade request and refuses it, so `watch_route` errors after the headers were sent.
fn capture_stream_handshake(r: &Router) -> Result<String, String> {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
    let address = listener.local_addr().map_err(|e| e.to_string())?;
    let server = std::thread::spawn(move || -> String {
        let mut head = Vec::new();
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buffer = [0u8; 1024];
            while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                match stream.read(&mut buffer) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => head.extend_from_slice(&buffer[..n]),
                }
            }
            let _ = stream.write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        }
        String::from_utf8_lossy(&head).to_string()
    });
    let streamer = Router::new(&config_with(&[
        ("baseUrl", Value::Str(format!("http://{address}").into())),
        ("userAgent", Value::Str(r.user_agent().to_string().into())),
    ]))
    .map_err(|e| e.to_string())?;
    let mut params = HashMap::new();
    params.insert("amountIn".to_string(), Value::Float(10.0));
    let mut stop = |_: &Value| "stop".to_string();
    if block_on(streamer.watch_route("USDT", "BTC", &Value::Map(params), &mut stop)).is_ok() {
        return Err("the refused upgrade surfaces as an error".to_string());
    }
    server.join().map_err(|_| "the loopback server panicked".to_string())
}

fn header_line(head: &str, name: &str) -> String {
    let prefix = format!("{}:", name.to_lowercase());
    for line in head.split("\r\n") {
        if line.to_lowercase().starts_with(&prefix) {
            return line[prefix.len()..].trim().to_string();
        }
    }
    String::new()
}

fn user_agent_is_sent_only_when_configured() -> Result<(), String> {
    // the default leaves reqwest's own behaviour alone (it sends no User-Agent at all),
    // never a blank or custom one
    let plain = Router::new(&config_with(&[])).map_err(|e| e.to_string())?;
    if !plain.user_agent().is_empty() {
        return Err("no User-Agent override by default".to_string());
    }
    let head = capture_one_request(&plain)?;
    if header_line(&head, "User-Agent") != "" {
        return Err(format!("the default request sends no custom User-Agent, got {head:?}"));
    }
    let configured = Router::new(&config_with(&[("userAgent", Value::Str("ccxt-mcp/1.0.0 (ccxt 4.0.0)".into()))]))
        .map_err(|e| e.to_string())?;
    if configured.user_agent() != "ccxt-mcp/1.0.0 (ccxt 4.0.0)" {
        return Err("the configured userAgent is stored".to_string());
    }
    let head = capture_one_request(&configured)?;
    if header_line(&head, "User-Agent") != "ccxt-mcp/1.0.0 (ccxt 4.0.0)" {
        return Err(format!("the configured userAgent is sent, got {head:?}"));
    }
    let handshake = capture_stream_handshake(&configured)?;
    if header_line(&handshake, "User-Agent") != "ccxt-mcp/1.0.0 (ccxt 4.0.0)" {
        return Err(format!("the configured userAgent is sent on the stream handshake, got {handshake:?}"));
    }
    Ok(())
}

fn capped_client(cap: f64) -> Result<Router, String> {
    let config = config_with(&[
        ("apiKey", Value::Str("k".into())),
        ("maxNotionalUsd", Value::Float(cap)),
    ]);
    Router::new(&config).map_err(|e| e.to_string())
}

fn constructor_guards() -> Result<(), String> {
    // The service dropped API keys in favour of per-IP rate limiting, so an empty
    // key is the normal case and must construct. A key supplied anyway is CARRIED,
    // not ignored: a deployment fronting the router with its own auth still works.
    let keyless = Router::new(&config_with(&[])).map_err(|e| e.to_string())?;
    if !keyless.api_key().is_empty() {
        return Err("a keyless client holds an empty apiKey".to_string());
    }
    let keyed = Router::new(&config_with(&[("apiKey", Value::Str("still-works".into()))]))
        .map_err(|e| e.to_string())?;
    if keyed.api_key() != "still-works" {
        return Err("a supplied apiKey is carried, not dropped".to_string());
    }
    // No ceiling. A caller trading thousands is using this correctly, and the
    // class does not get to decide otherwise — the old hard 25 USD limit came
    // from this repository's own live-test safety rule, which is not a rule
    // about anyone's money.
    let large = capped_client(250000.0)?;
    if !numbers_match(large.max_notional_usd(), 250000.0) {
        return Err(format!(
            "a large cap is honoured exactly, not clamped, got {}",
            large.max_notional_usd()
        ));
    }
    let small = capped_client(0.05)?;
    if !numbers_match(small.max_notional_usd(), 0.05) {
        return Err("cents are a legitimate trade size".to_string());
    }
    // The default is NO cap.
    let standard = Router::new(&config_with(&[("apiKey", Value::Str("k".into()))]))
        .map_err(|e| e.to_string())?;
    if !numbers_match(standard.max_notional_usd(), NO_CAP) || !numbers_match(NO_CAP, 0.0) {
        return Err(format!(
            "the default is NO_CAP, which is 0, got {}",
            standard.max_notional_usd()
        ));
    }
    // 0 is the explicit spelling of "no cap"; a negative value is a typo, and
    // silently ignoring it would leave the caller believing a guardrail is in
    // place.
    if !numbers_match(capped_client(0.0)?.max_notional_usd(), 0.0) {
        return Err("0 is the explicit spelling of no cap".to_string());
    }
    let negative = config_with(&[
        ("apiKey", Value::Str("k".into())),
        ("maxNotionalUsd", Value::Float(-1.0)),
    ]);
    match Router::new(&negative) {
        Ok(_) => return Err("a negative cap is refused, not ignored".to_string()),
        Err(e) if e.is("BadRequest") => {}
        Err(e) => return Err(format!("a negative cap is a BadRequest, got {e}")),
    }
    // Trailing slashes are stripped so the url is built the same way in six
    // languages.
    let slashed = config_with(&[
        ("apiKey", Value::Str("k".into())),
        ("baseUrl", Value::Str("https://example.test/router///".into())),
    ]);
    let client = Router::new(&slashed).map_err(|e| e.to_string())?;
    if client.base_url() != "https://example.test/router" {
        return Err(format!("trailing slashes are stripped, got {}", client.base_url()));
    }
    Ok(())
}

// The fixture runner and its cases share the same fixture and fake venue helpers.
include!("order_router_selftest/plan.rs");
include!("order_router_selftest/routing.rs");
include!("order_router_selftest/suite.rs");
include!("order_router_selftest/venue.rs");
include!("order_router_selftest/execution.rs");
