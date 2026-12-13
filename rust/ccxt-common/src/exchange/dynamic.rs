/// Normalize a TS dynamic method name for the generated Rust dispatch table.
///
/// Must stay byte-identical to the transpiler's `toSnakeCase`
/// (`build/rustTranspiler.ts`) and to `Exchange::to_snake_case` (which names
/// the implicit-API entries `call_dynamic`'s fall-through looks up) — it is the
/// only thing deciding whether a paginated `this[method](...)` re-entry lands
/// on a dispatch arm. `method_name_snake_case_tests` pins all three.
///
/// A name that is not a `Value::Str` (or is empty) is a hard bug: TS
/// `this[name](...)` always indexes with a string. Returning `""` here would
/// resolve to no dispatch arm and no implicit endpoint, so `call_dynamic`
/// would hand back `Value::Null` and the caller would silently see an empty
/// page instead of an error — exactly the failure this PR set out to remove.
/// Panic instead, mirroring the TS `TypeError: this[method] is not a function`
/// (the transpiled try/catch turns it back into a catchable error).
pub fn method_name_to_snake_case(name: &Value) -> String {
    let name = match name {
        Value::Str(name) if !name.is_empty() => name,
        _ => panic!(
            "{}",
            crate::exchange_errors::not_supported(format!(
                "dynamic method dispatch requires a non-empty string method name, got {name:?}"
            )),
        ),
    };
    let chars: Vec<char> = name.chars().collect();
    let mut out = String::with_capacity(name.len() + 4);
    for (i, &c) in chars.iter().enumerate() {
        if c.is_ascii_uppercase() {
            let lower_before = i > 0
                && (chars[i - 1].is_ascii_lowercase() || chars[i - 1].is_ascii_digit());
            let acronym_end = i > 0 && chars[i - 1].is_ascii_uppercase()
                && chars.get(i + 1).map(|next| next.is_ascii_lowercase()).unwrap_or(false);
            if lower_before || acronym_end {
                out.push('_');
            }
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}

/// Wraps a `call_dynamic` re-entry that MUST resolve. `call_dynamic_base`'s
/// `_` arm returns `Value::Null` for a name that is neither a dispatch arm nor
/// an implicit-API endpoint — fine for an optional probe, but a dynamic
/// re-entry from `fetchPaginatedCall*` / `fetchWebEndpoint` would then hand the
/// caller an empty page instead of an error. That arm records the miss on
/// `internals.dynamic_dispatch_miss`; this raises it as a loud `NotSupported`,
/// the way `call_method` used to fail, so a dispatch regression surfaces as an
/// error rather than as null data (review on #30385).
pub trait CallDynamicChecked: crate::exchange_generated::ExchangeBase {
    fn call_dynamic_checked(&mut self, name: Value, args: Vec<Value>) -> impl ::std::future::Future<Output = Value> + Send { async move {
        let snake = method_name_to_snake_case(&name);
        // Clear first: a miss recorded by an unrelated earlier probe must not
        // be attributed to this call.
        self.internals.dynamic_dispatch_miss = None;
        let out = self.call_dynamic(&snake, args).await;
        // Only OUR name counts — a nested optional probe inside the dispatched
        // method legitimately misses and must stay silent.
        if self.internals.dynamic_dispatch_miss.as_deref() == Some(snake.as_str()) {
            self.internals.dynamic_dispatch_miss = None;
            panic!(
                "{}",
                crate::exchange_errors::not_supported(format!(
                    "{} dynamic method {snake}() resolved to no dispatch arm and no implicit API endpoint",
                    crate::runtime::stringify_param(&self.id),
                )),
            );
        }
        out
    } }
}

impl<T: crate::exchange_generated::ExchangeBase> CallDynamicChecked for T {}

/// Every exchange (blanket over `ExchangeBase`): the typed unified methods come from
/// `ExchangeBase` / `ExchangeRuntime`, so code over any venue is `fn f<E: TypedExchange>(ex: &mut E)`.
pub trait TypedExchange: crate::exchange_generated::ExchangeBase + ExchangeRuntime {
    /// A unified method by snake_case name (any unified method or implicit endpoint),
    /// decoded into its typed return, e.g. `call::<Ticker>("fetch_ticker", args)`.
    fn call<R: crate::types::FromRaw + Send>(&mut self, method: &str, args: Vec<Value>) -> impl ::std::future::Future<Output = Result<R>> + Send { async move {
        Ok(R::from_raw(crate::runtime::call_typed(crate::exchange_generated::ExchangeBase::call_dynamic(self, method, args)).await?))
    } }
}

impl<T: crate::exchange_generated::ExchangeBase> TypedExchange for T {}

/// Receives the concrete venue picked by id (`with_exchange`), monomorphised per venue.
pub trait ExchangeVisitor {
    type Output;
    fn visit<E: TypedExchange + 'static>(self, exchange: E) -> impl ::std::future::Future<Output = Self::Output> + Send;
}

/// A minimal Core wrapping a bare `Exchange` with NO overrides. Lets code that
/// only has an `Exchange` value — `Value` snapshots (value.rs), the constructor
/// (`after_construct`), and base unit tests — call `ExchangeBase`/`ExchangeRuntime`
/// trait methods, which all resolve to the base defaults (review #1: base
/// methods are trait methods now, so a bare `Exchange` can't call them directly).
pub struct BaseCore {
    pub exchange: Exchange,
}
impl BaseCore {
    pub fn new(exchange: Exchange) -> Self { Self { exchange } }
    pub fn into_inner(self) -> Exchange { self.exchange }
}
impl std::ops::Deref for BaseCore {
    type Target = Exchange;
    fn deref(&self) -> &Exchange { &self.exchange }
}
impl std::ops::DerefMut for BaseCore {
    fn deref_mut(&mut self) -> &mut Exchange { &mut self.exchange }
}
impl DerivedExchange for BaseCore {}

impl crate::exchange_generated::ExchangeBase for BaseCore {
    fn call_dynamic<'a>(&'a mut self, method: &'a str, args: Vec<Value>)
        -> std::pin::Pin<Box<dyn std::future::Future<Output = Value> + Send + 'a>>
    {
        Box::pin(async move { self.call_dynamic_base(method, args).await })
    }
}

// ── implicit API dispatch ───────────────────────────────────────────────────
