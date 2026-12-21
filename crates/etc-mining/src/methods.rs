//! In-process calls to the methods of an RPC module, which Reth's vendored jsonrpsee has no client
//! API for: the request goes through `Methods::raw_json_request` and the answer is decoded here.

use jsonrpsee::{
    types::{error::INTERNAL_ERROR_CODE, ErrorObject, ErrorObjectOwned},
    Methods,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::value::RawValue;

/// Calls `method` of `methods` with `params` and decodes its result. `params` is sent as JSON
/// (a tuple as an array, raw JSON as is); `()`, `None` or an empty array send none.
pub async fn call<R: DeserializeOwned>(
    methods: &Methods,
    method: &str,
    params: impl Serialize,
) -> Result<R, ErrorObjectOwned> {
    let params = serde_json::to_string(&params).map_err(internal)?;
    let method = serde_json::to_string(method).map_err(internal)?;
    let request = match params.as_str() {
        "null" | "[]" => format!(r#"{{"jsonrpc":"2.0","id":0,"method":{method}}}"#),
        params => format!(r#"{{"jsonrpc":"2.0","id":0,"method":{method},"params":{params}}}"#),
    };
    let (answer, _) = methods.raw_json_request(&request, 1).await.map_err(internal)?;
    let answer: Answer<'_> = serde_json::from_str(&answer).map_err(internal)?;
    if let Some(error) = answer.error {
        return Err(error.into_owned());
    }
    serde_json::from_str(answer.result.map_or("null", RawValue::get)).map_err(internal)
}

/// A JSON-RPC answer, its result kept as raw JSON.
#[derive(Deserialize)]
struct Answer<'a> {
    #[serde(borrow, default)]
    result: Option<&'a RawValue>,
    #[serde(borrow, default)]
    error: Option<ErrorObject<'a>>,
}

/// An internal error with `err`'s message.
pub fn internal(err: impl ToString) -> ErrorObjectOwned {
    ErrorObjectOwned::owned(INTERNAL_ERROR_CODE, err.to_string(), None::<()>)
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonrpsee::RpcModule;
    use serde_json::{json, Value};

    fn module() -> RpcModule<()> {
        let mut module = RpcModule::new(());
        module
            .register_method("echo", |params, _| {
                Ok::<_, ErrorObjectOwned>(params.as_str().map(str::to_owned))
            })
            .unwrap();
        module
            .register_method("fail", |_, _| {
                Err::<(), _>(ErrorObjectOwned::owned(-32001, "nope", None::<()>))
            })
            .unwrap();
        module
    }

    #[tokio::test]
    async fn sends_the_parameters_and_decodes_the_answer() {
        let methods: Methods = module().into();
        let echo: Option<String> = call(&methods, "echo", ("a", 1)).await.unwrap();
        assert_eq!(echo.as_deref(), Some(r#"["a",1]"#));
        let none: Option<String> = call(&methods, "echo", ()).await.unwrap();
        assert_eq!(none, None);
        let raw = RawValue::from_string(r#"[ "b" ]"#.to_owned()).unwrap();
        let echo: Value = call(&methods, "echo", Some(raw)).await.unwrap();
        assert_eq!(echo, json!(r#"[ "b" ]"#));
    }

    #[tokio::test]
    async fn returns_the_error_of_the_method() {
        let methods: Methods = module().into();
        let err = call::<Value>(&methods, "fail", ()).await.unwrap_err();
        assert_eq!((err.code(), err.message()), (-32001, "nope"));
        let err = call::<Value>(&methods, "missing", ()).await.unwrap_err();
        assert_eq!(err.code(), jsonrpsee::types::error::METHOD_NOT_FOUND_CODE);
    }
}
