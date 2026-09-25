//! Prints the API's OpenAPI spec; the committed copy is
//! `crates/sewers-api/openapi.json`.
fn main() {
    println!("{}", sewers_api::openapi_json());
}
