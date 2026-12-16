//! A decode borrows its text from the plan value, so `&'static str` is not decoded from a
//! constant: decode into `String` instead.

use daedalus_types::{FromLiteral, Literal};

fn main() {
    let _ = <&'static str as FromLiteral>::from_literal(&Literal::Str("a"));
}
