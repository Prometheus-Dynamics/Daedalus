use daedalus_derive::Type;

#[derive(Type)]
#[type_rules(copy = "shared")]
pub struct Ticket(pub u32);

fn main() {}
